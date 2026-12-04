#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import sys
import uuid
from types import SimpleNamespace
from unittest import mock
from unittest.mock import MagicMock
from enum import Enum

import pytest

from snowflake.connector.errors import DatabaseError, ProgrammingError
from snowflake.snowpark import context as snowpark_context
from snowflake.snowpark._internal.analyzer.snowflake_plan import (
    CteSegment,
    PlanQueryType,
    Query,
    QueryLineInterval,
    SnowflakePlan,
)
from snowflake.snowpark._internal.debug_utils import snapshot_async_plan
from snowflake.snowpark._internal.df_trace import SrcPosition, TraceNode
from snowflake.snowpark.async_job import AsyncJob, _AsyncResultType
from snowflake.snowpark.exceptions import SnowparkSQLException
from snowflake.snowpark.session import Session


@pytest.fixture(autouse=True)
def restore_development_features():
    previous = {
        "enable_eager_schema_validation": snowpark_context._debug_eager_schema_validation,
        "enable_dataframe_trace_on_error": snowpark_context._enable_dataframe_trace_on_error,
        "enable_trace_sql_errors_to_dataframe": snowpark_context._enable_trace_sql_errors_to_dataframe,
    }
    snowpark_context.configure_development_features()
    try:
        yield
    finally:
        snowpark_context.configure_development_features(**previous)


def _error_plan(session, sql="select bad", line=42):
    plan = SnowflakePlan([Query(sql)], sql, session=session)
    plan.df_trace_nodes = [TraceNode(SrcPosition("async_source.py", line))]
    plan.queries[-1].query_line_intervals = [QueryLineInterval(0, 0, plan.uuid)]
    return plan


def _sql_error(query_id="job", query=None):
    return ProgrammingError(
        msg="SQL compilation error: error line 1 at position 7\nInvalid argument types",
        errno=1044,
        sqlstate="22000",
        sfqid=query_id,
        query=query,
    )


@pytest.mark.parametrize("stage", ["status", "fetch", "pandas", "no_result", "nextset"])
def test_async_error_conversion_and_repeated_results(stage):
    session, cursor = _make_session_with_cursor()
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=True
    )
    try:
        plan = _error_plan(session)
        queries = {PlanQueryType.QUERIES: plan.queries, PlanQueryType.POST_ACTIONS: []}
        context = snapshot_async_plan(plan, queries)
        error = _sql_error()
        result_type = _AsyncResultType.ROW
        num_statements = None
        if stage == "status":
            cursor.get_results_from_sfqid.side_effect = error
        elif stage == "fetch":
            cursor.fetchall.side_effect = error
        elif stage == "pandas":
            session._conn._to_data_or_iter.side_effect = error
            result_type = _AsyncResultType.PANDAS
        elif stage == "no_result":
            session.connection.is_still_running.return_value = False
            session.connection.get_query_status_throw_if_error.side_effect = error
            result_type = _AsyncResultType.NO_RESULT
        else:
            num_statements = 2
            context._last_execution_queries[PlanQueryType.QUERIES].insert(
                0, Query("select 1")
            )
            cursor.multi_statement_savedIds = ["first", "job"]
            cursor.nextset.side_effect = error
        job = AsyncJob(
            "job",
            "select bad",
            session,
            result_type,
            num_statements=num_statements,
            post_actions=[Query("drop table temp")],
            _error_context=context,
        )
        # Subsequent compilation and lineage changes cannot overwrite the job.
        plan._last_execution_queries = {PlanQueryType.QUERIES: [Query("unrelated")]}
        plan.df_trace_nodes.clear()
        plan.queries[-1].query_line_intervals.clear()
        for _ in range(2):
            with pytest.raises(SnowparkSQLException) as caught:
                job.result()
            assert caught.value.sql_error_code == 1044
            assert caught.value.sfqid == "job"
            assert caught.value.query == "select bad"
            assert "async_source.py: line 42" in caught.value.debug_context
            session._conn.run_query.assert_not_called()
    finally:
        snowpark_context.configure_development_features()


@pytest.mark.parametrize(
    "submitted_sql,submitted_df",
    [(False, False), (False, True), (True, False), (True, True)],
)
@pytest.mark.parametrize(
    "later_sql,later_df", [(False, False), (False, True), (True, False), (True, True)]
)
def test_async_result_uses_submission_flags(
    mock_server_connection, submitted_sql, submitted_df, later_sql, later_df
):
    session = Session(mock_server_connection)
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=submitted_sql,
        enable_dataframe_trace_on_error=submitted_df,
    )
    plan = _error_plan(session)
    queries = {PlanQueryType.QUERIES: plan.queries, PlanQueryType.POST_ACTIONS: []}
    mock_server_connection.execute_async_and_notify_query_listener = MagicMock(
        return_value={"queryId": "job"}
    )
    job, _ = mock_server_connection._execute_queries(
        plan, queries, action_id=1, block=False
    )
    assert job.query == "select bad"
    assert (job._error_context is not None) == (submitted_sql or submitted_df)
    error = _sql_error()
    job._cursor.get_results_from_sfqid.side_effect = error
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=later_sql,
        enable_dataframe_trace_on_error=later_df,
    )
    for _ in range(2):
        with pytest.raises(
            SnowparkSQLException if submitted_sql or submitted_df else ProgrammingError
        ) as caught:
            job.result()
        if submitted_sql or submitted_df:
            debug_context = caught.value.debug_context
            assert ("async_source.py: line 42" in debug_context) == submitted_sql
            assert (
                "Trace of the most recent dataframe operations" in debug_context
            ) == submitted_df
        else:
            assert caught.value is error
        assert snowpark_context._enable_trace_sql_errors_to_dataframe == later_sql
        assert snowpark_context._enable_dataframe_trace_on_error == later_df


@pytest.mark.parametrize("trace", [False, True])
def test_synchronous_plan_still_uses_current_flags(trace):
    session, _ = _make_session_with_cursor()
    plan = _error_plan(session)
    plan._last_execution_queries = {PlanQueryType.QUERIES: plan.queries}
    assert plan._async_trace_flags is None

    @SnowflakePlan.Decorator.wrap_exception
    def fail(plan):
        raise _sql_error(query="select bad")

    for enabled in (trace, not trace):
        snowpark_context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=enabled
        )
        with pytest.raises(SnowparkSQLException) as caught:
            fail(plan)
        assert ("async_source.py: line 42" in caught.value.debug_context) == enabled


@pytest.mark.parametrize("query", [None, "select bad"])
@pytest.mark.parametrize("trace", [False, True])
@pytest.mark.parametrize("stage", ["status", "fetch", "no_result"])
def test_async_without_context_preserves_connector_exception(query, trace, stage):
    session, cursor = _make_session_with_cursor()
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=trace
    )
    try:
        error = _sql_error()
        result_type = _AsyncResultType.ROW
        if stage == "status":
            cursor.get_results_from_sfqid.side_effect = error
        elif stage == "fetch":
            cursor.fetchall.side_effect = error
        else:
            session.connection.get_query_status_throw_if_error.side_effect = error
            result_type = _AsyncResultType.NO_RESULT
        job = AsyncJob(
            "job", query, session, result_type, post_actions=[Query("drop table temp")]
        )
        with pytest.raises(ProgrammingError) as caught:
            job.result()
        assert caught.value is error
        assert error.query is None
        session._conn.run_query.assert_not_called()
    finally:
        snowpark_context.configure_development_features()


@pytest.mark.parametrize("identified", [False, True])
def test_async_multistatement_requires_child_identity(identified):
    session, cursor = _make_session_with_cursor()
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=True
    )
    try:
        plan = _error_plan(session, "select good", 90)
        child = _error_plan(session, "select bad", 42)
        compiled = Query("select bad", cte_segments=[CteSegment(0, 10, child)])
        context = snapshot_async_plan(
            plan, {PlanQueryType.QUERIES: [compiled, plan.queries[0]]}
        )
        cursor.multi_statement_savedIds = ["child", "last"] if identified else []
        cursor.nextset.side_effect = _sql_error("child" if identified else "batch")
        job = AsyncJob(
            "batch",
            "select bad;select good",
            session,
            num_statements=2,
            _error_context=context,
        )
        with pytest.raises(SnowparkSQLException) as caught:
            job.result()
        if identified:
            assert "async_source.py: line 42" in caught.value.debug_context
            assert "line 90" not in caught.value.debug_context
            assert caught.value.query == "select bad"
        else:
            assert not caught.value.debug_context
            assert caught.value.query is None
    finally:
        snowpark_context.configure_development_features()


@pytest.mark.parametrize("error", [ValueError("invalid"), DatabaseError("cancelled")])
def test_async_non_programming_errors_unchanged(error):
    session, cursor = _make_session_with_cursor()
    cursor.get_results_from_sfqid.side_effect = error
    job = AsyncJob("job", "select 1", session, _error_context=_error_plan(session))
    with pytest.raises(type(error)) as caught:
        job.result()
    assert caught.value is error


@pytest.mark.parametrize("query", ["select bad", "select bad;select bad"])
def test_async_duplicate_or_batch_sql_has_no_statement_context(query):
    session, cursor = _make_session_with_cursor()
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=True
    )
    try:
        plan = _error_plan(session)
        context = snapshot_async_plan(
            plan, {PlanQueryType.QUERIES: [Query("select bad"), Query("select bad")]}
        )
        cursor.get_results_from_sfqid.side_effect = _sql_error("batch", query)
        job = AsyncJob(
            "batch",
            "select bad;select bad",
            session,
            num_statements=2,
            _error_context=context,
        )
        with pytest.raises(SnowparkSQLException) as caught:
            job.result()
        assert not caught.value.debug_context
    finally:
        snowpark_context.configure_development_features()


def test_async_snapshot_preserves_cached_plan_graph():
    session, _ = _make_session_with_cursor()
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=True
    )
    try:
        from snowflake.snowpark._internal.analyzer.select_statement import (
            SelectStatement,
        )
        from snowflake.snowpark._internal.analyzer.snowflake_plan_node import (
            LogicalPlan,
        )

        child = _error_plan(session)
        logical = LogicalPlan()
        logical.children = [child]
        plan = _error_plan(session, "select * from (select bad)", 90)
        plan.source_plan = logical
        execution = Query(
            "WITH c AS (select bad) SELECT * FROM c",
            cte_segments=[CteSegment(11, 21, child)],
        )
        queries = {PlanQueryType.QUERIES: [execution]}
        captured = snapshot_async_plan(plan, queries)
        saved_child = captured.children_plan_nodes[0]
        assert saved_child is not child
        assert saved_child.uuid == child.uuid
        assert (
            captured._last_execution_queries[PlanQueryType.QUERIES][0]
            .cte_segments[0]
            .plan
            is saved_child
        )
        assert saved_child.df_trace_nodes == child.df_trace_nodes
        assert saved_child.df_trace_nodes is not child.df_trace_nodes
        child.df_trace_nodes.clear()
        child.queries[0].sql = "changed"
        execution.cte_segments[0].start = 100
        assert saved_child.queries[0].sql == "select bad"
        assert saved_child.df_trace_nodes
        assert (
            captured._last_execution_queries[PlanQueryType.QUERIES][0]
            .cte_segments[0]
            .start
            == 11
        )

        # A simplifier's provenance keys reference the exact clause containers.
        statement = object.__new__(SelectStatement)
        statement.projection = []
        statement._projection_nodes = (statement.projection, [])
        statement._snowflake_plan = plan
        plan.source_plan = statement
        captured = snapshot_async_plan(plan, queries)
        assert captured.source_plan._snowflake_plan is captured
        assert (
            captured.source_plan._projection_nodes[0] is captured.source_plan.projection
        )
        assert captured.source_plan.projection is not statement.projection
    finally:
        snowpark_context.configure_development_features()


@pytest.mark.parametrize("trace", [False, True])
def test_async_submission_captures_context_only_when_enabled(
    mock_server_connection, trace
):
    session = Session(mock_server_connection)
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=trace
    )
    try:
        plan = _error_plan(session)
        # The current shared slot deliberately belongs to another execution.
        plan._last_execution_queries = {PlanQueryType.QUERIES: [Query("wrong query")]}
        queries = {PlanQueryType.QUERIES: plan.queries, PlanQueryType.POST_ACTIONS: []}
        mock_server_connection.execute_async_and_notify_query_listener = MagicMock(
            return_value={"queryId": "job"}
        )
        with mock.patch(
            "snowflake.snowpark._internal.debug_utils.snapshot_async_plan",
            wraps=snapshot_async_plan,
        ) as snapshot:
            job, _ = mock_server_connection._execute_queries(
                plan, queries, action_id=1, block=False
            )
        assert snapshot.call_count == int(trace)
        assert job.query == plan.queries[0].sql
        if trace:
            assert (
                job._error_context._last_execution_queries[PlanQueryType.QUERIES][0].sql
                == "select bad"
            )
        else:
            assert job._error_context is None
    finally:
        snowpark_context.configure_development_features()


@pytest.mark.parametrize("trace", [False, True])
@pytest.mark.parametrize("join_alias_fix", [False, True])
@pytest.mark.parametrize("ast_enabled", [False, True])
def test_async_submission_with_join_alias_fix(
    mock_server_connection, trace, join_alias_fix, ast_enabled
):
    session = Session(mock_server_connection)
    session._ast_enabled = ast_enabled
    session._join_alias_fix = join_alias_fix
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=trace
    )
    try:
        mock_server_connection.execute_async_and_notify_query_listener = MagicMock(
            return_value={"queryId": "job"}
        )
        job = session.sql("select 1 as a").collect_nowait()
        assert isinstance(job, AsyncJob)
        assert (job._error_context is not None) == trace
        mock_server_connection.execute_async_and_notify_query_listener.assert_called_once()
    finally:
        snowpark_context.configure_development_features()


def test_async_snapshot_preserves_alias_inheritance():
    from snowflake.snowpark._internal.utils import ExprAliasUpdateDict

    session, _ = _make_session_with_cursor()
    plan = _error_plan(session)
    aliases = ExprAliasUpdateDict()
    aliases["inherited"] = ("alias", True)
    aliases["original"] = ("other", False)
    plan.expr_to_alias = aliases
    captured = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
    assert isinstance(captured.expr_to_alias, ExprAliasUpdateDict)
    assert captured.expr_to_alias is not aliases
    assert captured.expr_to_alias["inherited"] == "alias"
    assert captured.expr_to_alias.was_updated_due_to_inheritance("inherited")
    assert not captured.expr_to_alias.was_updated_due_to_inheritance("original")
    aliases["inherited"] = "changed"
    assert captured.expr_to_alias["inherited"] == "alias"


def test_async_snapshot_deep_submission(mock_server_connection):
    session = Session(mock_server_connection)
    session._ast_enabled = False
    session.cte_optimization_enabled = False
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=True
    )
    recursion_limit = sys.getrecursionlimit()
    try:
        dataframe = session.sql("select 1 as a")
        for _ in range(500):
            dataframe = dataframe.limit(1).sort("a")
        mock_server_connection.execute_async_and_notify_query_listener = MagicMock(
            return_value={"queryId": "job"}
        )
        job = dataframe.collect_nowait()
        assert isinstance(job, AsyncJob)
        assert job._error_context is not dataframe._plan
        assert job._error_context.uuid == dataframe._plan.uuid
        assert job._error_context.df_trace_nodes == dataframe._plan.df_trace_nodes
        assert job._error_context.df_trace_nodes is not dataframe._plan.df_trace_nodes
        assert sys.getrecursionlimit() == recursion_limit
        mock_server_connection.execute_async_and_notify_query_listener.assert_called_once()
    finally:
        snowpark_context.configure_development_features()


def test_async_snapshot_shared_and_cyclic_containers():
    session, _ = _make_session_with_cursor()
    plan = _error_plan(session)
    shared = []
    nested = (shared,)
    shared.append(nested)
    plan.api_calls = [nested, nested, {"nested": nested}]
    captured = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
    first, second, mapping = captured.api_calls
    assert first is second is mapping["nested"]
    assert first is not nested
    assert first[0] is not shared
    assert first[0][0] is first


def test_async_snapshot_deep_shared_tuples():
    session, _ = _make_session_with_cursor()
    plan = _error_plan(session)
    nested = []
    for _ in range(2000):
        nested = (nested, nested)
    plan.api_calls = nested
    captured = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
    saved = captured.api_calls
    for _ in range(2000):
        assert saved is not nested
        assert saved[0] is saved[1]
        saved, nested = saved[0], nested[0]
    assert saved == []
    assert saved is not nested


@pytest.mark.parametrize("traced", [False, True])
def test_async_no_data_matches_connector_retry_budget(mock_server_connection, traced):
    from snowflake.connector import SnowflakeConnection
    from snowflake.connector.constants import QueryStatus
    from snowflake.connector.cursor import ASYNC_NO_DATA_MAX_RETRY, SnowflakeCursor

    session = Session(mock_server_connection)
    connection = session.connection
    connection._reuse_results = False
    connection.is_still_running.side_effect = SnowflakeConnection.is_still_running
    connection.get_query_status_throw_if_error.return_value = QueryStatus.NO_DATA
    connection._get_query_status.return_value = (QueryStatus.NO_DATA, {})
    connection.cursor.return_value = SnowflakeCursor(connection)
    job = AsyncJob(
        str(uuid.uuid4()),
        "select 1",
        session,
        _error_context=_error_plan(session) if traced else None,
    )

    def guard_retry_budget(_):
        assert sleep.call_count <= ASYNC_NO_DATA_MAX_RETRY

    with mock.patch("time.sleep", side_effect=guard_retry_budget) as sleep:
        with pytest.raises(DatabaseError, match="Cannot retrieve data on the status"):
            job.result()
    assert sleep.call_count == ASYNC_NO_DATA_MAX_RETRY
    if traced:
        # One initial cursor status request, then the bounded completion loop.
        assert connection.get_query_status_throw_if_error.call_count == (
            ASYNC_NO_DATA_MAX_RETRY + 2
        )
    else:
        assert connection._get_query_status.call_count == ASYNC_NO_DATA_MAX_RETRY + 1


@pytest.mark.parametrize("terminal", ["success", "error", "no_data"])
@pytest.mark.parametrize(
    "result_type", [_AsyncResultType.COUNT, _AsyncResultType.NO_RESULT]
)
def test_async_no_data_budget_across_running_statuses(terminal, result_type):
    from snowflake.connector import SnowflakeConnection
    from snowflake.connector.constants import QueryStatus
    from snowflake.connector.cursor import ASYNC_NO_DATA_MAX_RETRY

    session, cursor = _make_session_with_cursor()
    connection = session.connection
    connection.is_still_running.side_effect = SnowflakeConnection.is_still_running
    statuses = [QueryStatus.NO_DATA, QueryStatus.RUNNING] * ASYNC_NO_DATA_MAX_RETRY
    error = _sql_error()
    statuses.append(
        {
            "success": QueryStatus.SUCCESS,
            "error": error,
            "no_data": QueryStatus.NO_DATA,
        }[terminal]
    )
    connection.get_query_status_throw_if_error.side_effect = statuses
    cursor.fetchall.return_value = [(1,)]
    connection.get_query_status.side_effect = AssertionError("redundant status poll")
    plan = _error_plan(session, "select 1")
    context = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
    job = AsyncJob(
        "job",
        "select 1",
        session,
        result_type,
        post_actions=[Query("drop table temp")],
        _error_context=context,
    )
    with mock.patch("time.sleep") as sleep:
        if terminal == "success":
            assert job.result() == (
                1 if result_type == _AsyncResultType.COUNT else None
            )
        elif terminal == "error":
            with pytest.raises(SnowparkSQLException) as caught:
                job.result()
            assert caught.value.sql_error_code == error.errno
            assert caught.value.sfqid == "job"
        else:
            with pytest.raises(
                DatabaseError, match="Cannot retrieve data on the status"
            ):
                job.result()
    assert sleep.call_args_list == [
        mock.call(delay)
        for delay in [0.5, 0.5, 1, 1.5, 2, 4] + [5] * (2 * ASYNC_NO_DATA_MAX_RETRY - 6)
    ]
    assert connection.get_query_status_throw_if_error.call_args_list == [
        mock.call("job")
    ] * (2 * ASYNC_NO_DATA_MAX_RETRY + 1)
    cursor.get_results_from_sfqid.assert_called_once_with("job")
    if terminal == "success":
        session._conn.run_query.assert_called_once()
    else:
        session._conn.run_query.assert_not_called()
    if terminal == "success" and result_type == _AsyncResultType.COUNT:
        cursor.fetchall.assert_called_once()
    else:
        cursor.fetchall.assert_not_called()


def test_async_traced_no_result_uses_completed_status():
    from snowflake.connector import SnowflakeConnection
    from snowflake.connector.constants import QueryStatus

    session, cursor = _make_session_with_cursor()
    connection = session.connection
    connection.is_still_running.side_effect = SnowflakeConnection.is_still_running
    connection.get_query_status_throw_if_error.side_effect = [
        QueryStatus.RUNNING,
        QueryStatus.SUCCESS,
    ]
    # After the bounded wait completes, do not enter the legacy unbounded loop.
    connection.get_query_status.side_effect = AssertionError("redundant status poll")
    job = AsyncJob("job", "select 1", session, _error_context=_error_plan(session))
    with mock.patch("time.sleep") as sleep:
        assert job.result("no_result") is None
    sleep.assert_called_once_with(0.5)
    assert connection.get_query_status_throw_if_error.call_count == 2
    cursor.fetchall.assert_not_called()


def test_async_snapshot_plan_cycles_and_shared_data():
    session, _ = _make_session_with_cursor()
    plan = _error_plan(session)
    child = _error_plan(session)
    plan.source_plan = child
    child.source_plan = plan
    plan.rows = [[1]]
    plan.queries[0].params = ["parameter"]
    captured = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
    assert captured.source_plan is not child
    assert captured.source_plan.source_plan is captured
    assert captured.rows is plan.rows
    assert captured.queries[0].params is plan.queries[0].params
    assert captured._last_execution_queries[PlanQueryType.QUERIES] is captured.queries


def test_async_pandas_fallback_query_is_not_mapped_to_job():
    session, cursor = _make_session_with_cursor()
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=True, enable_dataframe_trace_on_error=True
    )
    try:
        plan = _error_plan(session)
        context = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
        cursor.fetchall.side_effect = _sql_error(
            "other", "select * from table(result_scan('job'))"
        )
        job = AsyncJob("job", "select bad", session, _error_context=context)
        with pytest.raises(SnowparkSQLException) as caught:
            job.result()
        assert not caught.value.debug_context
        assert "result_scan" in caught.value.query
    finally:
        snowpark_context.configure_development_features()


def test_async_wait_checks_failure_before_deferred_fetch():
    session, cursor = _make_session_with_cursor()
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=True
    )
    try:
        plan = _error_plan(session)
        context = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
        session.connection.is_still_running.return_value = True
        session.connection.get_query_status_throw_if_error.side_effect = [
            "RUNNING",
            _sql_error(),
        ]
        job = AsyncJob("job", "select bad", session, _error_context=context)
        with mock.patch("snowflake.snowpark.async_job.time.sleep") as sleep:
            with pytest.raises(SnowparkSQLException):
                job.result()
        sleep.assert_called_once_with(0.5)
        cursor.fetchall.assert_not_called()
    finally:
        snowpark_context.configure_development_features()


@pytest.mark.parametrize(
    "result_type", [_AsyncResultType.COUNT, _AsyncResultType.NO_RESULT]
)
@pytest.mark.parametrize("traced", [False, True])
def test_async_cleanup_is_not_attributed_to_result(result_type, traced):
    session, cursor = _make_session_with_cursor()
    cursor.fetchall.return_value = [(1,)]
    error = _sql_error(query="drop table temp")
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=traced
    )
    plan = _error_plan(session)
    context = (
        snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
        if traced
        else None
    )
    session._conn.run_query.side_effect = error
    job = AsyncJob(
        "job",
        "select 1",
        session,
        result_type,
        post_actions=[Query("drop table temp")],
        _error_context=context,
    )
    with pytest.raises(ProgrammingError) as caught:
        job.result()
    assert caught.value is error
    session._conn.run_query.assert_called_once()


class CancelQueryErrorType(Enum):
    """This is test-only enum to indicate what error we should mock for."""

    VALID_JSON_BUT_FAIL = 0
    INVALID_JSON = 1


def _make_session_with_cursor() -> tuple[Session, mock.MagicMock]:
    server_conn = MagicMock()
    inner_conn = mock.MagicMock()
    inner_conn.is_still_running.return_value = False
    mock_cursor = mock.MagicMock()
    inner_conn.cursor.return_value = mock_cursor
    server_conn._conn = inner_conn

    # Return True for async feature flag.
    def _param_side_effect(name, default_value):
        if name and name.upper() == "ENABLE_ASYNC_QUERY_IN_PYTHON_STORED_PROCS":
            return True
        return default_value

    server_conn._get_client_side_session_parameter.side_effect = _param_side_effect
    session = Session(server_conn)
    return session, mock_cursor


def test_async_job_cancel_executes_sys_func_in_regular_client(monkeypatch):
    session, mock_cursor = _make_session_with_cursor()

    # Test with regular client / non-sproc path.
    monkeypatch.setattr(
        "snowflake.snowpark.async_job.is_in_stored_procedure", lambda: False
    )

    qid = str(uuid.uuid4())

    job = AsyncJob(query_id=qid, query=None, session=session)
    job.cancel()

    mock_cursor.execute.assert_called_once_with(f"select SYSTEM$CANCEL_QUERY('{qid}')")


def test_async_job_cancel_in_sproc_success(monkeypatch):
    session, mock_cursor = _make_session_with_cursor()

    # Test with sproc path.
    monkeypatch.setattr(
        "snowflake.snowpark.async_job.is_in_stored_procedure", lambda: True
    )

    # Inject a fake _snowflake module with a mock cancel_query.
    cancel_mock = mock.MagicMock(return_value='{"success": true}')
    fake_mod = SimpleNamespace(cancel_query=cancel_mock)
    monkeypatch.setitem(sys.modules, "_snowflake", fake_mod)

    qid = str(uuid.uuid4())
    job = AsyncJob(query_id=qid, query=None, session=session)
    job.cancel()  # should not raise

    # Verify that _snowflake.cancel_query is called with given query id.
    cancel_mock.assert_called_once_with(qid)
    # Verify that the system function is not called.
    mock_cursor.execute.assert_not_called()


@pytest.mark.parametrize(
    "fake_response_and_type",
    [
        # Valid JSON, but success=false.
        (
            '{"success": false, "error": "boom"}',
            CancelQueryErrorType.VALID_JSON_BUT_FAIL,
        ),
        # Invalid JSON.
        ("{", CancelQueryErrorType.INVALID_JSON),
    ],
)
def test_async_job_cancel_in_sproc_failure_in_cancel_query(
    monkeypatch, fake_response_and_type
):
    session, _ = _make_session_with_cursor()

    # Test with sproc path.
    monkeypatch.setattr(
        "snowflake.snowpark.async_job.is_in_stored_procedure", lambda: True
    )

    # Mock _snowflake.cancel_query to return error response as instructed to.
    fake_response, error_type = fake_response_and_type
    fake_mod = SimpleNamespace(cancel_query=lambda qid: fake_response)
    monkeypatch.setitem(sys.modules, "_snowflake", fake_mod)

    job = AsyncJob(query_id=str(uuid.uuid4()), query=None, session=session)
    with pytest.raises(DatabaseError, match="Failed to cancel query") as exc_info:
        job.cancel()
    if error_type == CancelQueryErrorType.VALID_JSON_BUT_FAIL:
        assert "Error parsing response" not in str(exc_info.value)
    elif error_type == CancelQueryErrorType.INVALID_JSON:
        assert "Error parsing response" in str(exc_info.value)
    else:
        raise ValueError(f"Invalid test case: {fake_response_and_type}")


def test_async_job_cancel_in_sproc_failure_in_uuid_validation(monkeypatch):
    session, _ = _make_session_with_cursor()

    # Test with sproc path.
    monkeypatch.setattr(
        "snowflake.snowpark.async_job.is_in_stored_procedure", lambda: True
    )

    # Inject a fake _snowflake module with a mock cancel_query.
    cancel_mock = mock.MagicMock(return_value='{"success": true}')
    fake_mod = SimpleNamespace(cancel_query=cancel_mock)
    monkeypatch.setitem(sys.modules, "_snowflake", fake_mod)

    qid = "qid-invalid-123"
    job = AsyncJob(query_id=qid, query=None, session=session)
    with pytest.raises(ValueError, match=f"Invalid UUID: '{qid}'"):
        job.cancel()
