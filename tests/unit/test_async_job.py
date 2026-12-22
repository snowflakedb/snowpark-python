#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import sys
import uuid
from contextlib import nullcontext
from types import SimpleNamespace
from unittest import mock
from unittest.mock import MagicMock
from enum import Enum

import pytest

from snowflake.connector.errors import DatabaseError, ProgrammingError
from snowflake.snowpark import context as snowpark_context
from snowflake.snowpark._internal.options import installed_pandas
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
from snowflake.snowpark.exceptions import (
    SnowparkFetchDataException,
    SnowparkSQLException,
)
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
@pytest.mark.parametrize("error_type", [DatabaseError, ProgrammingError])
@pytest.mark.parametrize("trace", [False, True])
def test_async_error_identity_and_repeated_results(stage, error_type, trace):
    session, cursor = _make_session_with_cursor()
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=True
    )
    try:
        plan = _error_plan(session)
        queries = {PlanQueryType.QUERIES: plan.queries, PlanQueryType.POST_ACTIONS: []}
        context = snapshot_async_plan(plan, queries) if trace else None
        error = error_type(
            msg=_sql_error().msg, errno=1044, sqlstate="22000", sfqid="job"
        )
        original_fields = vars(error).copy()
        original_args, original_message = error.args, str(error)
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
            if context is not None:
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
            with pytest.raises(error_type) as caught:
                job.result()
            assert caught.value is error
            assert error.args == original_args
            assert str(error) == original_message
            for field, value in original_fields.items():
                assert getattr(error, field) == value
            if trace:
                assert 'File "async_source.py", line 42' in error.debug_context
                if sys.version_info >= (3, 11):
                    assert error.__notes__ == [error.debug_context]
            else:
                assert not hasattr(error, "debug_context")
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
        with pytest.raises(ProgrammingError) as caught:
            job.result()
        assert caught.value is error
        assert error.query is None
        if submitted_sql or submitted_df:
            debug_context = caught.value.debug_context
            assert ('File "async_source.py", line 42' in debug_context) == submitted_sql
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
        assert (
            'File "async_source.py", line 42' in caught.value.debug_context
        ) == enabled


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
        with pytest.raises(ProgrammingError) as caught:
            job.result()
        if identified:
            assert 'File "async_source.py", line 42' in caught.value.debug_context
            assert "line 90" not in caught.value.debug_context
            assert caught.value.query is None
        else:
            assert not getattr(caught.value, "debug_context", None)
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
        with pytest.raises(ProgrammingError) as caught:
            job.result()
        assert not getattr(caught.value, "debug_context", None)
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
    from snowflake.snowpark._internal.utils import IS_V5_DRIVER

    from snowflake.connector.cursor import SnowflakeCursor

    session = Session(mock_server_connection)
    connection = session.connection
    connection._reuse_results = False
    connection.is_still_running.side_effect = SnowflakeConnection.is_still_running
    connection.get_query_status_throw_if_error.return_value = QueryStatus.NO_DATA
    if IS_V5_DRIVER:
        from snowflake.connector._internal.cursor.query_result_waiter import (
            _NO_DATA_MAX_RETRY as retry_budget,
        )
    else:
        from snowflake.connector.cursor import ASYNC_NO_DATA_MAX_RETRY as retry_budget

        connection._get_query_status.return_value = (QueryStatus.NO_DATA, {})
    connection.cursor.return_value = SnowflakeCursor(connection)
    job = AsyncJob(
        str(uuid.uuid4()),
        "select 1",
        session,
        _error_context=_error_plan(session) if traced else None,
    )

    def guard_retry_budget(_):
        assert sleep.call_count <= retry_budget

    with mock.patch("time.sleep", side_effect=guard_retry_budget) as sleep:
        with pytest.raises(DatabaseError, match="Cannot retrieve data on the status"):
            job.result()
    assert sleep.call_count == retry_budget
    if IS_V5_DRIVER:
        assert connection.get_query_status_throw_if_error.call_count == retry_budget + 2
    else:
        assert connection._get_query_status.call_count == retry_budget + 1
        connection.get_query_status_throw_if_error.assert_called_once()


@pytest.mark.parametrize("traced", [False, True])
@pytest.mark.parametrize("terminal", ["success", "error", "unknown"])
def test_async_no_result_preserves_status_path(traced, terminal):
    from snowflake.connector import SnowflakeConnection
    from snowflake.connector.constants import QueryStatus

    session, cursor = _make_session_with_cursor()
    connection = session.connection
    connection.is_still_running.side_effect = SnowflakeConnection.is_still_running
    error = _sql_error() if terminal == "error" else ValueError("unknown query status")
    connection.get_query_status.side_effect = [
        QueryStatus.NO_DATA,
        QueryStatus.RUNNING,
        QueryStatus.SUCCESS if terminal == "success" else QueryStatus.FAILED_WITH_ERROR,
    ]
    if terminal != "success":
        connection.get_query_status_throw_if_error.side_effect = error
    plan = _error_plan(session)
    context = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
    job = AsyncJob(
        "job",
        "select bad",
        session,
        _AsyncResultType.NO_RESULT,
        post_actions=[Query("drop table temp")],
        _error_context=context if traced else None,
    )
    with mock.patch("time.sleep") as sleep:
        if terminal == "success":
            assert job.result() is None
            session._conn.run_query.assert_called_once()
        else:
            with pytest.raises(type(error)) as caught:
                job.result()
            assert caught.value is error
            session._conn.run_query.assert_not_called()
    assert sleep.call_args_list == [mock.call(0.5), mock.call(0.5)]
    assert connection.get_query_status.call_count == 3
    connection.get_query_status_throw_if_error.assert_called_once_with("job")
    cursor.get_results_from_sfqid.assert_called_once_with("job")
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
        with pytest.raises(ProgrammingError) as caught:
            job.result()
        assert not getattr(caught.value, "debug_context", None)
        assert "result_scan" in caught.value.query
    finally:
        snowpark_context.configure_development_features()


@pytest.mark.parametrize("trace", [False, True])
@pytest.mark.parametrize(
    "result_type", [_AsyncResultType.COUNT, _AsyncResultType.ITERATOR]
)
def test_async_failure_stays_in_deferred_fetch(trace, result_type):
    session, cursor = _make_session_with_cursor()
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=trace
    )
    plan = _error_plan(session)
    context = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
    error = DatabaseError(msg=_sql_error().msg, errno=1044, sfqid="job")
    original_traceback = None

    def deferred_fetch():
        nonlocal original_traceback
        try:
            raise error
        except DatabaseError:
            original_traceback = error.__traceback__
            raise

    cursor.fetchall.side_effect = deferred_fetch
    session.connection.get_query_status_throw_if_error.side_effect = AssertionError(
        "extra status poll"
    )
    job = AsyncJob(
        "job",
        "select bad",
        session,
        result_type,
        _error_context=context if trace else None,
    )
    with pytest.raises(DatabaseError) as caught:
        job.result()
    assert type(caught.value) is DatabaseError
    assert caught.value is error
    traceback = error.__traceback__
    while traceback.tb_next:
        traceback = traceback.tb_next
    assert traceback is original_traceback
    assert traceback.tb_frame.f_code.co_name == "deferred_fetch"
    cursor.fetchall.assert_called_once()
    session.connection.get_query_status_throw_if_error.assert_not_called()


@pytest.mark.parametrize("trace", [False, True])
@pytest.mark.parametrize(
    "result_type", [_AsyncResultType.PANDAS, _AsyncResultType.PANDAS_BATCH]
)
@pytest.mark.parametrize("error_type", [DatabaseError, ProgrammingError, ValueError])
def test_async_pandas_preserves_fetch_wrapper(
    mock_server_connection, trace, result_type, error_type
):
    session = Session(mock_server_connection)
    cursor = session.connection.cursor.return_value
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=trace
    )
    plan = _error_plan(session)
    context = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
    error = error_type(_sql_error().msg)
    original_fields = vars(error).copy()
    cursor.fetch_pandas_all.side_effect = error
    cursor.fetch_pandas_batches.side_effect = error
    cursor.connection.cursor.return_value = cursor
    job = AsyncJob(
        "job",
        "select bad",
        session,
        result_type,
        _error_context=context if trace else None,
    )
    with pytest.raises(SnowparkFetchDataException) as caught:
        job.result()
    assert type(caught.value) is SnowparkFetchDataException
    assert caught.value.__context__ is error
    assert str(error) in str(caught.value)
    assert vars(error) == original_fields
    assert bool(getattr(caught.value, "debug_context", None)) == (
        trace and error_type is not ValueError
    )


@pytest.mark.parametrize("trace", [False, True])
def test_async_pandas_batch_iteration_remains_lazy(mock_server_connection, trace):
    session = Session(mock_server_connection)
    cursor = session.connection.cursor.return_value
    cursor.connection.cursor.return_value = cursor
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=trace
    )
    plan = _error_plan(session)
    context = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
    error = _sql_error()
    visited = []

    def batches():
        visited.append(True)
        raise error
        yield  # pragma: no cover

    cursor.fetch_pandas_batches.return_value = batches()
    job = AsyncJob(
        "job",
        "select bad",
        session,
        _AsyncResultType.PANDAS_BATCH,
        _error_context=context if trace else None,
    )
    result = job.result()
    assert not visited
    with pytest.raises(ProgrammingError) as caught:
        next(result)
    assert caught.value is error
    assert visited == [True]
    assert not hasattr(error, "debug_context")


@pytest.mark.parametrize("failure", ["matching", "builder", "metadata", "attachment"])
def test_async_diagnostic_failure_cannot_mask_original(failure):
    session, cursor = _make_session_with_cursor()
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=True
    )
    plan = _error_plan(session)
    context = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
    error = _sql_error()
    cursor.fetchall.side_effect = error
    job = AsyncJob("job", "select bad", session, _error_context=context)
    if failure == "metadata":
        context._last_execution_queries = None
    elif failure == "attachment":
        error.__notes__ = 42
    target = (
        "snowflake.snowpark._internal.debug_utils._same_query"
        if failure == "matching"
        else "snowflake.snowpark._internal.analyzer.snowflake_plan.SnowflakePlan.Decorator._get_debug_context"
    )
    with mock.patch(
        target, side_effect=RuntimeError("diagnostics failed")
    ) if failure in ("matching", "builder") else nullcontext():
        with pytest.raises(ProgrammingError) as caught:
            job.result()
    assert caught.value is error
    assert error.query is None


def test_async_diagnostic_builders_are_independent():
    session, cursor = _make_session_with_cursor()
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=True, enable_dataframe_trace_on_error=True
    )
    plan = _error_plan(session)
    context = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
    error = _sql_error()
    cursor.fetchall.side_effect = error
    with mock.patch(
        "snowflake.snowpark._internal.analyzer.snowflake_plan.get_python_source_from_sql_error",
        side_effect=RuntimeError("source failed"),
    ):
        with pytest.raises(ProgrammingError) as caught:
            AsyncJob("job", "select bad", session, _error_context=context).result()
    assert caught.value is error
    assert "Trace of the most recent dataframe operations" in error.debug_context


def test_async_shared_exception_diagnostics_are_not_overwritten():
    session, cursor = _make_session_with_cursor()
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=True
    )
    error = _sql_error()
    shared_notes = ["user note"]
    error.__notes__ = shared_notes
    cursor.fetchall.side_effect = error
    diagnostic = None
    for line in (42, 90, 42):
        plan = _error_plan(session, line=line)
        context = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
        with pytest.raises(ProgrammingError) as caught:
            AsyncJob("job", "select bad", session, _error_context=context).result()
        assert caught.value is error
        diagnostic = diagnostic or error.debug_context
        assert error.debug_context == diagnostic
        assert "line 42" in diagnostic
        assert shared_notes == ["user note"]
        if sys.version_info >= (3, 11):
            assert error.__notes__ == ["user note", diagnostic]
        assert error.query is None


def test_async_snapshot_failure_does_not_prevent_submission(mock_server_connection):
    session = Session(mock_server_connection)
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=True
    )
    plan = _error_plan(session)
    mock_server_connection.execute_async_and_notify_query_listener = MagicMock(
        return_value={"queryId": "job"}
    )
    with mock.patch(
        "snowflake.snowpark._internal.debug_utils.snapshot_async_plan",
        side_effect=RuntimeError("snapshot failed"),
    ):
        job, _ = mock_server_connection._execute_queries(
            plan,
            {PlanQueryType.QUERIES: plan.queries, PlanQueryType.POST_ACTIONS: []},
            action_id=1,
            block=False,
        )
    assert job._error_context is None
    mock_server_connection.execute_async_and_notify_query_listener.assert_called_once()


@pytest.mark.parametrize("trace", [False, True])
def test_async_cancelled_error_keeps_metadata(trace):
    session, cursor = _make_session_with_cursor()
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=trace
    )
    plan = _error_plan(session)
    context = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
    error = ProgrammingError(
        msg="SQL execution canceled", errno=604, sqlstate="57014", sfqid="job"
    )
    cursor.fetchall.side_effect = error
    job = AsyncJob(
        "job", "select bad", session, _error_context=context if trace else None
    )
    job.cancel()
    with pytest.raises(ProgrammingError) as caught:
        job.result()
    assert caught.value is error
    assert error.errno == 604
    assert error.sqlstate == "57014"
    assert error.sfqid == "job"
    assert error.query is None
    assert not hasattr(error, "debug_context")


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


@pytest.mark.parametrize("trace", [False, True])
@pytest.mark.parametrize("deferred", [False, True])
@pytest.mark.parametrize("pandas_result", [False, True])
@pytest.mark.parametrize("cancelled", [False, True])
def test_async_real_connector_error_path(
    mock_server_connection, trace, deferred, pandas_result, cancelled
):
    """Run the installed connector's cursor and status code, mocking only responses."""
    from snowflake.connector import SnowflakeConnection
    from snowflake.connector.constants import QueryStatus
    from snowflake.connector.cursor import SnowflakeCursor
    from snowflake.connector.errors import Error
    from snowflake.snowpark._internal.utils import IS_V5_DRIVER

    if deferred and pandas_result and not installed_pandas:
        pytest.skip("fetching a deferred pandas result requires pandas")
    session = Session(mock_server_connection)
    connection = session.connection
    connection._reuse_results = False
    connection.is_still_running.side_effect = SnowflakeConnection.is_still_running
    connection.is_an_error.side_effect = SnowflakeConnection.is_an_error
    connection.get_query_status_throw_if_error.side_effect = (
        lambda qid: SnowflakeConnection.get_query_status_throw_if_error(connection, qid)
    )
    message = "SQL execution canceled" if cancelled else _sql_error().msg
    errno = 604 if cancelled else 1044
    if IS_V5_DRIVER:
        # The response is normally produced by the connector's transport.
        response = SimpleNamespace(
            error_message=message, error_code=errno, HasField=lambda _: True
        )
        statuses = [(QueryStatus.FAILED_WITH_ERROR, response)]
        if deferred:
            statuses.insert(0, (QueryStatus.RUNNING, response))
        connection._get_query_status_with_response = MagicMock(side_effect=statuses)
    else:
        connection._async_sfqids = {}
        connection.errorhandler = Error.default_errorhandler
        connection.messages = []
        connection._process_error_query_status.side_effect = (
            lambda *args, **kwargs: SnowflakeConnection._process_error_query_status(
                connection, *args, **kwargs
            )
        )
        response = {
            "data": {
                "queries": [{"errorCode": errno, "errorMessage": message}],
                "sqlState": "57014" if cancelled else "22000",
            }
        }
        statuses = [(QueryStatus.FAILED_WITH_ERROR, response)]
        if deferred:
            statuses.insert(0, (QueryStatus.RUNNING, response))
        connection._get_query_status.side_effect = statuses
    cursor = SnowflakeCursor(connection)
    connection.cursor.return_value = cursor
    snowpark_context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=trace
    )
    plan = _error_plan(session)
    context = snapshot_async_plan(plan, {PlanQueryType.QUERIES: plan.queries})
    job = AsyncJob(
        "job",
        "select bad",
        session,
        _AsyncResultType.PANDAS if pandas_result else _AsyncResultType.COUNT,
        _error_context=context if trace else None,
    )
    expected = (
        SnowparkFetchDataException
        if deferred and pandas_result
        else (ProgrammingError if IS_V5_DRIVER or not deferred else DatabaseError)
    )
    with pytest.raises(expected) as caught:
        job.result()
    assert type(caught.value) is expected
    connector_error = (
        caught.value.__context__
        if expected is SnowparkFetchDataException
        else caught.value
    )
    assert connector_error.errno == errno
    assert connector_error.sfqid == "job"
    assert message in str(connector_error)
    assert connector_error.query is None
    assert bool(getattr(caught.value, "debug_context", None)) == (
        trace and not cancelled
    )
    assert connection.get_query_status_throw_if_error.call_count == (
        2 if IS_V5_DRIVER and deferred else 1
    )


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
