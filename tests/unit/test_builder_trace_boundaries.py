#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

from unittest.mock import patch

import pytest

import snowflake.snowpark.context as context
from snowflake.snowpark._internal.analyzer import analyzer_utils as sql
from snowflake.snowpark._internal.utils import (
    AstFlagSource,
    get_line_numbers,
    is_ast_enabled,
    set_ast_state,
    remove_comments,
)


@pytest.fixture(autouse=True)
def isolate_development_features(monkeypatch):
    original_ast = is_ast_enabled()
    for flag in (
        "_debug_eager_schema_validation",
        "_enable_dataframe_trace_on_error",
        "_enable_trace_sql_errors_to_dataframe",
    ):
        monkeypatch.setattr(context, flag, False)
    try:
        yield
    finally:
        set_ast_state(AstFlagSource.TEST, original_ast)


@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("emit_ast", [False, True])
@pytest.mark.parametrize("raises", [False, True])
def test_builder_fixture_restores_global_state(monkeypatch, enabled, emit_ast, raises):
    flags = (
        "_debug_eager_schema_validation",
        "_enable_dataframe_trace_on_error",
        "_enable_trace_sql_errors_to_dataframe",
    )
    for flag in flags:
        monkeypatch.setattr(context, flag, enabled)
    set_ast_state(AstFlagSource.TEST, emit_ast)
    try:
        with pytest.MonkeyPatch.context() as isolated:
            fixture = isolate_development_features.__wrapped__(isolated)
            next(fixture)
            try:
                assert all(getattr(context, flag) is False for flag in flags)
                context.configure_development_features(
                    enable_eager_schema_validation=not enabled,
                    enable_dataframe_trace_on_error=not enabled,
                    enable_trace_sql_errors_to_dataframe=not enabled,
                )
                set_ast_state(AstFlagSource.TEST, not emit_ast)
                if raises:
                    raise RuntimeError("test cleanup")
            finally:
                fixture.close()
    except RuntimeError:
        assert raises
    assert all(getattr(context, flag) is enabled for flag in flags)
    assert is_ast_enabled() is emit_ast


@pytest.mark.parametrize("multiline", [False, True])
@pytest.mark.parametrize(
    "builder",
    [
        lambda child, **kw: sql.limit_statement("5", "0", child, True, **kw),
        lambda child, **kw: sql.rename_statement({'"A"': '"B"'}, child, **kw),
        lambda child, **kw: sql.sample_by_statement(child, '"A"', {1: 1.0}, **kw),
        lambda child, **kw: sql.create_or_replace_view_statement(
            "V", child, True, None, True, False, **kw
        ),
        lambda child, **kw: sql.update_statement("T", {"A": "1"}, "A=1", child, **kw),
        lambda child, **kw: sql.delete_statement("T", "A=1", child, **kw),
        lambda child, **kw: sql.merge_statement("T", child, "A=1", [], **kw),
        lambda child, **kw: sql.copy_into_location(child, "@STAGE", **kw),
        lambda child, **kw: sql.create_or_replace_dynamic_table_statement(
            "DT",
            "WH",
            "1 minute",
            None,
            True,
            False,
            None,
            None,
            [],
            False,
            None,
            None,
            child,
            **kw,
        ),
    ],
    ids=[
        "limit_sort",
        "rename",
        "sample_by",
        "view",
        "update",
        "delete",
        "merge",
        "copy_location",
        "dynamic_table",
    ],
)
@pytest.mark.parametrize("compiled", [False, True])
def test_child_trace_boundaries_preserve_sql(
    mock_server_connection, builder, multiline, compiled
):
    child_uuid = "123e4567-e89b-12d3-a456-426614174000"
    child = "SELECT 1 AS A\nFROM T" if multiline else "SELECT 1 AS A FROM T"
    with patch.object(sql, "NEW_LINE", "\n" if multiline else " "), patch.object(
        sql, "TAB", "    " if multiline else " "
    ), patch.object(sql, "random_name_for_temp_object", return_value="RANK_COL"):
        plain = builder(child)
        marked = builder(child, child_uuid=child_uuid)
    assert remove_comments(marked, [child_uuid]) == plain
    intervals = get_line_numbers(marked, [child_uuid], "parent")
    assert child_uuid in {interval.uuid for interval in intervals}

    from snowflake.snowpark import Session
    from snowflake.snowpark._internal.analyzer.snowflake_plan import (
        CteSegment,
        PlanQueryType,
        Query,
        SnowflakePlan,
    )
    from snowflake.snowpark._internal.debug_utils import (
        get_python_source_from_sql_error,
    )
    from snowflake.snowpark._internal.df_trace import SrcPosition, TraceNode

    with Session(mock_server_connection) as session:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=True
        )
        child_plan = SnowflakePlan(
            [Query(child)], child, session=session, from_selectable_uuid=child_uuid
        )
        child_plan.df_trace_nodes = [TraceNode(SrcPosition("child.py", 23))]
        with patch.object(
            SnowflakePlan,
            "children_plan_nodes",
            property(lambda self: [child_plan] if self is not child_plan else []),
        ):
            parent = SnowflakePlan([Query(marked)], marked, session=session)
            parent.df_trace_nodes = [TraceNode(SrcPosition("parent.py", 42))]
            executed = plain
            top = parent
            if compiled:
                prefix = "WITH CTE AS ("
                executed = prefix + plain + ") SELECT * FROM CTE"
                top = SnowflakePlan([Query("SELECT 0")], "SELECT 0", session=session)
                top._last_execution_queries = {
                    PlanQueryType.QUERIES: [
                        Query(
                            executed,
                            cte_segments=[
                                CteSegment(
                                    len(prefix), len(prefix) + len(plain), parent
                                )
                            ],
                        )
                    ]
                }
            executed = executed.strip()
            offset = executed.index(child) + child.index("1 AS A")
            line = executed.count("\n", 0, offset)
            position = offset - executed.rfind("\n", 0, offset) - 1
            message = f"SQL compilation error: error line {line + 1} at position {position} invalid identifier"
            context_text = get_python_source_from_sql_error(top, message, executed)
            assert 'File "child.py", line 23' in context_text
            assert "parent.py" not in context_text


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("tracing", [False, True])
@pytest.mark.parametrize("pre_query", [False, True])
def test_dynamic_table_uses_executed_child_without_mutating_input(
    mock_server_connection, simplifier, cte, tracing, pre_query
):
    from snowflake.snowpark import Session
    from snowflake.snowpark._internal.analyzer.snowflake_plan import (
        PlanQueryType,
        Query,
        SnowflakePlan,
    )
    from snowflake.snowpark._internal.analyzer.snowflake_plan_node import LogicalPlan
    from snowflake.snowpark._internal.debug_utils import (
        get_python_source_from_sql_error,
    )
    from tests.integ.df_trace_utils import mapped_source_locations, src

    with Session(mock_server_connection) as session:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=tracing
        )
        session.sql_simplifier_enabled = simplifier
        session._cte_optimization_enabled = cte
        df = session.sql("SELECT BAD")
        culprit = src('session.sql("SELECT BAD")').line
        original_nodes = list(df._plan.df_trace_nodes or [])
        original_source = df._plan.source_plan
        original_query = df._plan.queries[-1]
        original_intervals = list(original_query.query_line_intervals)
        with patch.object(session._conn, "execute") as execute:
            df.create_or_replace_dynamic_table("DT", warehouse="WH", lag="1 minute")
        plan = execute.call_args.args[0]
        child = plan.children_plan_nodes[0]
        assert df._plan.source_plan is original_source
        assert df._plan.queries[-1] is original_query
        assert original_query.query_line_intervals == original_intervals
        assert (df._plan.df_trace_nodes or []) == original_nodes
        if tracing:
            assert child is not df._plan
            assert child.uuid != df._plan.uuid
            assert child.uuid in {
                interval.uuid for interval in plan.queries[-1].query_line_intervals
            }
        query = plan.queries[-1]
        if not tracing:
            assert not query.query_line_intervals
            assert not plan.df_trace_nodes
            return
        top = plan
        if pre_query:
            source = LogicalPlan()
            source.children = [plan]
            top = SnowflakePlan(
                [query, Query("SELECT 1")],
                "SELECT 1",
                source_plan=source,
                session=session,
            )
            top._last_execution_queries = {PlanQueryType.QUERIES: top.queries}
        offset = query.sql.index("BAD")
        line = query.sql.count("\n", 0, offset) + 1
        position = offset - query.sql.rfind("\n", 0, offset) - 1
        message = f"SQL compilation error: error line {line} at position {position} invalid identifier 'BAD'"
        mapped = get_python_source_from_sql_error(top, message, query.sql)
        assert mapped_source_locations(mapped) == [(__file__, culprit, culprit)]


@pytest.mark.parametrize("operator", ["UNION", "UNION ALL", "INTERSECT", "EXCEPT"])
def test_set_operator_trace_boundaries_preserve_sql(mock_server_connection, operator):
    left_uuid = "123e4567-e89b-12d3-a456-426614174000"
    right_uuid = "123e4567-e89b-12d3-a456-426614174001"
    left, right = "SELECT 1", "SELECT 2"
    plain = sql.set_operator_statement(left, right, operator)
    marked = sql.set_operator_statement(
        left, right, operator, left_uuid=left_uuid, right_uuid=right_uuid
    )
    assert remove_comments(marked, [left_uuid, right_uuid]) == plain
    intervals = get_line_numbers(marked, [left_uuid, right_uuid], "parent")
    assert left_uuid in {interval.uuid for interval in intervals}
    assert right_uuid in {interval.uuid for interval in intervals}

    from snowflake.snowpark import Session
    from snowflake.snowpark._internal.analyzer.snowflake_plan import (
        Query,
        SnowflakePlan,
    )
    from snowflake.snowpark._internal.debug_utils import (
        get_python_source_from_sql_error,
    )
    from snowflake.snowpark._internal.df_trace import SrcPosition, TraceNode

    with Session(mock_server_connection) as session:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=True
        )
        children = [
            SnowflakePlan(
                [Query(body)], body, session=session, from_selectable_uuid=owner
            )
            for body, owner in ((left, left_uuid), (right, right_uuid))
        ]
        for line, child in enumerate(children, 23):
            child.df_trace_nodes = [TraceNode(SrcPosition("child.py", line))]
        with patch.object(
            SnowflakePlan,
            "children_plan_nodes",
            property(lambda self: [] if self in children else children),
        ):
            parent = SnowflakePlan([Query(marked)], marked, session=session)
            parent.df_trace_nodes = [TraceNode(SrcPosition("parent.py", 42))]
            for line, token in enumerate(("1", "2"), 23):
                position = plain.index(token)
                message = f"SQL compilation error: error line 1 at position {position} invalid identifier"
                assert get_python_source_from_sql_error(parent, message, plain) == (
                    "\nDataFrame operation that produced the failing SQL:\n"
                    f'  File "child.py", line {line}\n'
                )


@pytest.mark.parametrize(
    "body",
    [
        "SELECT 1 AS A$$B",
        "SELECT $$\n-- child\n$$",
        "SELECT '\n-- child\n'",
        'SELECT "\n-- child\n"',
        "/* outer /* nested */\n-- child\n*/ SELECT 1",
    ],
)
def test_builder_markers_preserve_opaque_sql(body):
    marker = sql.format_uuid("child")
    marked = sql.copy_into_location(body, "@STAGE", child_uuid="child")
    assert remove_comments(marked, ["child"]) == sql.copy_into_location(body, "@STAGE")
    assert remove_comments(marker + body + marker, ["child"]) == body


@pytest.mark.parametrize("tracing", [False, True])
@pytest.mark.parametrize("multiline", [False, True])
def test_cte_assembly_preserves_body_query(mock_server_connection, tracing, multiline):
    from snowflake.snowpark import Session
    from snowflake.snowpark._internal.analyzer.snowflake_plan import (
        PlanQueryType,
        Query,
        SnowflakePlan,
    )
    from snowflake.snowpark._internal.analyzer.snowflake_plan_node import WithQueryBlock
    from snowflake.snowpark._internal.compiler.utils import get_snowflake_plan_queries

    with Session(mock_server_connection) as session:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=tracing
        )
        body_sql = (
            "SELECT * FROM CTE\nWHERE BAD"
            if multiline
            else "SELECT * FROM CTE WHERE BAD"
        )
        definition = SnowflakePlan([Query("SELECT 1")], "SELECT 1", session=session)
        block = WithQueryBlock("CTE", definition)
        body = SnowflakePlan(
            [Query(body_sql, params=[2])],
            "SELECT 1",
            session=session,
            referenced_ctes={block: 1},
        )
        original_query = body.queries[-1]
        original_intervals = list(original_query.query_line_intervals)
        definitions = {"CTE": Query("SELECT ?", params=[1])}
        plans = {"CTE": definition}
        first = get_snowflake_plan_queries(body, definitions, plans)[
            PlanQueryType.QUERIES
        ][-1]
        assert body.queries[-1] is original_query
        assert original_query.sql == body_sql
        assert original_query.params == [2]
        assert original_query.query_line_intervals == original_intervals
        assert original_query.cte_segments is None
        assert first is not original_query
        assert first.params == [1, 2]
        if tracing:
            segment = first.cte_segments[-1]
            assert segment.plan is body
            assert first.sql[segment.start : segment.end] == body_sql
        second = get_snowflake_plan_queries(body, definitions, plans)[
            PlanQueryType.QUERIES
        ][-1]
        assert second.sql == first.sql
        assert second.params == first.params

        from concurrent.futures import ThreadPoolExecutor

        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = [
                executor.submit(get_snowflake_plan_queries, body, definitions, plans)
                for _ in range(8)
            ]
            for future in futures:
                concurrent_query = future.result()[PlanQueryType.QUERIES][-1]
                assert concurrent_query.sql == first.sql
                assert concurrent_query.params == first.params
        assert original_query.sql == body_sql
        assert original_query.params == [2]


@pytest.mark.parametrize("multiline", [False, True])
def test_reresolved_plan_keeps_interval_owner(mock_server_connection, multiline):
    from unittest.mock import Mock

    from snowflake.snowpark import Session
    from snowflake.snowpark._internal.analyzer.snowflake_plan import (
        Query,
        QueryLineInterval,
        SnowflakePlan,
    )
    from snowflake.snowpark._internal.analyzer.snowflake_plan_node import LogicalPlan
    from snowflake.snowpark._internal.compiler.utils import (
        resolve_and_update_snowflake_plan,
    )
    from snowflake.snowpark._internal.utils import (
        get_plan_from_line_numbers,
        get_plan_from_pre_query_line_number,
    )

    with Session(mock_server_connection) as session:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=True
        )
        source = LogicalPlan()
        original = SnowflakePlan(
            [Query("SELECT 1")], "SELECT 1", source_plan=source, session=session
        )
        rebuilt_sql = "SELECT 1\nWHERE BAD" if multiline else "SELECT 1 WHERE BAD"
        rebuilt = SnowflakePlan(
            [Query(rebuilt_sql)], "SELECT 1", source_plan=source, session=session
        )
        child_interval = QueryLineInterval(0, 0, "unchanged-child")
        rebuilt.queries.append(Query(rebuilt_sql))
        rebuilt.queries[0].query_line_intervals.append(child_interval)
        rebuilt.queries[-1].query_line_intervals = list(
            rebuilt.queries[0].query_line_intervals[:-1]
        )
        rebuilt_intervals = list(rebuilt.queries[-1].query_line_intervals)
        original_uuid = original.uuid
        generator = Mock()
        generator.resolve.return_value = rebuilt
        resolve_and_update_snowflake_plan(original, generator)
        assert original.uuid == original_uuid
        line = 1 if multiline else 0
        assert get_plan_from_line_numbers(original, line)[0] is original
        # A query before the last one is owned by the same retained node.
        owner = get_plan_from_pre_query_line_number(original, original.queries[0], line)
        assert owner is not None and owner[0] is original
        assert rebuilt.queries[-1].query_line_intervals == rebuilt_intervals
        assert all(interval.uuid == rebuilt.uuid for interval in rebuilt_intervals)
        assert original.queries[0].query_line_intervals[-1] is child_interval
        assert rebuilt.queries[0].query_line_intervals[-1] is child_interval
