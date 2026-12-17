#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import threading
from unittest.mock import patch

import pytest

from snowflake.snowpark import Session
import snowflake.snowpark.context as context
from snowflake.snowpark._internal.analyzer.analyzer_utils import format_uuid
from snowflake.snowpark._internal.analyzer.snowflake_plan import Query, SnowflakePlan
from snowflake.snowpark._internal import debug_utils
from snowflake.snowpark._internal.df_trace import SrcPosition, TraceNode
from snowflake.snowpark._internal.utils import get_line_numbers, remove_comments


@pytest.fixture(autouse=True)
def isolate_development_features(monkeypatch):
    for flag in (
        "_debug_eager_schema_validation",
        "_enable_dataframe_trace_on_error",
        "_enable_trace_sql_errors_to_dataframe",
    ):
        monkeypatch.setattr(context, flag, False)


@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("raises", [False, True])
def test_marker_fixture_restores_global_flags(monkeypatch, enabled, raises):
    flags = (
        "_debug_eager_schema_validation",
        "_enable_dataframe_trace_on_error",
        "_enable_trace_sql_errors_to_dataframe",
    )
    for flag in flags:
        monkeypatch.setattr(context, flag, enabled)
    try:
        with pytest.MonkeyPatch.context() as isolated:
            isolate_development_features.__wrapped__(isolated)
            context.configure_development_features(
                enable_eager_schema_validation=True,
                enable_dataframe_trace_on_error=True,
                enable_trace_sql_errors_to_dataframe=True,
            )
            if raises:
                raise RuntimeError("test cleanup")
    except RuntimeError:
        assert raises
    assert all(getattr(context, flag) is enabled for flag in flags)


@pytest.mark.parametrize(
    "prefix,suffix", [("(", ")"), ("", ""), (" \r\n(", ")\n\n"), ("SELECT ", " FROM T")]
)
@pytest.mark.parametrize(
    "body",
    ["SELECT 1", "SELECT 'a\n\nb'", "SELECT 1 -- trailing\n", "\n\nSELECT 1\r\n"],
)
def test_exact_marker_roundtrip(prefix, suffix, body):
    marker = format_uuid("child")
    assert (
        remove_comments(prefix + marker + body + marker + suffix, ["child"])
        == prefix + body + suffix
    )


@pytest.mark.parametrize(
    "body",
    [
        "SELECT '\n-- child\n'",
        "SELECT 'a\\'\n-- child\nb'",
        "SELECT 'a''\n-- child\nb'",
        'SELECT "a""\n-- child\nb"',
        "SELECT $$\n-- child\n$$",
        "/* outer /* nested */\n-- child\n*/ SELECT 1",
        "SELECT 1 -- ordinary\n-- unknown\n",
    ],
)
def test_literal_marker_text_is_not_instrumentation(body):
    marker = format_uuid("child")
    assert remove_comments(body, ["child"]) == body
    assert remove_comments(marker + body + marker, ["child"]) == body


@pytest.mark.parametrize("attempt", range(3))
@pytest.mark.parametrize("initially_enabled", [False, True])
@pytest.mark.parametrize("pause_at", ["entry", "intervals"])
def test_global_toggle_between_marker_generation_and_cleanup(
    mock_server_connection, attempt, initially_enabled, pause_at
):
    with Session(mock_server_connection) as session:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=initially_enabled
        )
        child = SnowflakePlan([Query("SELECT 1")], "SELECT 1", session=session)
        marker = format_uuid(child.uuid) if initially_enabled else ""
        marked = f"({marker}SELECT 1{marker})"
        ready, resume = threading.Event(), threading.Event()
        result = {}
        original = SnowflakePlan.set_last_query_line_intervals

        def pause(plan):
            ready.set()
            assert resume.wait(10)
            original(plan)

        def pause_intervals(*args):
            ready.set()
            assert resume.wait(10)
            return get_line_numbers(*args)

        def build():
            try:
                result["plan"] = SnowflakePlan([Query(marked)], marked, session=session)
            except BaseException as error:
                result["error"] = error

        # The intervals schedule starts with markers present, then toggles the
        # process-global setting after cleanup has already sampled it.
        if pause_at == "intervals" and not initially_enabled:
            marked = f"({format_uuid(child.uuid)}SELECT 1{format_uuid(child.uuid)})"
        pause_cleanup = (
            patch.object(SnowflakePlan, "set_last_query_line_intervals", pause)
            if pause_at == "entry"
            else patch(
                "snowflake.snowpark._internal.analyzer.snowflake_plan.get_line_numbers",
                pause_intervals,
            )
        )
        with patch.object(
            SnowflakePlan,
            "children_plan_nodes",
            property(lambda self, child=child: [child]),
        ), pause_cleanup:
            worker = threading.Thread(target=build)
            worker.start()
            try:
                assert ready.wait(10)
                context.configure_development_features(
                    enable_trace_sql_errors_to_dataframe=not initially_enabled
                )
            finally:
                resume.set()
                worker.join(10)
            assert not worker.is_alive()
            assert "error" not in result
            plan = result["plan"]
            assert plan.queries[-1].sql == "(SELECT 1)"
            assert plan.schema_query == "(SELECT 1)"
            intervals = plan.queries[-1].query_line_intervals
            assert (child.uuid in {interval.uuid for interval in intervals}) is (
                initially_enabled or pause_at == "intervals"
            )
            assert (
                context._enable_trace_sql_errors_to_dataframe is not initially_enabled
            )


def test_disabled_marker_cleanup_keeps_fast_path(mock_server_connection):
    with Session(mock_server_connection) as session, patch(
        "snowflake.snowpark._internal.analyzer.snowflake_plan.get_line_numbers"
    ) as scan:
        plan = SnowflakePlan([Query("SELECT 1")], "SELECT 1", session=session)
        assert plan.queries[-1].sql == plan.schema_query == "SELECT 1"
        scan.assert_not_called()


@pytest.mark.parametrize("error_kind", ["error", "syntax error"])
@pytest.mark.parametrize("prefix", ["", "001003 (42000): "])
@pytest.mark.parametrize(
    "suffix",
    [
        "",
        "\nsyntax error line 2 at position 0 unexpected ')'.",
        " SQL compilation error: error line 2 at position 0",
    ],
)
def test_first_sql_diagnostic_maps_source(
    mock_server_connection, error_kind, prefix, suffix
):
    sql = "SELECT 1"
    with Session(mock_server_connection) as session:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=True
        )
        plan = SnowflakePlan([Query(sql)], sql, session=session)
        plan.df_trace_nodes = [TraceNode(SrcPosition("source.py", 42))]
        message = (
            f"{prefix}SQL compilation error:\n{error_kind} line 1 at position 8"
            f" unexpected '<EOF>'.{suffix}"
        )
        assert debug_utils.get_python_source_from_sql_error(plan, message, sql) == (
            '\nDataFrame operation that produced the failing SQL:\n  File "source.py", line 42\n'
        )


@pytest.mark.parametrize("prefix", ["", "extra line\n"])
@pytest.mark.parametrize(
    "line,position", [(0, 0), (1, -1), (2, 0), (1, 9), (999999, 0), (1, "0x")]
)
def test_invalid_coordinates_do_not_raise_or_attribute(
    mock_server_connection, line, position, prefix
):
    with Session(mock_server_connection) as session:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=True
        )
        plan = SnowflakePlan([Query("SELECT 1")], "SELECT 1", session=session)
        plan.df_trace_nodes = [TraceNode(SrcPosition("source.py", 42))]
        message = f"{prefix}SQL compilation error: error line {line} at position {position} invalid identifier"
        assert (
            debug_utils.get_python_source_from_sql_error(plan, message, "SELECT 1")
            == ""
        )


@pytest.mark.parametrize("prefix", ["", "extra line\n", "001003 (42000): "])
def test_object_apostrophe_and_prefix(prefix):
    from snowflake.snowpark._internal.analyzer.snowflake_plan_node import (
        SnowflakeTable,
    )

    plan = object.__new__(SnowflakePlan)
    plan.source_plan = object.__new__(SnowflakeTable)
    plan.source_plan.name = '"A\'B"'
    plan.source_plan.children = []
    plan._df_trace_call_id = 1
    plan.df_trace_nodes = [TraceNode(SrcPosition("source.py", 42), trace_call_id=1)]
    message = (
        prefix
        + "SQL compilation error:\nObject '\"A'B\"' does not exist or not authorized."
    )
    assert debug_utils.get_missing_object_context(plan, message) == (
        "\nMissing object '\"A'B\"' corresponds to Python source at source.py: line 42.\n"
    )


@pytest.mark.parametrize("nested", [False, True])
def test_inline_child_coordinates(mock_server_connection, nested):
    from snowflake.snowpark._internal.utils import get_plan_from_line_numbers

    with Session(mock_server_connection) as session:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=True
        )
        children = []
        for body in ("SELECT missing_left", "SELECT missing_right"):
            child = SnowflakePlan([Query(body)], body, session=session)
            if nested:
                marker = format_uuid(child.uuid)
                marked = "SELECT * FROM (" + marker + body + marker + ")"
                with patch.object(
                    SnowflakePlan,
                    "children_plan_nodes",
                    property(lambda self, child=child: [child]),
                ):
                    wrapper = SnowflakePlan([Query(marked)], marked, session=session)
                wrapper._test_children = [child]
                children.append(wrapper)
            else:
                children.append(child)
        left, right = children
        marked = f"({format_uuid(left.uuid)}{left.queries[-1].sql}{format_uuid(left.uuid)}) UNION ({format_uuid(right.uuid)}{right.queries[-1].sql}{format_uuid(right.uuid)})"
        with patch.object(
            SnowflakePlan, "children_plan_nodes", property(lambda self: children)
        ):
            parent = SnowflakePlan([Query(marked)], marked, session=session)
        parent._test_children = children
        with patch.object(
            SnowflakePlan,
            "children_plan_nodes",
            property(lambda self: getattr(self, "_test_children", [])),
        ):
            sql = parent.queries[-1].sql
            for child, token in zip(children, ("missing_left", "missing_right")):
                expected = child._test_children[0] if nested else child
                assert (
                    get_plan_from_line_numbers(parent, 0, sql.index(token))[0]
                    is expected
                )
            assert (
                get_plan_from_line_numbers(parent, 0, sql.index("UNION"))[0] is parent
            )
            assert get_plan_from_line_numbers(parent, 0, len(sql))[0] is parent


@pytest.mark.parametrize("leading", ["", "  ", "\n  "])
def test_cte_inline_child_coordinates(mock_server_connection, leading):
    from snowflake.snowpark._internal.analyzer.snowflake_plan import (
        CteSegment,
        PlanQueryType,
    )

    with Session(mock_server_connection) as session:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=True
        )
        child = SnowflakePlan(
            [Query("SELECT missing")], "SELECT missing", session=session
        )
        child.df_trace_nodes = [TraceNode(SrcPosition("child.py", 23))]
        marker = format_uuid(child.uuid)
        marked = leading + "SELECT * FROM (" + marker + "SELECT missing" + marker + ")"
        with patch.object(
            SnowflakePlan,
            "children_plan_nodes",
            property(lambda self, child=child: [child]),
        ):
            parent = SnowflakePlan([Query(marked)], marked, session=session)
        parent.df_trace_nodes = [TraceNode(SrcPosition("parent.py", 42))]
        top = SnowflakePlan([Query("SELECT 0")], "SELECT 0", session=session)
        prefix = "WITH CTE AS ("
        sql = prefix + parent.queries[-1].sql + ") SELECT * FROM CTE"
        top._last_execution_queries = {
            PlanQueryType.QUERIES: [
                Query(
                    sql,
                    cte_segments=[
                        CteSegment(
                            len(prefix),
                            len(prefix) + len(parent.queries[-1].sql),
                            parent,
                        )
                    ],
                )
            ]
        }
        offset = sql.index("missing")
        line, position = (
            sql.count("\n", 0, offset),
            offset - sql.rfind("\n", 0, offset) - 1,
        )
        with patch.object(
            SnowflakePlan,
            "children_plan_nodes",
            property(lambda self: [child] if self is parent else []),
        ):
            message = f"SQL compilation error: error line {line + 1} at position {position} invalid identifier"
            result = debug_utils.get_python_source_from_sql_error(top, message, sql)
        assert 'File "child.py", line 23' in result
        assert "parent.py" not in result


@pytest.mark.parametrize(
    "body",
    [
        "SELECT 1 AS A$$B",
        "SELECT 1 AS A$$",
        "SELECT A$$B FROM T",
        "SELECT $1:A$$B FROM T",
    ],
)
def test_dollar_signs_in_unquoted_identifiers(body):
    marker = format_uuid("child")
    assert remove_comments(marker + body + marker, ["child"]) == body


@pytest.mark.parametrize("compiled", [False, True])
@pytest.mark.parametrize("leading", ["", "  ", "\n  "])
@pytest.mark.parametrize(
    "replacement", ["01234567-0123-0123-0123-012345678901", "short"]
)
def test_placeholder_coordinates(
    mock_server_connection, compiled, leading, replacement
):
    from snowflake.snowpark._internal.analyzer.snowflake_plan import (
        CteSegment,
        PlanQueryType,
    )

    with Session(mock_server_connection) as session:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=True
        )
        placeholder = "query_id_place_holder_abcdefghij"
        body = leading + f"SELECT * FROM TABLE(RESULT_SCAN('{placeholder}')) WHERE x"
        owner = SnowflakePlan([Query(body)], body, session=session)
        owner.df_trace_nodes = [TraceNode(SrcPosition("owner.py", 23))]
        top = owner
        sql = body
        if compiled:
            top = SnowflakePlan([Query("SELECT 0")], "SELECT 0", session=session)
            prefix = f"WITH first AS (SELECT '{placeholder}'), second AS ("
            sql = prefix + body + ") SELECT * FROM second"
            top._last_execution_queries = {
                PlanQueryType.QUERIES: [
                    Query(
                        sql,
                        cte_segments=[
                            CteSegment(len(prefix), len(prefix) + len(body), owner)
                        ],
                    )
                ]
            }
        executed = sql.replace(placeholder, replacement).strip()
        offset = executed.index("WHERE x") + len("WHERE ")
        line = executed.count("\n", 0, offset)
        position = offset - executed.rfind("\n", 0, offset) - 1
        message = f"SQL compilation error: error line {line + 1} at position {position} invalid identifier"
        assert (
            'File "owner.py", line 23'
            in debug_utils.get_python_source_from_sql_error(top, message, executed)
        )
        assert debug_utils._resolve_error_line(top, line, position, executed) == (
            owner,
            0,
            len(body.strip()) - 1,
            False,
            owner.df_trace_nodes,
            False,
        )


@pytest.mark.parametrize("multiline", [False, True])
def test_cte_compilation_preserves_segment_owner_query(
    mock_server_connection, multiline
):
    from concurrent.futures import ThreadPoolExecutor
    from snowflake.snowpark._internal.analyzer.snowflake_plan import PlanQueryType
    from snowflake.snowpark._internal.analyzer.snowflake_plan_node import WithQueryBlock
    from snowflake.snowpark._internal.compiler.utils import get_snowflake_plan_queries

    with Session(mock_server_connection) as session:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=True
        )
        definition = SnowflakePlan([Query("SELECT 1")], "SELECT 1", session=session)
        block = WithQueryBlock("CTE", definition)
        body = "SELECT x" + ("\n" if multiline else " ") + "FROM CTE"
        plan = SnowflakePlan(
            [Query(body)], body, session=session, referenced_ctes={block: 2}
        )
        plan.df_trace_nodes = [TraceNode(SrcPosition("body.py", 42))]
        original_query = plan.queries[-1]

        def compile_query(_):
            return get_snowflake_plan_queries(
                plan, {"CTE": definition.queries[-1]}, {"CTE": definition}
            )

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(compile_query, range(16)))
        assert plan.queries[-1] is original_query
        assert original_query.sql == body
        assert original_query.cte_segments is None
        for result in results:
            compiled_query = result[PlanQueryType.QUERIES][-1]
            assert compiled_query is not original_query
            segment = compiled_query.cte_segments[-1]
            assert segment.plan is plan
            assert compiled_query.sql[segment.start : segment.end] == body
            top = SnowflakePlan([Query("SELECT 0")], "SELECT 0", session=session)
            top._last_execution_queries = result
            offset = compiled_query.sql.index("SELECT x") + len("SELECT ")
            line = compiled_query.sql.count("\n", 0, offset)
            position = offset - compiled_query.sql.rfind("\n", 0, offset) - 1
            message = f"SQL compilation error: error line {line + 1} at position {position} invalid identifier"
            assert (
                'File "body.py", line 42'
                in debug_utils.get_python_source_from_sql_error(
                    top, message, compiled_query.sql
                )
            )


@pytest.mark.parametrize(
    "replacement", ["01234567-0123-0123-0123-012345678901", "short"]
)
def test_substituted_text_has_no_exact_character_coordinate(replacement):
    sql = "SELECT 'query_id_place_holder_abcdefghij'"
    executed = f"SELECT '{replacement}'"
    assert debug_utils._original_query_offset(executed, sql, 9) is None
    assert debug_utils._original_query_offset(executed, sql, len(executed)) == len(sql)


@pytest.mark.parametrize(
    "template,replacements",
    [
        (
            "SELECT 'query_id_place_holder_abcdefghij' AS x",
            {
                "query_id_place_holder_abcdefghij": "01234567-0123-0123-0123-012345678901"
            },
        ),
        (
            'SELECT * FROM "DB"."SCHEMA".temp_name_placeholder_abc WHERE x',
            {'"DB"."SCHEMA".temp_name_placeholder_abc': "SNOWPARK_TEMP_TABLE_X"},
        ),
        (
            "SELECT 'query_id_place_holder_first'\nFROM temp_name_placeholder_second WHERE x",
            {
                "query_id_place_holder_first": "long-query-id-value",
                "temp_name_placeholder_second": "T",
            },
        ),
    ],
)
def test_placeholder_translation_preserves_every_unchanged_character(
    template, replacements
):
    executed_parts = []
    expected = []
    previous = 0
    for match in debug_utils._PLACEHOLDER.finditer(template):
        text = template[previous : match.start()]
        executed_parts.append(text)
        expected.extend(range(previous, match.start()))
        replacement = replacements[match.group()]
        executed_parts.append(replacement)
        expected.extend([match.start()] + [None] * (len(replacement) - 1))
        previous = match.end()
    executed_parts.append(template[previous:])
    expected.extend(range(previous, len(template) + 1))
    executed = "".join(executed_parts)
    assert [
        debug_utils._original_query_offset(executed, template, offset)
        for offset in range(len(executed) + 1)
    ] == expected
    assert (
        debug_utils._original_query_offset(executed + " changed", template, 0) is None
    )


def test_nested_and_adjacent_marker_roundtrip():
    first, second = format_uuid("first"), format_uuid("second")
    marked = f"({first}SELECT {second}1{second}{first}){second}SELECT 2{second}"
    assert remove_comments(marked, ["first", "second"]) == "(SELECT 1)SELECT 2"
    assert {
        interval.uuid
        for interval in get_line_numbers(marked, ["first", "second"], "parent")
    } == {"parent", "first", "second"}
