#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import copy
import os
import re
import tempfile
import traceback
import types
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest import mock

import pytest

import snowflake.snowpark.context as context

from snowflake.snowpark._internal.analyzer.analyzer_utils import cte_statement
from snowflake.snowpark._internal.analyzer.snowflake_plan import (
    CteSegment,
    PlanQueryType,
    Query,
    QueryLineInterval,
    SnowflakePlan,
)
from snowflake.snowpark._internal import debug_utils
import snowflake.snowpark.context as snowpark_context
from snowflake.snowpark.context import configure_development_features
from snowflake.snowpark._internal.analyzer.snowflake_plan_node import (
    SaveMode,
    SnowflakeCreateTable,
    TableCreationSource,
    WithQueryBlock,
)
from snowflake.snowpark.functions import col
from snowflake.snowpark.session import Session
from snowflake.snowpark._internal.compiler.query_generator import QueryGenerator
from snowflake.snowpark._internal.compiler.utils import (
    get_snowflake_plan_queries,
    resolve_and_update_snowflake_plan,
)
from snowflake.snowpark._internal.df_trace import SrcPosition, TraceNode
from snowflake.snowpark._internal.utils import (
    get_plan_from_pre_query_line_number,
    is_ast_enabled,
)
from snowflake.snowpark._internal.debug_utils import (
    DataFrameTraceNode,
    QueryProfiler,
    _format_source_location,
    _get_clause_trace_node,
    _get_cached_plan_from_line_number,
    _get_own_trace_nodes,
    _resolve_error_line,
    _select_clause_spans,
    get_line_less_error_context,
    get_python_source_from_sql_error,
)


@pytest.mark.parametrize(
    "recorded,target,expected",
    [
        ("T", "T_ORDERS", False),
        ("T_ORDERS", "T", False),
        ("db.s.t", '"DB"."S"."T"', True),
        ("S1.T", "S2.T", False),
        ("D1.S.T", "D2.S.T", False),
        ("S.T", "D.S.T", False),
        ("T", "D.S.T", True),
        ('"t"', "T", False),
        ('"a.b"', '"a"."b"', False),
        ('"a""b"', 'D.S."a""b"', True),
        ("", "T", False),
        ("T!", "T", False),
    ],
)
def test_object_name_matches(recorded, target, expected):
    assert debug_utils.object_name_matches(recorded, target) is expected


@pytest.mark.parametrize(
    "sql,target,expected",
    [
        ("create temp table T(a int)", "T", True),
        ("create transient table T(a int)", "T", True),
        ("create dynamic iceberg table D.S.T target_lag='1 day'", "D.S.T", True),
        ('create secure materialized view "s"."t" as select 1', '"s"."t"', True),
        ('create or replace temporary table "a.b"(a int)', '"a.b"', True),
        ('create table "a""b"(a int)', '"a""b"', True),
        ("create table if not exists T(a int)", "T", True),
        ("create table S1.T(a int)", "S2.T", False),
        ("create table T_ORDERS(a int)", "T", False),
        ("select 'create table T(a int)'", "T", False),
        ("-- create table T(a int)\nselect 1", "T", False),
        ("create table T! (a int)", "T", False),
    ],
)
def test_created_object_name(sql, target, expected):
    name = debug_utils.created_object_name(sql)
    assert bool(name and debug_utils.object_name_matches(name, target)) is expected


@pytest.mark.parametrize(
    "target,expected",
    [
        ("IDENTIFIER('OTHER') (a int)", None),
        ("identifier(?) (a int)", None),
        ("IdEnTiFiEr ($name) (a int)", None),
        ("IDENTIFIER /* target */ ('OTHER') (a int)", None),
        ("IDENTIFIER -- target\n ('OTHER') (a int)", None),
        ("IDENTIFIER(name_variable) (a int)", None),
        ("IDENTIFIER(:name_variable) (a int)", None),
        ("IDENTIFIER(%s) (a int)", None),
        ("IDENTIFIER($$OTHER$$) (a int)", None),
        ("IDENTIFIER(a int)", "IDENTIFIER"),
        ('IDENTIFIER("a" int)', "IDENTIFIER"),
        ('"IDENTIFIER"(a int)', '"IDENTIFIER"'),
        ("D.S.IDENTIFIER(a int)", "D.S.IDENTIFIER"),
        ("IDENTIFIER AS SELECT 1", "IDENTIFIER"),
    ],
)
def test_create_target_expression_is_not_an_object_token(target, expected):
    assert debug_utils.created_object_name("CREATE TEMP TABLE " + target) == expected


@pytest.mark.parametrize(
    "prior,current,error_name,expected",
    [
        ('D.S."a""b"', 'D.S."a""b"', 'D.S."a"b"', True),
        ('"a""b"', 'D.S."a""b"', '"a"b"', True),
        ('"a""""b"', '"a""""b"', '"a""b"', True),
        ('"a""b"', '"a""b"', '"a""b"', False),
        ('"a""b"', '"a""""b"', '"a""b"', False),
        ('""""', '""""', '"""', True),
        ('"a.b""c"', '"a.b""c"', '"a.b"c"', True),
        ('"a\'b""c"', '"a\'b""c"', '"a\'b"c"', True),
        ('" a""b "', '" a""b "', '" a"b "', True),
        ('S1."a""b"', 'S2."a""b"', '"a"b"', False),
        ('"A""b"', '"a""b"', '"a"b"', False),
        ('"a""b"', '"a""b"', '"a"b" ', False),
        ('"a""b"', '"a""b"', '"a"b', False),
        # Raw server quotes cannot distinguish these qualified/unqualified names.
        ('"a"."b"', '"a"."b"', '"a"."b"', False),
        ('"a"".""b"', '"a"".""b"', '"a"."b"', False),
    ],
)
def test_existing_object_context_server_rendered_names(
    prior, current, error_name, expected
):
    from snowflake.snowpark._internal.df_trace import ObjectCreationRegistry

    registry = ObjectCreationRegistry()
    registry.add("table", prior, SrcPosition("prior.py", 7), trace_call_id=1)
    registry.add("table", current, SrcPosition("current.py", 9), trace_call_id=2)
    plan = types.SimpleNamespace(
        session=types.SimpleNamespace(_df_trace_registry=registry), _df_trace_call_id=2
    )
    result = debug_utils.get_existing_object_context(
        plan, f"SQL compilation error: Object '{error_name}' already exists."
    )
    assert bool(result) is expected
    if expected:
        assert "prior.py: line 7." in result
        assert "current.py" not in result


@pytest.mark.parametrize(
    "server_name,expected",
    [
        ("D..T", "D..T"),
        ("D.S.T", "D.S.T"),
        ('D."s".T', 'D."s".T'),
        ('"s".T', '"s".T'),
        ('"a"b"', '"a""b"'),
        ('"a""b"', '"a""""b"'),
        ('"a".T."b"', None),
        ('"a"."b"', None),
        ("", None),
        ('""', None),
        ('"a"', '"a"'),
        ('"""', '""""'),
        ("T ", None),
        (" T", None),
        ("T\n", None),
        ("D.S.T.X", None),
        ("D...T", None),
        ("D.S.", None),
        ("D..", None),
        (".T", None),
        ('"unterminated', None),
    ],
)
def test_server_rendered_name_requires_unique_parse(server_name, expected):
    assert debug_utils._existing_object_sql_name(server_name) == expected


@pytest.mark.parametrize("expression", ["IDENTIFIER('OTHER')", "identifier(?)"])
def test_existing_object_context_ignores_dynamic_target(expression):
    from snowflake.snowpark._internal.df_trace import ObjectCreationRegistry

    registry = ObjectCreationRegistry()
    registry.add(
        "sql", f"CREATE TABLE {expression} (a int)", SrcPosition("other.py", 1), 1
    )
    registry.add("table", "D.S.IDENTIFIER", SrcPosition("current.py", 2), 2)
    plan = types.SimpleNamespace(
        session=types.SimpleNamespace(_df_trace_registry=registry), _df_trace_call_id=2
    )
    assert not debug_utils.get_existing_object_context(
        plan, "SQL compilation error: Object 'D.S.IDENTIFIER' already exists."
    )


def test_existing_object_context_uses_invocations_not_source_lines():
    from snowflake.snowpark._internal.df_trace import ObjectCreationRegistry

    registry = ObjectCreationRegistry()
    prior_src = SrcPosition("same.py", 12)
    registry.add("table", "T", SrcPosition("unrelated.py", 1), trace_call_id=1)
    registry.add("sql", "create temp table T_ORDERS(a int)", prior_src, trace_call_id=2)
    registry.add("table", "T_ORDERS", prior_src, trace_call_id=3)
    plan = types.SimpleNamespace(
        session=types.SimpleNamespace(_df_trace_registry=registry),
        _df_trace_call_id=3,
    )
    result = debug_utils.get_existing_object_context(
        plan, "SQL compilation error: Object 'T_ORDERS' already exists."
    )
    assert "same.py: line 12" in result
    assert "unrelated.py" not in result
    assert "earlier recorded reference" in result
    assert "created" not in result


@pytest.mark.parametrize("prior_call", [None, 3, 4])
def test_existing_object_context_rejects_unknown_current_and_later_calls(prior_call):
    from snowflake.snowpark._internal.df_trace import ObjectCreationRegistry

    registry = ObjectCreationRegistry()
    registry.add("table", "T", SrcPosition("other.py", 1), trace_call_id=prior_call)
    registry.add("table", "T", SrcPosition("current.py", 2), trace_call_id=3)
    plan = types.SimpleNamespace(
        session=types.SimpleNamespace(_df_trace_registry=registry),
        _df_trace_call_id=3,
    )
    assert not debug_utils.get_existing_object_context(
        plan, "SQL compilation error: Object 'T' already exists."
    )


@pytest.mark.parametrize(
    "prior,current,error_name,expected",
    [
        ("S1.T", "S2.T", "T", False),
        ("D1.S.T", "D2.S.T", "T", False),
        ('"t"', '"T"', "T", False),
        ("T", "T", "T", True),
        ("S.T", "S.T", "T", True),
    ],
)
def test_existing_object_context_retains_current_qualifiers(
    prior, current, error_name, expected
):
    from snowflake.snowpark._internal.df_trace import ObjectCreationRegistry

    registry = ObjectCreationRegistry()
    registry.add("table", prior, SrcPosition("prior.py", 1), trace_call_id=1)
    registry.add("table", current, SrcPosition("current.py", 2), trace_call_id=2)
    plan = types.SimpleNamespace(
        session=types.SimpleNamespace(_df_trace_registry=registry), _df_trace_call_id=2
    )
    before = registry.items()
    result = debug_utils.get_existing_object_context(
        plan, f"SQL compilation error: Object '{error_name}' already exists."
    )
    assert bool(result) is expected
    assert registry.items() == before


def test_existing_object_context_rejects_late_record_from_earlier_thread():
    from snowflake.snowpark._internal.df_trace import ObjectCreationRegistry

    registry = ObjectCreationRegistry()
    registry.add("table", "T", SrcPosition("current.py", 2), trace_call_id=3)
    registry.add("table", "T", SrcPosition("late.py", 1), trace_call_id=1)
    plan = types.SimpleNamespace(
        session=types.SimpleNamespace(_df_trace_registry=registry), _df_trace_call_id=3
    )
    assert not debug_utils.get_existing_object_context(
        plan, "SQL compilation error: Object 'T' already exists."
    )


def test_existing_object_context_requires_matching_current_record():
    from snowflake.snowpark._internal.df_trace import ObjectCreationRegistry

    registry = ObjectCreationRegistry()
    registry.add("table", "T", SrcPosition("prior.py", 1), trace_call_id=1)
    plan = types.SimpleNamespace(
        session=types.SimpleNamespace(_df_trace_registry=registry), _df_trace_call_id=2
    )
    for message in [
        "SQL compilation error: Object 'T' already exists.",
        "another error",
    ]:
        assert not debug_utils.get_existing_object_context(plan, message)
    plan._df_trace_call_id = None
    assert not debug_utils.get_existing_object_context(
        plan, "SQL compilation error: Object 'T' already exists."
    )


curr_file_path = os.path.dirname(os.path.abspath(__file__))
test_file_path = os.path.join(
    os.path.dirname(curr_file_path),
    "resources",
    "test_debug_utils_dir",
    "sample_read_file.txt",
)
test_write_file_path = os.path.join(
    os.path.dirname(curr_file_path),
    "resources",
    "test_debug_utils_dir",
    "sample_write_file.txt",
)


def _missing_object_plan(name, call_id, line):
    from snowflake.snowpark._internal.analyzer.snowflake_plan_node import SnowflakeTable

    plan = object.__new__(SnowflakePlan)
    plan.source_plan = object.__new__(SnowflakeTable)
    plan.source_plan.name = name
    plan.source_plan.children = []
    plan._df_trace_call_id = call_id
    plan.df_trace_nodes = [
        TraceNode(SrcPosition("reference.py", line), trace_call_id=call_id)
    ]
    return plan


def _missing_object_root(children):
    from snowflake.snowpark._internal.analyzer.snowflake_plan_node import LogicalPlan

    plan = object.__new__(SnowflakePlan)
    plan.source_plan = LogicalPlan()
    plan.source_plan.children = children
    plan._df_trace_call_id = 100
    plan.df_trace_nodes = [TraceNode(SrcPosition("final.py", 90), trace_call_id=100)]
    return plan


def _missing_object_context(plan, name="T"):
    return debug_utils.get_missing_object_context(
        plan,
        f"SQL compilation error: Object '{name}' does not exist or not authorized.",
    )


@pytest.mark.parametrize(
    "name,target",
    [
        ("T", "T"),
        ("db.s.t", "DB.S.T"),
        ('"a.b"', '"a.b"'),
        ('"a""b"', 'DB.S."a""b"'),
        ("T", "DB.S.T"),
        ("DB.S.T", "T"),
        ("DB..T", "DB..T"),
        ('"A\'B"', '"A\'B"'),
        ('"error line 1 at position 0"', '"error line 1 at position 0"'),
    ],
)
def test_missing_object_uses_matching_reference_without_mutation(name, target):
    reference = _missing_object_plan(name, 1, 10)
    unrelated = _missing_object_plan("OTHER", 2, 20)
    root = _missing_object_root([reference, unrelated, reference])
    snapshots = [list(plan.df_trace_nodes) for plan in (root, reference, unrelated)]
    for _ in range(2):
        assert _missing_object_context(root, target) == (
            f"\nMissing object '{target}' corresponds to Python source at reference.py: line 10.\n"
        )
        for plan, snapshot in zip((root, reference, unrelated), snapshots):
            assert plan.df_trace_nodes == snapshot


@pytest.mark.parametrize(
    "names,target",
    [
        (["T", "T"], "T"),
        (["S1.T", "S2.T"], "T"),
        (["T_ORDERS"], "T"),
        (['"t"'], "T"),
        (["VIEW"], "HIDDEN_TABLE"),
        (["S1.T"], "S2.T"),
        (["DB.S.T"], "S.T"),
        (["DB..T"], "DB.S.T"),
        (["T"], "invalid-name"),
        (["invalid-name"], "T"),
    ],
)
def test_missing_object_abstains_on_ambiguous_or_unmatched_references(names, target):
    root = _missing_object_root(
        [_missing_object_plan(name, index, 10) for index, name in enumerate(names)]
    )
    assert _missing_object_context(root, target) == ""


def test_missing_object_alias_uses_reference_invocation_not_alias():
    reference = _missing_object_plan("T", 1, 10)
    reference.df_trace_nodes.append(
        TraceNode(SrcPosition("alias.py", 20), trace_call_id=2)
    )
    assert "reference.py: line 10" in _missing_object_context(reference)
    assert "alias.py" not in _missing_object_context(reference)


def test_missing_object_reads_unresolved_selectable_without_resolving():
    from snowflake.snowpark._internal.analyzer.select_statement import (
        Selectable,
        SelectableEntity,
    )

    reference = _missing_object_plan("T", 1, 10)
    selectable = object.__new__(SelectableEntity)
    selectable.entity = reference.source_plan
    selectable._df_trace_call_id = 1
    selectable.df_trace_nodes = reference.df_trace_nodes
    selectable._snowflake_plan = None
    root = _missing_object_root([selectable])
    with mock.patch.object(
        Selectable,
        "snowflake_plan",
        new_callable=mock.PropertyMock,
        side_effect=AssertionError("resolved"),
    ):
        assert "reference.py: line 10" in _missing_object_context(root)
    assert selectable._snowflake_plan is None


def test_missing_object_recovers_reference_trace_from_parents():
    reference = _missing_object_plan("T", 1, 10)
    root = _missing_object_root([reference])
    root.df_trace_nodes[0].parents = reference.df_trace_nodes
    reference.df_trace_nodes = None
    assert "reference.py: line 10" in _missing_object_context(root)


@pytest.mark.parametrize("missing", ["call", "trace", "source"])
def test_missing_object_requires_reference_provenance(missing):
    reference = _missing_object_plan("T", 1, 10)
    if missing == "call":
        reference._df_trace_call_id = None
    elif missing == "trace":
        reference.df_trace_nodes = None
    else:
        reference.df_trace_nodes[0].src = None
    assert _missing_object_context(reference) == ""


def test_missing_object_abstains_for_raw_sql_even_beside_matching_table():
    from snowflake.snowpark._internal.analyzer.select_statement import SelectSQL

    raw = object.__new__(SelectSQL)
    raw.df_trace_nodes = []
    assert (
        _missing_object_context(
            _missing_object_root([_missing_object_plan("T", 1, 10), raw])
        )
        == ""
    )
    root = _missing_object_root([])
    root.source_plan = None
    assert _missing_object_context(root) == ""


def test_missing_object_traversal_budget_and_cycles(monkeypatch):
    reference = _missing_object_plan("T", 1, 10)
    root = _missing_object_root([reference])
    root.source_plan.children.append(root)
    assert "reference.py: line 10" in _missing_object_context(root)
    monkeypatch.setattr(debug_utils, "_MAX_MISSING_OBJECT_NODES", 2)
    assert _missing_object_context(root) == ""
    root.source_plan.children = [reference] * 3
    assert _missing_object_context(root) == ""


def test_missing_object_does_not_access_session_or_resolve_plans():
    reference = _missing_object_plan("T", 1, 10)
    root = _missing_object_root([reference])
    root.session = mock.Mock()
    root.session._get_result_attributes.side_effect = AssertionError("describe")
    root.session._analyzer.resolve.side_effect = AssertionError("resolve")
    root.session._df_trace_registry.items.side_effect = AssertionError("registry")
    assert "reference.py: line 10" in _missing_object_context(root)
    assert root.session.mock_calls == []


def test_missing_object_rejects_unknown_plan_and_conflicting_trace():
    assert _missing_object_context(_missing_object_root([object()])) == ""
    reference = _missing_object_plan("T", 1, 10)
    reference.df_trace_nodes.append(
        TraceNode(SrcPosition("conflict.py", 20), trace_call_id=1)
    )
    assert _missing_object_context(reference) == ""


def test_missing_object_rejects_unrecognized_error():
    assert debug_utils.get_missing_object_context(None, "unrelated error") == ""


def test_missing_object_concurrent_mixed_graph_is_read_only():
    from concurrent.futures import ThreadPoolExecutor

    from snowflake.snowpark._internal.analyzer.select_statement import SelectableEntity

    reference = _missing_object_plan('"a""b"', 1, 10)
    selectable = object.__new__(SelectableEntity)
    selectable.entity = reference.source_plan
    selectable._df_trace_call_id = 1
    selectable.df_trace_nodes = reference.df_trace_nodes
    selectable._snowflake_plan = reference
    root = _missing_object_root([selectable, reference])
    root.df_trace_nodes[0].parents = reference.df_trace_nodes
    root.source_plan.children.append(root)
    children = list(root.source_plan.children)
    traces = list(reference.df_trace_nodes)

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(
            executor.map(
                lambda _: _missing_object_context(root, 'DB.S."a""b"'), range(128)
            )
        )

    assert all("reference.py: line 10." in result for result in results)
    assert root.source_plan.children == children
    assert reference.df_trace_nodes == traces
    assert root.df_trace_nodes[0].parents == traces
    assert selectable._snowflake_plan is reference


@pytest.mark.parametrize(
    "start_line, end_line, start_column, end_column, expected, minor_py_version",
    [
        (1, 2, 2, 5, "34567890\n23456", 12),
        (1, 0, 1, 1, "1234567890", 9),
        (2, 4, 0, 20, "2345678901\n3456789012\n4567890123", 12),
        (1, 1, 0, 5, "12345", 11),
    ],
)
def test_read_file(
    mock_session,
    start_line,
    end_line,
    start_column,
    end_column,
    expected,
    minor_py_version,
):
    LineageNode = DataFrameTraceNode(TraceNode(SrcPosition("file.py", 1)))
    with mock.patch("sys.version_info", (3, minor_py_version)):
        result = LineageNode._read_file(
            filename=str(test_file_path),
            start_line=start_line,
            end_line=end_line,
            start_column=start_column,
            end_column=end_column,
        )
        assert result == expected


@pytest.mark.parametrize(
    "start_line, end_line, start_column, end_column, expected",
    [
        (0, 0, 0, 0, "test_debug_utils.py: line 0"),
        (1000, 1500, 50, 100, "test_debug_utils.py: lines 1000-1500"),
        (42, 42, 1, 20, "test_debug_utils.py: line 42"),
        (20, 25, 15, 15, "test_debug_utils.py: lines 20-25"),
    ],
)
def test_format_source_location(
    start_line, end_line, start_column, end_column, expected
):
    src = SrcPosition(
        filename="test_debug_utils.py",
        start_line=start_line,
        start_column=start_column,
        end_line=end_line,
        end_column=end_column,
    )

    result = _format_source_location(src)
    assert result == expected

    src = None
    assert _format_source_location(src) == ""


@pytest.mark.parametrize(
    "message, expected_output",
    [
        ("Test message for stdout", "Test message for stdout\n"),
        ("", "\n"),
        ("Multi\nline message", "Multi\nline message\n"),
    ],
)
def test_write_output_to_stdout(message, expected_output):
    mock_session = mock.MagicMock()
    profiler = QueryProfiler(mock_session)
    with mock.patch("sys.stdout") as mock_stdout:
        profiler._write_output(message)
        mock_stdout.write.assert_called_once_with(expected_output)


@pytest.mark.parametrize(
    "message, expected_content",
    [
        ("Test message for file", "Test message for file\n"),
        ("", "\n"),
        ("Multi\nline message", "Multi\nline message\n"),
        ("Message with special chars: @#$%", "Message with special chars: @#$%\n"),
    ],
)
def test_write_output_to_file(message, expected_content):
    mock_session = mock.MagicMock()
    open(test_write_file_path, "w").close()
    profiler = QueryProfiler(mock_session, test_write_file_path)
    profiler._write_output(message)
    profiler.close()
    with open(test_write_file_path, encoding="utf-8") as test_file:
        actual_content = test_file.read()
        assert actual_content == expected_content


def test_build_operator_tree():
    mock_session = mock.MagicMock()
    profiler = QueryProfiler(mock_session)
    operators_data = [
        {
            "OPERATOR_ID": 1,
            "OPERATOR_TYPE": "TableScan",
            "INPUT_ROWS": 1000,
            "OUTPUT_ROWS": 1000,
            "ROW_MULTIPLE": 1.0,
            "OVERALL_PERCENTAGE": 50.0,
            "OPERATOR_ATTRIBUTES": "table=test_table",
            "PARENT_OPERATORS": None,
        },
        {
            "OPERATOR_ID": 2,
            "OPERATOR_TYPE": "Filter",
            "INPUT_ROWS": 1000,
            "OUTPUT_ROWS": 500,
            "ROW_MULTIPLE": 0.5,
            "OVERALL_PERCENTAGE": 30.0,
            "OPERATOR_ATTRIBUTES": "condition=col1>10",
            "PARENT_OPERATORS": "[1]",
        },
    ]

    nodes, children, root_nodes = profiler.build_operator_tree(operators_data)
    assert len(nodes) == 2
    assert nodes[1]["id"] == 1
    assert nodes[1]["type"] == "TableScan"
    assert nodes[1]["input_rows"] == 1000
    assert nodes[1]["output_rows"] == 1000
    assert nodes[1]["row_multiple"] == 1.0
    assert nodes[1]["exec_time"] == 50.0
    assert nodes[1]["attributes"] == "table=test_table"

    assert nodes[2]["id"] == 2
    assert nodes[2]["type"] == "Filter"
    assert nodes[2]["input_rows"] == 1000
    assert nodes[2]["output_rows"] == 500

    assert len(children) == 2
    assert children[1] == [2]
    assert children[2] == []

    assert root_nodes == {1}


def test_build_operator_tree_with_default_values():
    mock_session = mock.MagicMock()
    profiler = QueryProfiler(mock_session)
    operators_data = [{}]

    nodes, _, _ = profiler.build_operator_tree(operators_data)

    assert nodes[0]["type"] == "N/A"
    assert nodes[0]["input_rows"] == 0
    assert nodes[0]["output_rows"] == 0
    assert nodes[0]["row_multiple"] == 0
    assert nodes[0]["exec_time"] == 0
    assert nodes[0]["attributes"] == "N/A"


def test_print_operator_tree_single_node():
    mock_session = mock.MagicMock()
    nodes = {
        1: {
            "id": 1,
            "type": "TableScan",
            "input_rows": 1000,
            "output_rows": 1000,
            "row_multiple": 1.0,
            "exec_time": 100.0,
        }
    }
    children = {1: []}

    # Create temporary file and get its path
    with tempfile.NamedTemporaryFile(
        mode="w", delete=False, suffix=".txt", encoding="utf-8"
    ) as temp_file:
        temp_path = temp_file.name

    try:
        profiler = QueryProfiler(mock_session, temp_path)
        profiler.print_operator_tree(nodes, children, 1)
        profiler.close()

        with open(temp_path, encoding="utf-8") as test_file:
            content = test_file.read()
            expected_content = (
                "└── [1] TableScan (In: 1,000, Out: 1,000, Mult: 1.00, Time: 100.00%)\n"
            )
            assert content == expected_content
    finally:
        os.unlink(temp_path)


def test_print_operator_tree_with_children():
    mock_session = mock.MagicMock()
    nodes = {
        1: {
            "id": 1,
            "type": "TableScan",
            "input_rows": 1000,
            "output_rows": 1000,
            "row_multiple": 1.0,
            "exec_time": 50.0,
        },
        2: {
            "id": 2,
            "type": "Filter",
            "input_rows": 1000,
            "output_rows": 500,
            "row_multiple": 0.5,
            "exec_time": 30.0,
        },
    }
    children = {1: [2], 2: []}

    with tempfile.NamedTemporaryFile(
        mode="w", delete=False, suffix=".txt", encoding="utf-8"
    ) as temp_file:
        temp_path = temp_file.name

    try:
        profiler = QueryProfiler(mock_session, temp_path)
        profiler.print_operator_tree(nodes, children, 1)
        profiler.close()

        with open(temp_path, encoding="utf-8") as test_file:
            content = test_file.read()
            expected_content = (
                "└── [1] TableScan (In: 1,000, Out: 1,000, Mult: 1.00, Time: 50.00%)\n"
                "    └── [2] Filter (In: 1,000, Out: 500, Mult: 0.50, Time: 30.00%)\n"
            )
            assert content == expected_content
    finally:
        os.unlink(temp_path)


def test_print_operator_tree_multiple_children():
    """Test printing a tree with multiple children."""
    mock_session = mock.MagicMock()
    nodes = {
        1: {
            "id": 1,
            "type": "Join",
            "input_rows": 2000,
            "output_rows": 1500,
            "row_multiple": 0.75,
            "exec_time": 60.0,
        },
        2: {
            "id": 2,
            "type": "TableScan",
            "input_rows": 1000,
            "output_rows": 1000,
            "row_multiple": 1.0,
            "exec_time": 20.0,
        },
        3: {
            "id": 3,
            "type": "TableScan",
            "input_rows": 1000,
            "output_rows": 1000,
            "row_multiple": 1.0,
            "exec_time": 20.0,
        },
    }
    children = {1: [2, 3], 2: [], 3: []}

    with tempfile.NamedTemporaryFile(
        mode="w", delete=False, suffix=".txt", encoding="utf-8"
    ) as temp_file:
        temp_path = temp_file.name

    try:
        profiler = QueryProfiler(mock_session, temp_path)
        profiler.print_operator_tree(nodes, children, 1)
        profiler.close()

        with open(temp_path, encoding="utf-8") as test_file:
            content = test_file.read()
            expected_content = (
                "└── [1] Join (In: 2,000, Out: 1,500, Mult: 0.75, Time: 60.00%)\n"
                "    ├── [2] TableScan (In: 1,000, Out: 1,000, Mult: 1.00, Time: 20.00%)\n"
                "    └── [3] TableScan (In: 1,000, Out: 1,000, Mult: 1.00, Time: 20.00%)\n"
            )
            assert content == expected_content
    finally:
        os.unlink(temp_path)


def test_print_operator_tree_three_levels():
    mock_session = mock.MagicMock()
    nodes = {
        1: {
            "id": 1,
            "type": "Join",
            "input_rows": 3000,
            "output_rows": 2000,
            "row_multiple": 0.67,
            "exec_time": 40.0,
        },
        2: {
            "id": 2,
            "type": "TableScan",
            "input_rows": 1000,
            "output_rows": 1000,
            "row_multiple": 1.0,
            "exec_time": 15.0,
        },
        3: {
            "id": 3,
            "type": "Filter",
            "input_rows": 2000,
            "output_rows": 1500,
            "row_multiple": 0.75,
            "exec_time": 25.0,
        },
        4: {
            "id": 4,
            "type": "TableScan",
            "input_rows": 2000,
            "output_rows": 2000,
            "row_multiple": 1.0,
            "exec_time": 20.0,
        },
        5: {
            "id": 5,
            "type": "Sort",
            "input_rows": 1500,
            "output_rows": 1500,
            "row_multiple": 1.0,
            "exec_time": 10.0,
        },
    }
    children = {1: [2, 3], 2: [], 3: [4], 4: [5], 5: []}

    with tempfile.NamedTemporaryFile(
        mode="w", delete=False, suffix=".txt", encoding="utf-8"
    ) as temp_file:
        temp_path = temp_file.name

    try:
        profiler = QueryProfiler(mock_session, temp_path)
        profiler.print_operator_tree(nodes, children, 1)
        profiler.close()

        with open(temp_path, encoding="utf-8") as test_file:
            content = test_file.read()
            expected_content = (
                "└── [1] Join (In: 3,000, Out: 2,000, Mult: 0.67, Time: 40.00%)\n"
                "    ├── [2] TableScan (In: 1,000, Out: 1,000, Mult: 1.00, Time: 15.00%)\n"
                "    └── [3] Filter (In: 2,000, Out: 1,500, Mult: 0.75, Time: 25.00%)\n"
                "        └── [4] TableScan (In: 2,000, Out: 2,000, Mult: 1.00, Time: 20.00%)\n"
                "            └── [5] Sort (In: 1,500, Out: 1,500, Mult: 1.00, Time: 10.00%)\n"
            )
            assert content == expected_content
    finally:
        os.unlink(temp_path)


@pytest.mark.parametrize(
    "prefix, is_last, expected_content",
    [
        (
            "  ",
            False,
            "  ├── [1] Filter (In: 500, Out: 250, Mult: 0.50, Time: 25.00%)\n",
        ),
        (
            "    ",
            True,
            "    └── [1] Filter (In: 500, Out: 250, Mult: 0.50, Time: 25.00%)\n",
        ),
        ("", False, "├── [1] Filter (In: 500, Out: 250, Mult: 0.50, Time: 25.00%)\n"),
        ("", True, "└── [1] Filter (In: 500, Out: 250, Mult: 0.50, Time: 25.00%)\n"),
    ],
)
def test_print_operator_tree_with_prefix(prefix, is_last, expected_content):
    mock_session = mock.MagicMock()
    nodes = {
        1: {
            "id": 1,
            "type": "Filter",
            "input_rows": 500,
            "output_rows": 250,
            "row_multiple": 0.5,
            "exec_time": 25.0,
        }
    }
    children = {1: []}

    with tempfile.NamedTemporaryFile(
        mode="w", delete=False, suffix=".txt", encoding="utf-8"
    ) as temp_file:
        temp_path = temp_file.name

    try:
        profiler = QueryProfiler(mock_session, temp_path)
        profiler.print_operator_tree(nodes, children, 1, prefix=prefix, is_last=is_last)
        profiler.close()

        with open(temp_path, encoding="utf-8") as test_file:
            content = test_file.read()
            assert content == expected_content
    finally:
        os.unlink(temp_path)


def test_print_operator_tree_to_stdout():
    mock_session = mock.MagicMock()
    # Create profiler without file path to write to stdout
    profiler = QueryProfiler(mock_session)
    nodes = {
        1: {
            "id": 1,
            "type": "TableScan",
            "input_rows": 100,
            "output_rows": 100,
            "row_multiple": 1.0,
            "exec_time": 10.0,
        }
    }
    children = {1: []}

    with mock.patch("sys.stdout") as mock_stdout:
        profiler.print_operator_tree(nodes, children, 1)
        expected_output = (
            "└── [1] TableScan (In: 100, Out: 100, Mult: 1.00, Time: 10.00%)\n"
        )
        mock_stdout.write.assert_called_once_with(expected_output)


def test_profile_query_with_mock_data():
    mock_session = mock.MagicMock()
    mock_cursor = mock.MagicMock()
    mock_session._conn._conn.cursor.return_value = mock_cursor

    # Mock the query info result (for fetchone)
    mock_cursor.fetchone.return_value = (
        "SELECT * FROM test",
        5000,
        "2023-01-01 10:00:00",
        "2023-01-01 10:00:05",
    )

    # Mock the operator stats result (for fetchall)
    mock_cursor.fetchall.return_value = [
        (1, "TableScan", "table=test_table", 1000, 1000, 1.0, 50.0),
        (2, "Filter", "condition=col1>10", 1000, 500, 0.5, 30.0),
    ]
    mock_cursor.description = [
        ("OPERATOR_ID",),
        ("OPERATOR_TYPE",),
        ("OPERATOR_ATTRIBUTES",),
        ("INPUT_ROWS",),
        ("OUTPUT_ROWS",),
        ("ROW_MULTIPLE",),
        ("OVERALL_PERCENTAGE",),
    ]

    query_id = "test_query_123"
    profiler = QueryProfiler(mock_session)

    with mock.patch("sys.stdout") as mock_stdout:
        profiler.profile_query(query_id)
        expected_info_query = f"""
            SELECT
                query_text,
                total_elapsed_time,
                start_time,
                end_time
            FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY())
            WHERE query_id = '{query_id}'
            LIMIT 1
        """
        expected_stats_query = f"""
            SELECT
                operator_id,
                operator_type,
                operator_attributes,
                operator_statistics:input_rows::number as input_rows,
                operator_statistics:output_rows::number as output_rows,
                CASE
                    WHEN operator_statistics:input_rows::number > 0
                    THEN operator_statistics:output_rows::number / operator_statistics:input_rows::number
                    ELSE NULL
                END as row_multiple,
                execution_time_breakdown:overall_percentage::number as overall_percentage
            FROM TABLE(get_query_operator_stats('{query_id}'))
            ORDER BY step_id, operator_id
            """
        assert mock_cursor.execute.call_count == 2
        calls = mock_cursor.execute.call_args_list
        assert calls[0][0][0] == expected_info_query
        assert calls[1][0][0] == expected_stats_query
        assert mock_stdout.write.call_count > 0
        output_calls = [call.args[0] for call in mock_stdout.write.call_args_list]
        header_found = any(
            "=== Analyzing Query test_query_123 ===" in call for call in output_calls
        )
        assert header_found


def test_profile_query_output_to_file():
    """Test profile_query function writing output to a file."""
    mock_session = mock.MagicMock()
    mock_cursor = mock.MagicMock()
    mock_session._conn._conn.cursor.return_value = mock_cursor
    mock_cursor.fetchone.return_value = (
        "SELECT * FROM test",
        3000,
        "2023-01-01 09:00:00",
        "2023-01-01 09:00:03",
    )
    mock_cursor.fetchall.return_value = [
        (1, "TableScan", "table=test_table", 1000, 1000, 1.0, 50.0),
    ]
    mock_cursor.description = [
        ("OPERATOR_ID",),
        ("OPERATOR_TYPE",),
        ("OPERATOR_ATTRIBUTES",),
        ("INPUT_ROWS",),
        ("OUTPUT_ROWS",),
        ("ROW_MULTIPLE",),
        ("OVERALL_PERCENTAGE",),
    ]

    query_id = "test_query_456"

    with tempfile.NamedTemporaryFile(
        mode="w", delete=False, suffix=".txt", encoding="utf-8"
    ) as temp_file:
        temp_path = temp_file.name

    try:
        profiler = QueryProfiler(mock_session, temp_path)
        profiler.profile_query(query_id)
        profiler.close()
        with open(temp_path, encoding="utf-8") as test_file:
            content = test_file.read()
            assert "=== Analyzing Query test_query_456 ===" in content
            assert "QUERY OPERATOR TREE" in content
            assert "DETAILED OPERATOR STATISTICS" in content
            assert "TableScan" in content
    finally:
        os.unlink(temp_path)


def test_profile_query_empty_results():
    """Test profile_query function with empty database results."""
    mock_session = mock.MagicMock()
    mock_cursor = mock.MagicMock()
    mock_session._conn._conn.cursor.return_value = mock_cursor
    mock_cursor.fetchone.return_value = (
        "SELECT * FROM empty",
        1000,
        "2023-01-01 08:00:00",
        "2023-01-01 08:00:01",
    )
    mock_cursor.fetchall.return_value = []
    mock_cursor.description = [
        ("OPERATOR_ID",),
        ("OPERATOR_TYPE",),
        ("OPERATOR_ATTRIBUTES",),
        ("INPUT_ROWS",),
        ("OUTPUT_ROWS",),
        ("ROW_MULTIPLE",),
        ("OVERALL_PERCENTAGE",),
    ]

    query_id = "empty_query_789"
    profiler = QueryProfiler(mock_session)
    with mock.patch("sys.stdout") as mock_stdout:
        profiler.profile_query(query_id)
        output_calls = [call.args[0] for call in mock_stdout.write.call_args_list]
        header_found = any(
            "=== Analyzing Query empty_query_789 ===" in call for call in output_calls
        )
        assert header_found
        tree_header_found = any("QUERY OPERATOR TREE" in call for call in output_calls)
        assert not tree_header_found


def test_profile_query_with_complex_attributes():
    """Test profile_query function with complex operator attributes containing newlines."""
    mock_session = mock.MagicMock()
    mock_cursor = mock.MagicMock()
    mock_session._conn._conn.cursor.return_value = mock_cursor
    mock_cursor.fetchone.return_value = (
        "SELECT * FROM complex",
        2000,
        "2023-01-01 07:00:00",
        "2023-01-01 07:00:02",
    )
    complex_attrs = "join_condition=table1.id=table2.id\ntype=inner\nrows=1000"
    mock_cursor.fetchall.return_value = [
        (1, "Join", complex_attrs, 2000, 1500, 0.75, 40.0),
    ]
    mock_cursor.description = [
        ("OPERATOR_ID",),
        ("OPERATOR_TYPE",),
        ("OPERATOR_ATTRIBUTES",),
        ("INPUT_ROWS",),
        ("OUTPUT_ROWS",),
        ("ROW_MULTIPLE",),
        ("OVERALL_PERCENTAGE",),
    ]

    query_id = "complex_query_202"

    with tempfile.NamedTemporaryFile(
        mode="w", delete=False, suffix=".txt", encoding="utf-8"
    ) as temp_file:
        temp_path = temp_file.name

    try:
        profiler = QueryProfiler(mock_session, temp_path)
        profiler.profile_query(query_id)
        profiler.close()
        with open(temp_path, encoding="utf-8") as test_file:
            content = test_file.read()
            lines = content.split("\n")
            detail_section = False
            for line in lines:
                if "DETAILED OPERATOR STATISTICS" in line:
                    detail_section = True
                elif detail_section and "Join" in line:
                    assert (
                        "join_condition=table1.id=table2.id type=inner rows=1000"
                        in line
                    )
                    break
    finally:
        os.unlink(temp_path)


def _plan_with_query(sql, intervals, uuid="top", schema_query=None):
    plan = mock.Mock(spec=SnowflakePlan)
    plan.uuid = uuid
    plan.source_plan = None
    plan.children_plan_nodes = []
    plan.schema_query = schema_query
    plan._schema_query_line_intervals = []
    plan.queries = [Query(sql, query_line_intervals=intervals)]
    plan.df_trace_nodes = None
    plan._last_execution_queries = None
    return plan


def test_resolve_error_line_uses_the_plan_for_its_own_sql():
    plan = _plan_with_query(" SELECT 1\nFROM t", [QueryLineInterval(0, 1, "top")])
    plan.df_trace_nodes = [_trace_node(11)]
    # no executed sql known, the same sql (it is stripped before it is sent), the schema query
    assert _resolve_error_line(plan, 1, 0, None) == (
        plan,
        1,
        0,
        False,
        plan.df_trace_nodes,
        False,
    )
    assert _resolve_error_line(plan, 1, 0, "SELECT 1\nFROM t") == (
        plan,
        1,
        0,
        False,
        plan.df_trace_nodes,
        False,
    )
    plan.schema_query = "SELECT 1\nFROM t LIMIT 0"
    plan._schema_query_line_intervals = [QueryLineInterval(0, 1, plan.uuid)]
    assert _resolve_error_line(plan, 1, 0, "SELECT 1\nFROM t LIMIT 0") == (
        plan,
        None,
        0,
        True,
        plan.df_trace_nodes,
        False,
    )


def test_schema_coordinates_do_not_use_execution_intervals(line_less_session):
    child = SnowflakePlan(
        [Query("SELECT child")], "SELECT 1", session=line_less_session
    )
    child.df_trace_nodes = [_trace_node(10)]
    top = SnowflakePlan(
        [Query(f"SELECT * FROM (\n-- {child.uuid}\nSELECT child\n-- {child.uuid}\n)")],
        "SELECT *\nFROM (SELECT 1)\nJOIN (SELECT 2) ON bad",
        session=line_less_session,
        source_plan=types.SimpleNamespace(children=[child]),
    )
    top.df_trace_nodes = child.df_trace_nodes + [_trace_node(20)]
    context = get_python_source_from_sql_error(
        top, "SQL compilation error: error line 3 at position 19", top.schema_query
    )
    assert re.findall(r'File "f\.py", line (\d+)', context) == ["20"]
    line_less_session._conn._cursor._describe_internal.assert_not_called()


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("multiline", [False, True])
@pytest.mark.parametrize("copier", [None, copy.copy, copy.deepcopy])
@pytest.mark.parametrize("wrapper", ["sort", "limit", "filter", "nested_project"])
def test_schema_mapping_preserves_inherited_context(
    offline_compiler_session, simplifier, cte, multiline, copier, wrapper
):
    import sys
    from contextlib import ExitStack

    from snowflake.connector.errors import ProgrammingError
    from snowflake.snowpark._internal.analyzer import snowflake_plan
    from snowflake.snowpark._internal.analyzer.select_statement import Selectable
    from snowflake.snowpark.exceptions import SnowparkSQLException

    session = offline_compiler_session
    session.sql_simplifier_enabled = simplifier
    session._cte_optimization_enabled = cte
    session._large_query_breakdown_enabled = False
    configure_development_features(
        enable_dataframe_trace_on_error=True, enable_eager_schema_validation=False
    )
    (
        session._enable_multiline_queries
        if multiline
        else session._disable_multiline_queries
    )()
    source = session.sql("SELECT 1 AS A")
    culprit = sys._getframe().f_lineno + 1
    bad = source.select(col("BAD").alias("B"))
    if wrapper == "sort":
        result = bad.sort("B")
    elif wrapper == "limit":
        result = bad.limit(1)
    elif wrapper == "filter":
        result = bad.filter(col("B") > 0)
    else:
        result = bad.limit(1).select((col("B") + 1).alias("C"))
    plan = copier(result._plan) if copier else result._plan
    sql = plan.schema_query.strip()
    offset = sql.index('"BAD"')
    line = sql.count("\n", 0, offset) + 1
    position = offset - sql.rfind("\n", 0, offset) - 1
    original = ProgrammingError(
        msg=f"SQL compilation error: error line {line} at position {position}\ninvalid identifier 'BAD'",
        errno=904,
        sqlstate="42000",
        sfqid="schema-inherited-context",
    )
    original.query = sql
    mapper = snowflake_plan.get_python_source_from_sql_error

    def guarded_mapper(*args):
        with ExitStack() as stack:
            for owner, method in (
                (session, "_get_result_attributes"),
                (session._conn, "run_query"),
                (Selectable, "get_snowflake_plan"),
            ):
                stack.enter_context(
                    mock.patch.object(
                        owner, method, side_effect=AssertionError("diagnostic SQL")
                    )
                )
            return mapper(*args)

    with mock.patch.object(
        SnowflakePlan,
        "quoted_identifiers",
        new_callable=mock.PropertyMock,
        return_value=['"A"', '"B"'],
    ), mock.patch.object(
        snowflake_plan, "analyze_attributes", side_effect=original
    ), mock.patch.object(
        snowflake_plan, "cached_analyze_attributes", side_effect=original
    ), mock.patch.object(
        snowflake_plan, "get_python_source_from_sql_error", side_effect=guarded_mapper
    ) as guarded:
        with pytest.raises(SnowparkSQLException) as caught:
            plan._analyze_attributes()
    context = caught.value.debug_context
    mapping = context.split("Trace of the most recent")[0]
    assert f'File "{__file__}", line {culprit}\n' in mapping
    assert "Trace of the most recent" in context
    assert caught.value.query == sql
    assert caught.value.conn_error is original
    assert caught.value.sfqid == original.sfqid
    assert guarded.call_count == 1


@pytest.mark.parametrize("offline_compiler_session", [True], indirect=True)
@pytest.mark.parametrize("cte", [False, True])
def test_schema_routing_survives_schema_cache_replacement(
    offline_compiler_session, cte, monkeypatch
):
    import sys

    from snowflake.snowpark._internal.analyzer.analyzer_utils import format_uuid
    from snowflake.snowpark._internal.analyzer.unary_plan_node import Project

    session = offline_compiler_session
    assert session._conn._thread_safe_session_enabled is True
    session.sql_simplifier_enabled = True
    session._cte_optimization_enabled = cte
    session._large_query_breakdown_enabled = False
    source = session.sql("SELECT 1 AS A")
    culprit = sys._getframe().f_lineno + 1
    bad = source.select(col("BAD").alias("B"))
    child = bad.sort("B")._plan
    top = SnowflakePlan(
        [Query("SELECT final")],
        f"SELECT * FROM (\n{format_uuid(child.uuid)}{child.schema_query}{format_uuid(child.uuid)}\n)",
        session=session,
        source_plan=Project([], child),
    )
    sql = top.schema_query.strip()
    offset = sql.index('"BAD"')
    line = sql.count("\n", 0, offset) + 1
    position = offset - sql.rfind("\n", 0, offset) - 1
    error = f"SQL compilation error: error line {line} at position {position}"
    session._conn._cursor._describe_internal.reset_mock()
    session._conn._cursor._describe_internal.side_effect = AssertionError(
        "diagnostics must not describe"
    )
    expected = get_python_source_from_sql_error(top, error, sql)
    assert f'File "{__file__}", line {culprit}\n' in expected
    barrier = Barrier(2, timeout=10)

    def resolve_then_pause(*args):
        resolved = _resolve_error_line(*args)
        assert resolved is not None
        owner, line_number, _, schema_error, trace_nodes, cached_only = resolved
        assert cached_only is False
        assert line_number is None
        assert schema_error is True
        assert trace_nodes is owner.df_trace_nodes
        barrier.wait()
        barrier.wait()
        return resolved

    monkeypatch.setattr(debug_utils, "_resolve_error_line", resolve_then_pause)

    def replace_schema_cache():
        barrier.wait()
        top.schema_query = "SELECT 1 AS metadata"
        barrier.wait()

    with ThreadPoolExecutor(max_workers=2) as executor:
        diagnostic = executor.submit(get_python_source_from_sql_error, top, error, sql)
        writer = executor.submit(replace_schema_cache)
        writer.result(timeout=15)
        assert diagnostic.result(timeout=15) == expected
    assert top._schema_query_line_intervals == []
    session._conn._cursor._describe_internal.assert_not_called()


@pytest.mark.parametrize("copier", [copy.copy, copy.deepcopy])
@pytest.mark.parametrize("cte", [False, True])
def test_schema_intervals_survive_copy_and_invalidate_on_replacement(
    line_less_session, copier, cte
):
    from snowflake.snowpark._internal.analyzer.analyzer_utils import format_uuid
    from snowflake.snowpark._internal.analyzer.unary_plan_node import Project

    line_less_session._cte_optimization_enabled = cte
    child = SnowflakePlan(
        [Query("SELECT execution")], "SELECT bad", session=line_less_session
    )
    child.df_trace_nodes = [_trace_node(10)]
    schema = f"SELECT * FROM (\n{format_uuid(child.uuid)}{child.schema_query}{format_uuid(child.uuid)}\n)"
    top = SnowflakePlan(
        [Query("SELECT final")],
        schema,
        session=line_less_session,
        source_plan=Project([], child),
    )
    top.df_trace_nodes = child.df_trace_nodes + [_trace_node(20)]
    before = list(top._schema_query_line_intervals)
    copied = copier(top)
    child_line = top.schema_query.split("\n").index("SELECT bad")
    for plan in (top, copied):
        result = _resolve_error_line(plan, child_line, 7, plan.schema_query)
        assert result is not None
        owner, line_number, _, schema_error, trace_nodes, cached_only = result
        assert cached_only is False
        assert owner.df_trace_nodes == child.df_trace_nodes
        assert trace_nodes is owner.df_trace_nodes
        assert line_number is None
        assert owner is not plan
        assert schema_error is True
    assert top._schema_query_line_intervals == before
    assert copied._schema_query_line_intervals is not top._schema_query_line_intervals
    copied.schema_query = "SELECT metadata"
    assert copied._schema_query_line_intervals == []
    assert _resolve_error_line(copied, 0, 7, copied.schema_query) is None
    assert top._schema_query_line_intervals == before
    line_less_session._conn._cursor._describe_internal.assert_not_called()


@pytest.mark.parametrize(
    "mismatch", ["rewritten", "uncached", "missing", "out_of_range", "negative"]
)
def test_schema_lookup_does_not_resolve_or_reuse_execution_layout(
    line_less_session, mismatch
):
    from snowflake.snowpark._internal.analyzer.select_statement import (
        SelectSnowflakePlan,
    )

    child = SnowflakePlan(
        [Query("SELECT bad")], "SELECT schema", session=line_less_session
    )
    child.df_trace_nodes = [_trace_node(10)]
    top = SnowflakePlan(
        [Query("SELECT execution")], "SELECT bad", session=line_less_session
    )
    top.source_plan = types.SimpleNamespace(children=[child])
    top.df_trace_nodes = [_trace_node(20)]
    top._schema_query_line_intervals = [QueryLineInterval(0, 0, child.uuid)]
    if mismatch == "uncached":
        selectable = mock.Mock(
            spec=SelectSnowflakePlan, uuid=child.uuid, _snowflake_plan=None
        )
        top.source_plan.children = [selectable]
    elif mismatch == "missing":
        top.source_plan.children = []
    line = 1 if mismatch == "out_of_range" else -1 if mismatch == "negative" else 0
    assert _resolve_error_line(top, line, 7, top.schema_query) is None
    line_less_session._conn._cursor._describe_internal.assert_not_called()


@pytest.mark.parametrize("trace_sql_errors", [False, True])
@pytest.mark.parametrize("trace_on_error", [False, True])
@pytest.mark.parametrize("broken", ["source", "lineage"])
def test_debug_builders_fail_independently(
    line_less_session, monkeypatch, trace_sql_errors, trace_on_error, broken
):
    from snowflake.connector.errors import ProgrammingError
    from snowflake.snowpark._internal.analyzer import snowflake_plan
    from snowflake.snowpark.exceptions import SnowparkSQLException

    session = line_less_session
    configure_development_features(
        enable_trace_sql_errors_to_dataframe=trace_sql_errors,
        enable_dataframe_trace_on_error=trace_on_error,
    )
    plan = SnowflakePlan([Query("SELECT 1")], "SELECT 1", session=session)
    plan.df_trace_nodes = [_trace_node(10)]
    error = ProgrammingError(
        msg="SQL compilation error: error line 1 at position 7", errno=1044
    )
    error.query = "SELECT 1"
    error.sfqid = "original-query-id"
    source = mock.Mock(return_value="source context")
    lineage = mock.Mock(return_value="lineage context")
    (source if broken == "source" else lineage).side_effect = ValueError(
        "broken builder"
    )
    monkeypatch.setattr(snowflake_plan, "get_python_source_from_sql_error", source)
    monkeypatch.setattr(snowflake_plan, "get_df_transform_trace_message", lineage)

    @SnowflakePlan.Decorator.wrap_exception
    def fail(top):
        raise error

    with pytest.raises(SnowparkSQLException) as caught:
        fail(plan)
    context = caught.value.debug_context or ""
    assert ("source context" in context) == (trace_sql_errors and broken != "source")
    assert ("lineage context" in context) == (trace_on_error and broken != "lineage")
    assert source.call_count == int(trace_sql_errors)
    assert lineage.call_count == int(trace_on_error)
    assert caught.value.conn_error is error
    assert caught.value.query == error.query
    assert caught.value.sfqid == error.sfqid
    assert "broken builder" not in str(caught.value)
    session._conn._cursor._describe_internal.assert_not_called()


@pytest.mark.parametrize(
    "object_error", ["does not exist or not authorized", "already exists"]
)
def test_lineage_failure_preserves_object_context(
    line_less_session, monkeypatch, object_error
):
    from snowflake.connector.errors import ProgrammingError
    from snowflake.snowpark._internal.analyzer import snowflake_plan
    from snowflake.snowpark.exceptions import SnowparkSQLException

    configure_development_features(enable_dataframe_trace_on_error=True)
    plan = SnowflakePlan([Query("SELECT 1")], "SELECT 1", session=line_less_session)
    plan.df_trace_nodes = [_trace_node(10)]
    error = ProgrammingError(msg=f"SQL compilation error: Object 'T' {object_error}")
    monkeypatch.setattr(
        snowflake_plan,
        "get_df_transform_trace_message",
        mock.Mock(side_effect=ValueError("broken lineage")),
    )
    context_builder = mock.Mock(return_value="object context")
    monkeypatch.setattr(
        snowflake_plan,
        "get_existing_object_context"
        if object_error == "already exists"
        else "get_missing_object_context",
        context_builder,
    )

    @SnowflakePlan.Decorator.wrap_exception
    def fail(top):
        raise error

    with pytest.raises(SnowparkSQLException) as caught:
        fail(plan)
    assert "object context" in caught.value.debug_context
    assert caught.value.conn_error is error
    context_builder.assert_called_once_with(plan, error.msg)
    line_less_session._conn._cursor._describe_internal.assert_not_called()


def test_resolve_error_line_fills_in_placeholders():
    # e.g. session.sql("show ..."): the id of the SHOW query is filled in when it runs
    plan = _plan_with_query(
        "SELECT *\nFROM (SELECT * FROM TABLE(RESULT_SCAN('query_id_place_holder_Ab12')))",
        [QueryLineInterval(0, 1, "top")],
    )
    executed = "SELECT *\nFROM (SELECT * FROM TABLE(RESULT_SCAN('01c83c55-0a1c-4195-000c-a91555b7ea9f')))"
    assert _resolve_error_line(plan, 1, 0, executed) == (
        plan,
        1,
        0,
        False,
        plan.df_trace_nodes,
        False,
    )
    # another query is still not mapped with these intervals
    assert _resolve_error_line(plan, 1, 0, "SELECT *\nFROM other") is None
    # e.g. a reader: the name of its temp file format is filled in when it runs
    plan = _plan_with_query(
        'SELECT $1\nFROM @s/a.csv( FILE_FORMAT  => \'"DB"."PUBLIC".temp_name_placeholder_x1\')',
        [QueryLineInterval(0, 1, "top")],
    )
    executed = (
        "SELECT $1\nFROM @s/a.csv( FILE_FORMAT  => 'SNOWPARK_TEMP_FILE_FORMAT_J6N7')"
    )
    assert _resolve_error_line(plan, 1, 0, executed) == (
        plan,
        1,
        0,
        False,
        plan.df_trace_nodes,
        False,
    )


@pytest.mark.parametrize("cached_only", [False, True])
@pytest.mark.parametrize("decoy_first", [False, True])
def test_error_line_routing_uses_only_the_matched_segment(
    cached_only, decoy_first, monkeypatch
):
    owner = _plan_with_query("SELECT bad", [QueryLineInterval(0, 0, "owner")], "owner")
    owner.df_trace_nodes = [_trace_node(10)]
    top = _plan_with_query("SELECT original", [])
    query = Query(
        "SELECT bad",
        cte_segments=[CteSegment(0, len("SELECT bad"), owner, cached_only=cached_only)],
    )
    decoy = Query(
        "SELECT unrelated",
        cte_segments=[
            CteSegment(0, len("SELECT unrelated"), owner, cached_only=not cached_only)
        ],
    )
    top._last_execution_queries = {
        PlanQueryType.QUERIES: [decoy, query] if decoy_first else [query, decoy]
    }
    assert _resolve_error_line(top, 0, 7, query.sql) == (
        owner,
        0,
        7,
        False,
        owner.df_trace_nodes,
        cached_only,
    )
    cached = mock.Mock(wraps=_get_cached_plan_from_line_number)
    legacy = mock.Mock(return_value=(owner, owner.df_trace_nodes, 0, 7))
    monkeypatch.setattr(
        "snowflake.snowpark._internal.debug_utils._get_cached_plan_from_line_number",
        cached,
    )
    monkeypatch.setattr(
        "snowflake.snowpark._internal.utils._get_plan_from_sql_coordinates", legacy
    )
    message = get_python_source_from_sql_error(
        top, "SQL compilation error: error line 1 at position 7", query.sql
    )
    assert re.findall(r'File "f\.py", line (\d+)', message) == ["10"]
    selected, unselected = (cached, legacy) if cached_only else (legacy, cached)
    selected.assert_called_once_with(owner, 0, 7)
    unselected.assert_not_called()


@pytest.mark.parametrize("child_has_nodes", [False, True])
def test_cached_lqb_lookup_uses_local_provenance_without_mutation(child_has_nodes):
    child = _plan_with_query("SELECT bad", [QueryLineInterval(0, 0, "child")], "child")
    child.df_trace_nodes = [_trace_node(10)] if child_has_nodes else None
    partition_sql = "SELECT * FROM (\nSELECT bad\n)"
    partition = _plan_with_query(
        partition_sql, [QueryLineInterval(1, 1, "child")], "partition"
    )
    partition.children_plan_nodes = [child]
    top = _plan_with_query("SELECT original", [])
    original = child.df_trace_nodes
    for parent_line in (20, 30, 20):
        partition.df_trace_nodes = [_trace_node(parent_line)]
        query = Query(
            partition_sql,
            cte_segments=[
                CteSegment(0, len(partition_sql), partition, cached_only=True)
            ],
        )
        top._last_execution_queries = {PlanQueryType.QUERIES: [query]}
        with mock.patch(
            "snowflake.snowpark._internal.utils._get_plan_from_sql_coordinates",
            side_effect=AssertionError("diagnostics must only use cached SQL"),
        ):
            message = get_python_source_from_sql_error(
                top, "SQL compilation error: error line 2 at position 7", query.sql
            )
        assert re.findall(r'File "f\.py", line (\d+)', message) == [
            str(10 if child_has_nodes else parent_line)
        ]
        assert child.df_trace_nodes is original


@pytest.mark.parametrize("cached_only", [False, True])
@pytest.mark.parametrize("token, expected", [("bad", "10"), ("WHERE", "20")])
def test_cached_lookup_uses_inline_child_offsets(cached_only, token, expected):
    from snowflake.snowpark._internal.analyzer.analyzer_utils import format_uuid
    from snowflake.snowpark._internal.utils import get_line_numbers, remove_comments

    child = _plan_with_query("SELECT bad", [QueryLineInterval(0, 0, "child")], "child")
    child.df_trace_nodes = [_trace_node(10)]
    # The inline child shares its only line with the parent's SQL.
    commented = f"SELECT * FROM ({format_uuid('child')}SELECT bad{format_uuid('child')}) WHERE x"
    partition_sql = remove_comments(commented, ["child"])
    partition = _plan_with_query(
        partition_sql, get_line_numbers(commented, ["child"], "partition"), "partition"
    )
    partition.children_plan_nodes = [child]
    partition.df_trace_nodes = [_trace_node(20)]
    top = _plan_with_query("SELECT original", [])
    query = Query(
        partition_sql,
        cte_segments=[
            CteSegment(0, len(partition_sql), partition, cached_only=cached_only)
        ],
    )
    top._last_execution_queries = {PlanQueryType.QUERIES: [query]}
    position = partition_sql.index(token)
    error = f"SQL compilation error: error line 1 at position {position}"
    message = get_python_source_from_sql_error(top, error, query.sql)
    assert re.findall(r'File "f\.py", line (\d+)', message) == [expected]
    if cached_only and token == "bad":
        # A child whose cached SQL no longer matches the piece proves no owner.
        child.queries = [Query("SELECT stale")]
        assert get_python_source_from_sql_error(top, error, query.sql) == ""


def test_resolve_error_line_skips_unknown_rewritten_sql():
    plan = _plan_with_query("SELECT 1\nFROM t", [QueryLineInterval(0, 1, "top")])
    # e.g. a query of large query breakdown: never map it with these intervals
    assert _resolve_error_line(plan, 1, 0, "CREATE TEMP TABLE x AS SELECT 1") is None
    plan._last_execution_queries = {
        PlanQueryType.QUERIES: [Query("CREATE TEMP TABLE x AS SELECT 1")]
    }
    assert _resolve_error_line(plan, 0, 0, "CREATE TEMP TABLE x AS SELECT 1") is None


@pytest.mark.parametrize("trace_enabled", [False, True])
def test_reresolved_query_intervals_keep_the_existing_owner(
    mock_session, monkeypatch, trace_enabled
):
    monkeypatch.setattr(
        "snowflake.snowpark.context._enable_trace_sql_errors_to_dataframe",
        trace_enabled,
    )
    from snowflake.snowpark._internal.analyzer.unary_plan_node import Project

    node = SnowflakePlan(
        [Query("SELECT 0")], None, source_plan=Project([], None), session=mock_session
    )
    resolved = SnowflakePlan(
        [Query("SELECT bad\nFROM child")], None, session=mock_session
    )
    intervals = [
        QueryLineInterval(0, 0, resolved.uuid),
        QueryLineInterval(1, 1, "child"),
    ]
    resolved.queries[-1].query_line_intervals = intervals
    original_query = resolved.queries[-1]
    generator = mock.Mock()
    generator.resolve.return_value = resolved
    resolve_and_update_snowflake_plan(node, generator)
    assert resolved.queries[-1] is original_query
    assert original_query.query_line_intervals == intervals
    assert node.queries[-1].sql == original_query.sql
    if trace_enabled:
        assert node.queries[-1] is not original_query
        assert node.queries[-1].query_line_intervals == [
            QueryLineInterval(0, 0, node.uuid),
            QueryLineInterval(1, 1, "child"),
        ]
        node.df_trace_nodes = [_trace_node(42)]
        assert 'File "f.py", line 42' in get_python_source_from_sql_error(
            node,
            "SQL compilation error: error line 1 at position 7",
            node.queries[-1].sql,
        )
    else:
        assert node.queries[-1] is original_query


@pytest.fixture
def offline_compiler_session(mock_server_connection, request):
    # Real Session/analyzer/compiler; only the connector and transaction probe are mocked.
    mock_server_connection._conn.database = "DB"
    mock_server_connection._conn.schema = "SCHEMA"
    mock_server_connection._thread_safe_session_enabled = getattr(
        request, "param", False
    )
    session = Session(mock_server_connection)
    session._query_compilation_stage_enabled = True
    session._cte_optimization_enabled = False
    session._large_query_breakdown_enabled = True
    session._large_query_breakdown_complexity_bounds = (30, 80)
    configure_development_features(enable_trace_sql_errors_to_dataframe=True)
    try:
        with mock.patch(
            "snowflake.snowpark._internal.compiler.large_query_breakdown.is_active_transaction",
            return_value=False,
        ):
            yield session
    finally:
        session._enable_multiline_queries()
        session.close()


@pytest.mark.parametrize(
    "build_multiline, compile_multiline",
    [(False, True), (True, False), (True, True), (False, False)],
)
@pytest.mark.parametrize("toggle_before_parent", [False, True])
@pytest.mark.parametrize("literal_newline", [False, True])
def test_lqb_cached_layout_mapping(
    offline_compiler_session,
    build_multiline,
    compile_multiline,
    literal_newline,
    toggle_before_parent,
):
    session = offline_compiler_session
    (
        session._enable_multiline_queries
        if build_multiline
        else session._disable_multiline_queries
    )()

    def tag(df, line):
        df._plan.df_trace_nodes = [_trace_node(line)]
        df._select_statement.df_trace_nodes = df._plan.df_trace_nodes
        return df

    sql = "select 1 as A, 'first\nlast' as S" if literal_newline else "select 1 as A"
    df = tag(session.sql(sql).filter(col("bad") > 0), 10)
    if toggle_before_parent:
        (
            session._enable_multiline_queries
            if compile_multiline
            else session._disable_multiline_queries
        )()
    for index in range(7):
        df = tag(df.union_all(df.filter(col("A") > index)).sort("A"), 100 + index)
    (
        session._enable_multiline_queries
        if compile_multiline
        else session._disable_multiline_queries
    )()
    queries = df._plan.execution_queries[PlanQueryType.QUERIES]
    # Actual LQB, not compiler fallback or synthetic partitions.
    assert len(queries) == 6
    query = queries[0]
    assert query.sql.lstrip().startswith("CREATE")
    sql = query.sql.strip()
    offset = sql.index("BAD")
    line = sql.count("\n", 0, offset) + 1
    position = offset - sql.rfind("\n", 0, offset) - 1
    message = get_python_source_from_sql_error(
        df._plan,
        f"SQL compilation error: error line {line} at position {position}\ninvalid identifier 'BAD'",
        query.sql,
    )
    assert query.cte_segments is not None
    if build_multiline and compile_multiline:
        assert re.findall(r'File "f\.py", line (\d+)', message) == ["10"]
    else:
        # Single-line SQL of the filter is cached in the union/sort SQL with other
        # line breaks than its intervals. Never blame the union/sort for it.
        assert message == ""


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("late_error", [False, True])
@pytest.mark.parametrize(
    "build_multiline, compile_multiline",
    [(False, True), (True, False), (True, True), (False, False)],
)
def test_lqb_real_compiler_cached_only_diagnostics(
    offline_compiler_session, simplifier, late_error, build_multiline, compile_multiline
):
    from contextlib import ExitStack
    from snowflake.snowpark._internal.analyzer.select_statement import (
        Selectable,
        SelectStatement,
        SetStatement,
    )

    session = offline_compiler_session
    session.sql_simplifier_enabled = simplifier
    (
        session._enable_multiline_queries
        if build_multiline
        else session._disable_multiline_queries
    )()

    def tag(df, line):
        df._plan.df_trace_nodes = [_trace_node(line)]
        if df._select_statement is not None:
            df._select_statement.df_trace_nodes = df._plan.df_trace_nodes
        return df

    df = tag(session.sql("SELECT 1 AS A"), 1)
    if not late_error:
        df = tag(df.filter(col("BAD") > 0), 10)
    for index in range(7):
        if late_error and index == 6:
            df = tag(df.filter(col("BAD") > 0), 10)
        df = tag(df.union_all(df.filter(col("A") > index)).sort("A"), 100 + index)
    (
        session._enable_multiline_queries
        if compile_multiline
        else session._disable_multiline_queries
    )()
    queries = df._plan.execution_queries[PlanQueryType.QUERIES]
    assert len(queries) > 1
    bad_index, query = next(
        (index, query) for index, query in enumerate(queries) if '"BAD"' in query.sql
    )
    if simplifier and late_error:
        assert len(queries) == 5 and bad_index == 4
        assert all('"BAD"' not in query.sql for query in queries[:4])
    elif not late_error:
        assert bad_index == 0
    sql = query.sql.strip()
    offset = sql.index('"BAD"')
    error = f"SQL compilation error: error line {sql.count(chr(10), 0, offset) + 1} at position {offset - sql.rfind(chr(10), 0, offset) - 1}"
    with ExitStack() as stack:
        for cls, name in (
            (Selectable, "get_snowflake_plan"),
            (SelectStatement, "_generate_sql"),
            (SetStatement, "_generate_sql"),
            (QueryGenerator, "resolve"),
        ):
            stack.enter_context(
                mock.patch.object(
                    cls,
                    name,
                    side_effect=AssertionError("diagnostics must not regenerate"),
                )
            )
        for cls, name in (
            (SelectStatement, "schema_query"),
            (SetStatement, "schema_query"),
            (SelectStatement, "sql_query"),
            (SetStatement, "sql_query"),
            (SnowflakePlan, "attributes"),
        ):
            stack.enter_context(
                mock.patch.object(
                    cls,
                    name,
                    new_callable=mock.PropertyMock,
                    side_effect=AssertionError("diagnostics must use cached state"),
                )
            )
        message = get_python_source_from_sql_error(df._plan, error, query.sql)
    if simplifier and compile_multiline and (build_multiline or late_error):
        # A late filter is compiled into the last query in multiline mode.
        assert re.findall(r'File "f\.py", line (\d+)', message) == ["10"]
    else:
        # Non-simplifier set operations have no child UUID intervals, even in
        # multiline mode, and single-line SQL of a child is not at the lines of
        # its interval. Never blame the union/sort for an operand's error.
        assert message == ""


@pytest.mark.parametrize("offline_compiler_session", [True], indirect=True)
@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("replacement", ["empty", "different_sql", "same_sql"])
def test_cached_only_routing_survives_execution_cache_replacement(
    offline_compiler_session, simplifier, replacement, monkeypatch, request
):
    session = offline_compiler_session
    assert session._conn._thread_safe_session_enabled is True
    session.sql_simplifier_enabled = simplifier
    session._enable_multiline_queries()

    def tag(df, line):
        df._plan.df_trace_nodes = [_trace_node(line)]
        if df._select_statement is not None:
            df._select_statement.df_trace_nodes = df._plan.df_trace_nodes
        return df

    df = tag(session.sql("SELECT 1 AS A").filter(col("BAD") > 0), 10)
    for index in range(7):
        df = tag(df.union_all(df.filter(col("A") > index)).sort("A"), 100 + index)
    top = df._plan
    compiled = top.execution_queries
    queries = compiled[PlanQueryType.QUERIES]
    assert len(queries) > 1
    query = queries[0]
    assert query.cte_segments and query.cte_segments[0].cached_only
    sql = query.sql.strip()
    offset = sql.index('"BAD"')
    error = f"SQL compilation error: error line {sql.count(chr(10), 0, offset) + 1} at position {offset - sql.rfind(chr(10), 0, offset) - 1}"

    other_sql = query.sql if replacement == "same_sql" else "SELECT unrelated"
    other = SnowflakePlan([Query(other_sql)], None, session=session)
    other.df_trace_nodes = [_trace_node(999)]
    replacement_queries = {
        PlanQueryType.QUERIES: []
        if replacement == "empty"
        else [
            Query(
                other_sql,
                cte_segments=[CteSegment(0, len(other_sql), other, cached_only=False)],
            )
        ]
    }
    # Guard actual traversal, not just its result: diagnostics must never lazily
    # resolve compiler nodes, even when precise attribution is unavailable.
    request.getfixturevalue("cached_plan_no_resolution")
    legacy = mock.Mock(side_effect=AssertionError("must keep cached-only routing"))
    monkeypatch.setattr(
        "snowflake.snowpark._internal.utils._get_plan_from_sql_coordinates", legacy
    )
    cached = mock.Mock(wraps=_get_cached_plan_from_line_number)
    monkeypatch.setattr(
        "snowflake.snowpark._internal.debug_utils._get_cached_plan_from_line_number",
        cached,
    )
    barrier = Barrier(2, timeout=10)
    snapshots = []

    def resolve_then_pause(*args):
        resolved = _resolve_error_line(*args)
        snapshots.append(resolved)
        barrier.wait()
        barrier.wait()
        return resolved

    monkeypatch.setattr(
        "snowflake.snowpark._internal.debug_utils._resolve_error_line",
        resolve_then_pause,
    )

    def replace_execution_cache():
        barrier.wait()
        top._remember_execution_queries(replacement_queries)
        barrier.wait()

    with ThreadPoolExecutor(max_workers=2) as executor:
        diagnostic = executor.submit(get_python_source_from_sql_error, top, error, sql)
        writer = executor.submit(replace_execution_cache)
        writer.result(timeout=15)
        message = diagnostic.result(timeout=15)

    assert top._last_execution_queries is replacement_queries
    assert snapshots[0] is not None
    plan_root, _, _, schema_error, trace_nodes, cached_only = snapshots[0]
    assert cached_only is True
    assert schema_error is False
    assert plan_root is query.cte_segments[0].plan
    assert trace_nodes is plan_root.df_trace_nodes
    cached.assert_called_once()
    assert cached.call_args.args[0] is plan_root
    legacy.assert_not_called()
    if simplifier:
        assert re.findall(r'File "f\.py", line (\d+)', message) == ["10"]
    else:
        # Missing child ownership on non-simplifier set operations must remain
        # unattributed, not fall back to a union/sort or the other execution.
        assert message == ""


def test_retained_diagnostics_are_invalidated_on_update(offline_compiler_session):
    from snowflake.snowpark._internal.compiler.utils import update_resolvable_node

    session = offline_compiler_session
    original = session.sql("SELECT 1 AS A").filter(col("A") > 0)._select_statement
    copied = copy.deepcopy(original)
    assert copied._sql_error_plan is original._snowflake_plan
    update_resolvable_node(copied, QueryGenerator(session))
    assert copied._sql_error_plan is None


@pytest.mark.parametrize("missing_cache", [False, True])
def test_uncached_set_diagnostics_abstain_on_unproven_layout(
    offline_compiler_session, missing_cache
):
    from snowflake.snowpark._internal.analyzer.select_statement import (
        SetOperand,
        SetStatement,
    )
    from snowflake.snowpark._internal.debug_utils import (
        _get_cached_plan_from_line_number,
    )

    session = offline_compiler_session
    session._enable_multiline_queries()
    left = session.sql("SELECT 1 AS A").filter(col("BAD") > 0)._select_statement
    right = session.sql("SELECT 2 AS A")._select_statement
    node = SetStatement(
        SetOperand(left), SetOperand(right, " UNION ALL "), analyzer=session._analyzer
    )
    sql = node.sql_query
    assert node._snowflake_plan is None
    line = sql.count("\n", 0, sql.index('"BAD"'))
    assert _get_cached_plan_from_line_number(node, line) is not None
    if missing_cache:
        left._snowflake_plan = None
        left._sql_query = None
    else:
        node._sql_query = "unexpected prefix" + sql
    with mock.patch.object(
        SetStatement, "_generate_sql", side_effect=AssertionError("no regeneration")
    ):
        assert _get_cached_plan_from_line_number(node, line) is None


@pytest.fixture
def cached_plan_no_resolution(monkeypatch):
    from snowflake.snowpark._internal.analyzer.select_statement import (
        Selectable,
        SelectSQL,
        SelectStatement,
        SetStatement,
    )

    guards = []
    for cls, names in (
        (Selectable, ("snowflake_plan",)),
        (SelectSQL, ("sql_query", "schema_query")),
        (SelectStatement, ("sql_query", "schema_query")),
        (SetStatement, ("sql_query", "schema_query")),
        (SnowflakePlan, ("attributes",)),
    ):
        for name in names:
            guard = mock.Mock(
                side_effect=AssertionError("diagnostics must use cached state")
            )
            # A real property only fires on instances. Before Python 3.12,
            # Mock(spec=cls) reads class attributes, which calls a PropertyMock.
            monkeypatch.setattr(cls, name, property(lambda _, g=guard: g()))
            guards.append(guard)
    for cls, name in (
        (Selectable, "get_snowflake_plan"),
        (SelectStatement, "_generate_sql"),
        (SetStatement, "_generate_sql"),
        (QueryGenerator, "resolve"),
    ):
        guard = mock.Mock(side_effect=AssertionError("no diagnostic resolution"))
        monkeypatch.setattr(cls, name, guard)
        guards.append(guard)
    yield
    for guard in guards:
        guard.assert_not_called()


@pytest.fixture
def cached_set_statement(mock_session, cached_plan_no_resolution):
    from snowflake.snowpark._internal.analyzer.select_statement import (
        SelectSQL,
        SetOperand,
        SetStatement,
    )

    left = SelectSQL("SELECT bad\nFROM left_table", analyzer=mock_session._analyzer)
    right = SelectSQL("SELECT bad\nFROM right_table", analyzer=mock_session._analyzer)
    for child, uuid in ((left, "left"), (right, "right")):
        child._snowflake_plan = _plan_with_query(
            child._sql_query, [QueryLineInterval(0, 1, uuid)], uuid=uuid
        )
        child._sql_error_plan = None
    node = SetStatement(
        SetOperand(left),
        SetOperand(right, " UNION ALL "),
        analyzer=mock_session._analyzer,
    )
    node._sql_error_plan = None
    # Seed the actual multiline renderer layout without invoking any lazy property.
    node._sql_query = (
        "(\nSELECT bad\nFROM left_table\n) UNION ALL (\nSELECT bad\nFROM right_table\n)"
    )
    return node, left, right


@pytest.mark.parametrize("cache_attribute", ["_snowflake_plan", "_sql_error_plan"])
@pytest.mark.parametrize("line, operand_index", [(1, 1), (2, 1), (4, 2), (5, 2)])
def test_cached_set_diagnostics_select_exact_operand(
    cached_set_statement, cache_attribute, line, operand_index
):
    node, left, right = cached_set_statement
    expected = cached_set_statement[operand_index]._snowflake_plan
    for child in (left, right):
        cached = child._snowflake_plan
        child._snowflake_plan = None
        setattr(child, cache_attribute, cached)
        # A resolved/retained plan is authoritative, not the selectable's stale SQL.
        child._sql_query = "SELECT stale"
    assert _get_cached_plan_from_line_number(node, line) == (expected, None)


@pytest.mark.parametrize("child_nodes", [None, [], "own"])
@pytest.mark.parametrize("wrapper_nodes", [None, "own"])
def test_cached_set_provenance_uses_nearest_owner_without_mutation(
    cached_set_statement, child_nodes, wrapper_nodes
):
    node, left, _ = cached_set_statement
    child = left._snowflake_plan
    child.df_trace_nodes = [_trace_node(10)] if child_nodes == "own" else child_nodes
    left.df_trace_nodes = [_trace_node(20)] if wrapper_nodes else None
    original = child.df_trace_nodes
    for line in (30, 40, 30):
        node.df_trace_nodes = [_trace_node(line)]
        owner, trace_nodes = _get_cached_plan_from_line_number(node, 1)
        assert owner is child
        assert trace_nodes is (
            child.df_trace_nodes or left.df_trace_nodes or node.df_trace_nodes
        )
        assert child.df_trace_nodes is original


@pytest.mark.parametrize("line", [-1, 0, 3, 6, 7])
def test_cached_set_diagnostics_do_not_attribute_wrapper_lines(
    cached_set_statement, line
):
    node, _, _ = cached_set_statement
    assert _get_cached_plan_from_line_number(node, line) is None


@pytest.mark.parametrize("line, operand_index", [(1, 1), (4, 2)])
def test_cached_set_diagnostics_ignore_first_operand_operator(
    cached_set_statement, line, operand_index
):
    # union then except nests the union in a set whose first operand keeps
    # " UNION ", which _generate_sql does not render.
    node, left, right = cached_set_statement
    node.set_operands[0].operator = " UNION "
    assert _get_cached_plan_from_line_number(node, line) == (
        (left, right)[operand_index - 1]._snowflake_plan,
        None,
    )


@pytest.mark.parametrize(
    "invalid_cache",
    [
        "missing_set_sql",
        "missing_child_sql",
        "opening_delimiter",
        "operator",
        "child_sql",
        "closing_delimiter",
        "trailing_sql",
    ],
)
def test_cached_set_diagnostics_validate_entire_layout(
    cached_set_statement, invalid_cache
):
    node, _, right = cached_set_statement
    if invalid_cache == "missing_set_sql":
        node._sql_query = None
    elif invalid_cache == "missing_child_sql":
        right._snowflake_plan = None
        right._sql_query = None
    else:
        old, new = {
            "opening_delimiter": (" UNION ALL (\n", " UNION ALL ( "),
            "operator": (" UNION ALL ", " INTERSECT "),
            "child_sql": ("FROM right_table", "FROM stale_table"),
            "closing_delimiter": ("FROM right_table\n)", "FROM right_table)"),
            "trailing_sql": ("FROM right_table\n)", "FROM right_table\n) trailing"),
        }[invalid_cache]
        node._sql_query = node._sql_query.replace(old, new)
    # Even a valid first operand cannot be attributed if a later operand disagrees.
    assert _get_cached_plan_from_line_number(node, 1) is None


@pytest.mark.parametrize("line", [1, 4])
def test_cached_set_diagnostics_reject_uncached_nonset_operand(
    cached_set_statement, line
):
    node, _, right = cached_set_statement
    right._snowflake_plan = None
    assert _get_cached_plan_from_line_number(node, line) == (
        (cached_set_statement[1]._snowflake_plan, None) if line == 1 else None
    )


def test_cached_set_diagnostics_descend_nested_cached_sql(
    cached_set_statement, mock_session
):
    from snowflake.snowpark._internal.analyzer.select_statement import (
        SetOperand,
        SetStatement,
    )

    inner, left, right = cached_set_statement
    outer = SetStatement(
        SetOperand(inner),
        SetOperand(right, " UNION ALL "),
        analyzer=mock_session._analyzer,
    )
    outer._sql_error_plan = None
    outer._sql_query = f"(\n{inner._sql_query}\n) UNION ALL (\n{right._sql_query}\n)"
    assert _get_cached_plan_from_line_number(outer, 2) == (left._snowflake_plan, None)
    assert _get_cached_plan_from_line_number(outer, 5) == (right._snowflake_plan, None)
    assert _get_cached_plan_from_line_number(outer, 9) == (right._snowflake_plan, None)


@pytest.mark.parametrize("cache_attribute", ["_snowflake_plan", "_sql_error_plan"])
def test_cached_set_diagnostics_prefer_cached_plan(
    cached_set_statement, cache_attribute
):
    node, left, _ = cached_set_statement
    expected = left._snowflake_plan
    setattr(node, cache_attribute, expected)
    node._sql_query = None
    if cache_attribute == "_snowflake_plan":
        node._sql_error_plan = _plan_with_query("SELECT stale", [], uuid="stale")
    assert _get_cached_plan_from_line_number(node, 0) == (expected, None)


@pytest.mark.parametrize(
    "metadata",
    [
        "no_intervals",
        "outside_interval",
        "unknown_uuid",
        "source_uuid",
        "child_uuid",
        "child_sql_differs",
        "child_sql_shifted",
        "uncached_child",
        "set_operation",
    ],
)
def test_cached_plan_diagnostics_require_known_interval_owner(
    cached_set_statement, metadata
):
    from snowflake.snowpark._internal.analyzer.binary_plan_node import Union

    _, left, right = cached_set_statement
    child = left._snowflake_plan
    plan = _plan_with_query(
        "SELECT parent\nSELECT bad\nFROM left_table",
        [QueryLineInterval(1, 2, child.uuid)],
    )
    plan.children_plan_nodes = [right._snowflake_plan, left]
    left._uuid = child.uuid
    expected = None
    line_number = 2
    if metadata == "no_intervals":
        plan.queries[-1].query_line_intervals = []
    elif metadata == "outside_interval":
        plan.queries[-1].query_line_intervals = [QueryLineInterval(0, 0, plan.uuid)]
    elif metadata == "unknown_uuid":
        plan.queries[-1].query_line_intervals = [QueryLineInterval(1, 2, "missing")]
    elif metadata == "source_uuid":
        plan.source_plan = left
        expected = plan
    elif metadata == "child_uuid":
        # The parent's line 2 must become the child's line 1, not line 2.
        expected = child
    elif metadata == "child_sql_differs":
        # The line is in the child's interval, but the parent's lines 1-2 are
        # not the cached SQL of the child: no attribution.
        plan.queries[-1].sql = "SELECT parent\nSELECT bad\nFROM other_table"
    elif metadata == "child_sql_shifted":
        # The child SQL is verbatim at lines 1-2, but its interval says 0-1.
        plan.queries[-1].query_line_intervals = [QueryLineInterval(0, 1, child.uuid)]
        line_number = 1
    elif metadata == "uncached_child":
        # Descending into a child without cached SQL would need SQL generation:
        # no attribution.
        left._snowflake_plan = None
        left._sql_query = None
    else:
        plan.source_plan = Union(child, right._snowflake_plan, is_all=True)
        plan.queries[-1].query_line_intervals = [QueryLineInterval(1, 2, plan.uuid)]
    assert _get_cached_plan_from_line_number(plan, line_number) == (
        (expected, None) if expected is not None else None
    )


@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("clone", [None, copy.copy, copy.deepcopy])
@pytest.mark.parametrize("late_error", [False, True])
def test_lqb_limit_over_sort_preserves_filter_owner(
    offline_compiler_session, cte, clone, late_error, request
):
    session = offline_compiler_session
    session.sql_simplifier_enabled = False
    session._cte_optimization_enabled = cte
    session._enable_multiline_queries()
    df = session.sql("SELECT 1 AS A")
    if not late_error:
        df = df.filter(col("LIMIT_CHILD_BAD") > 0)
        df._plan.df_trace_nodes = [_trace_node(10)]
    for index in range(14):
        if late_error and index == 12:
            df = df.filter(col("LIMIT_CHILD_BAD") > 0)
            df._plan.df_trace_nodes = [_trace_node(10)]
        df = df.filter(col("A") > index).sort("A").limit(100 - index)
        df._plan.df_trace_nodes = [_trace_node(100 + index)]
    plan = clone(df._plan) if clone else df._plan
    queries = plan.execution_queries[PlanQueryType.QUERIES]
    assert len(queries) == 3
    request.getfixturevalue("cached_plan_no_resolution")
    hits = 0
    for query in queries:
        sql = query.sql.strip()
        for match in re.finditer('"LIMIT_CHILD_BAD"', sql):
            offset = match.start()
            line = sql.count("\n", 0, offset) + 1
            position = offset - sql.rfind("\n", 0, offset) - 1
            message = get_python_source_from_sql_error(
                plan,
                f"SQL compilation error: error line {line} at position {position}",
                sql,
            )
            assert re.findall(r'File "f\.py", line (\d+)', message) == ["10"]
            hits += 1
    assert hits


@pytest.mark.parametrize(
    "operation", ["limit_sort", "limit_append", "sort_append", "limit"]
)
@pytest.mark.parametrize("cache", ["valid", "different", "missing"])
@pytest.mark.parametrize("child_layout", ["last_line", "earlier_line"])
def test_cached_appended_unary_ownership(
    offline_compiler_session, operation, cache, child_layout, request
):
    from snowflake.snowpark._internal.analyzer.expression import Literal
    from snowflake.snowpark._internal.analyzer.snowflake_plan_node import Limit
    from snowflake.snowpark._internal.analyzer.sort_expression import (
        SortOrder,
        Ascending,
    )
    from snowflake.snowpark._internal.analyzer.unary_plan_node import Sort

    session = offline_compiler_session
    session.sql_simplifier_enabled = False
    session._enable_multiline_queries()
    child = session.sql(
        "SELECT\n 1 AS CHILD_BAD"
        + ("\nFROM source_table" if child_layout == "earlier_line" else "")
    )._plan
    child.df_trace_nodes = [_trace_node(10)]
    if operation == "limit_sort":
        child = session._analyzer.resolve(
            Sort([SortOrder(col("CHILD_BAD")._expression, Ascending())], child)
        )
        child.df_trace_nodes = [_trace_node(20)]
    source = (
        Sort([SortOrder(col("SORT_BAD")._expression, Ascending())], child, True)
        if operation == "sort_append"
        else Limit(Literal(5), Literal(0), child, operation == "limit_append")
    )
    plan = session._analyzer.resolve(source)
    plan.df_trace_nodes = [_trace_node(30)]
    sql = plan.queries[-1].sql
    child_sql = child.queries[-1].sql
    if cache == "different":
        child.queries[-1].sql = child_sql.replace("CHILD_BAD", "STALE_BAD")
    elif cache == "missing":
        child.queries[-1].query_line_intervals = []
    before = [
        (
            node.df_trace_nodes,
            node.queries[-1].sql,
            list(node.queries[-1].query_line_intervals),
        )
        for node in (plan, child)
    ]
    request.getfixturevalue("cached_plan_no_resolution")
    child_line = sql.count("\n", 0, sql.index("CHILD_BAD"))
    result = _get_cached_plan_from_line_number(plan, child_line)
    if cache != "valid" or (
        operation == "limit_append" and child_layout == "last_line"
    ):
        # LIMIT shares the child's last line; line-only metadata cannot choose
        # between the child's expression and the appended LIMIT/OFFSET.
        assert result is None
    else:
        assert result is not None
        assert result[1][0].src.start_line == 10
    own_line = sql.count(
        "\n", 0, sql.index("SORT_BAD" if operation == "sort_append" else "LIMIT")
    )
    own = _get_cached_plan_from_line_number(plan, own_line)
    if operation in ("limit_sort", "limit_append") or (
        operation == "sort_append" and cache == "different"
    ):
        assert own is None
    else:
        assert own == (plan, plan.df_trace_nodes)
    assert before == [
        (
            node.df_trace_nodes,
            node.queries[-1].sql,
            list(node.queries[-1].query_line_intervals),
        )
        for node in (plan, child)
    ]


@pytest.mark.parametrize("clone", [None, copy.copy, copy.deepcopy])
def test_cached_limit_ownership_keeps_join_siblings_separate(
    offline_compiler_session, clone, request
):
    session = offline_compiler_session
    session.sql_simplifier_enabled = False
    session._enable_multiline_queries()
    left = session.sql("SELECT 1 AS A").filter(col("LEFT_BAD") > 0)
    left._plan.df_trace_nodes = [_trace_node(10)]
    right = session.sql("SELECT 1 AS B").filter(col("RIGHT_BAD") > 0)
    right._plan.df_trace_nodes = [_trace_node(20)]
    left = left.sort("A").limit(5)
    right = right.sort("B").limit(6)
    df = left.cross_join(right).filter(col("ROOT_BAD") > 0)
    df._plan.df_trace_nodes = [_trace_node(30)]
    plan = clone(df._plan) if clone else df._plan
    sql = plan.queries[-1].sql
    request.getfixturevalue("cached_plan_no_resolution")
    for token, expected in (("LEFT_BAD", 10), ("RIGHT_BAD", 20), ("ROOT_BAD", 30)):
        line = sql.count("\n", 0, sql.index(token))
        result = _get_cached_plan_from_line_number(plan, line)
        assert result is not None
        assert result[1][0].src.start_line == expected


def test_lqb_nonsimplifier_unary_partition_is_precise(offline_compiler_session):
    session = offline_compiler_session
    session.sql_simplifier_enabled = False
    session._enable_multiline_queries()
    df = session.sql("SELECT 1 AS A").filter(col("BAD") > 0)
    df._plan.df_trace_nodes = [_trace_node(10)]
    for index in range(12):
        df = df.filter(col("A") > index).sort("A")
        df._plan.df_trace_nodes = [_trace_node(100 + index)]
    queries = df._plan.execution_queries[PlanQueryType.QUERIES]
    assert len(queries) == 2
    sql = queries[0].sql.strip()
    offset = sql.index('"BAD"')
    line = sql.count("\n", 0, offset) + 1
    position = offset - sql.rfind("\n", 0, offset) - 1
    message = get_python_source_from_sql_error(
        df._plan,
        f"SQL compilation error: error line {line} at position {position}",
        queries[0].sql,
    )
    assert re.findall(r'File "f\.py", line (\d+)', message) == ["10"]


@pytest.mark.parametrize("clone", [copy.copy, copy.deepcopy])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("simplifier", [False, True])
def test_cached_plan_copy_preserves_child_intervals(
    offline_compiler_session, clone, cte, simplifier
):
    from snowflake.snowpark._internal.debug_utils import (
        _get_cached_plan_from_line_number,
    )

    session = offline_compiler_session
    session.sql_simplifier_enabled = simplifier
    session._enable_multiline_queries()
    child = session.sql("SELECT 1 AS A").filter(col("BAD") > 0)
    child._plan.df_trace_nodes = [_trace_node(10)]
    if child._select_statement is not None:
        child._select_statement.df_trace_nodes = child._plan.df_trace_nodes
    original = child.sort("A")._plan
    session._cte_optimization_enabled = cte
    intervals = list(original.queries[-1].query_line_intervals)
    copied = clone(original)
    assert original.queries[-1].query_line_intervals == intervals
    assert copied.queries[-1] is not original.queries[-1]
    assert copied.queries[-1].sql == original.queries[-1].sql
    assert copied.queries[-1].params == original.queries[-1].params
    assert len(copied.queries[-1].query_line_intervals) == len(intervals)
    sql = copied.queries[-1].sql
    line = sql.count("\n", 0, sql.index('"BAD"'))
    result = _get_cached_plan_from_line_number(copied, line)
    assert result is not None
    owner, trace_nodes = result
    assert trace_nodes[0].src.start_line == 10
    assert any(
        interval.uuid == copied.uuid
        for interval in copied.queries[-1].query_line_intervals
    )


@pytest.mark.parametrize("clone", [copy.copy, copy.deepcopy])
def test_interval_rebinding_preserves_additional_metadata(line_less_session, clone):
    from dataclasses import dataclass
    from snowflake.snowpark._internal.compiler.utils import (
        resolve_and_update_snowflake_plan,
    )

    @dataclass
    class ExtendedInterval(QueryLineInterval):
        start_offset: int = 3
        end_offset: int = 9
        child_offset: int = 2

    plan = SnowflakePlan(
        [Query("SELECT 1")], "SELECT schema", session=line_less_session
    )
    interval = ExtendedInterval(0, 0, plan.uuid)
    plan.queries[-1].query_line_intervals = [interval]
    plan._schema_query_line_intervals = [interval]
    copied = clone(plan)
    for result in (
        copied.queries[-1].query_line_intervals[0],
        copied._schema_query_line_intervals[0],
    ):
        assert vars(result) == {**vars(interval), "uuid": copied.uuid}
        assert result is not interval
    regenerated = SnowflakePlan([Query("SELECT 2")], None, session=line_less_session)
    regenerated.queries[-1].query_line_intervals = [
        ExtendedInterval(0, 0, regenerated.uuid)
    ]
    plan.source_plan = mock.Mock()
    generator = mock.Mock()
    generator.resolve.return_value = regenerated
    resolve_and_update_snowflake_plan(plan, generator)
    assert vars(plan.queries[-1].query_line_intervals[0]) == vars(interval)
    assert regenerated.queries[-1].query_line_intervals[0].uuid == regenerated.uuid


@pytest.mark.parametrize("clone", [copy.copy, copy.deepcopy])
def test_query_copy_preserves_line_intervals(clone):
    from snowflake.snowpark._internal.analyzer.snowflake_plan import BatchInsertQuery

    intervals = [QueryLineInterval(0, 0, "owner")]
    queries = [
        Query("SELECT 1", query_line_intervals=intervals),
        BatchInsertQuery("INSERT INTO T VALUES (?)"),
    ]
    queries[1].query_line_intervals = intervals
    for query in queries:
        copied = clone(query)
        assert type(copied) is type(query)
        assert copied.sql == query.sql
        assert copied.query_line_intervals == intervals


def test_lqb_retained_projection_layout_maps_to_its_owner(offline_compiler_session):
    from snowflake.snowpark._internal.analyzer.select_statement import SelectStatement

    session = offline_compiler_session
    session._enable_multiline_queries()
    child = session.sql("SELECT 1 AS A")._select_statement
    selectable = SelectStatement(
        projection=[col("A")._expression, col("A").alias("B")._expression],
        from_=child,
        analyzer=session._analyzer,
    )
    # Expressions are cached in single-line mode, but both SQL strings and
    # the SnowflakePlan are first generated after switching back to multiline.
    session._disable_multiline_queries()
    assert "\n" not in selectable.projection_in_str
    session._enable_multiline_queries()
    for copied in (selectable, copy.copy(selectable), copy.deepcopy(selectable)):
        plan = copied.get_snowflake_plan(skip_schema_query=True)
        lines = plan.queries[-1].sql.split("\n")
        # The intervals of the select are counted on its own SQL, so the lines
        # of the retained projection belong to the select.
        projection_line = next(i for i, line in enumerate(lines) if '"B"' in line)
        assert _get_cached_plan_from_line_number(plan, projection_line) == (
            plan,
            plan.df_trace_nodes,
        )
        # The child is rendered verbatim, but has no cached plan to descend into.
        child_line = lines.index("SELECT 1 AS A")
        assert _get_cached_plan_from_line_number(plan, child_line) is None


@pytest.mark.parametrize("build_multiline", [False, True])
@pytest.mark.parametrize("multiline", [False, True])
@pytest.mark.parametrize("scoped", [False, True])
def test_lqb_ctas_tracing_preserves_sql_bytes(
    offline_compiler_session, build_multiline, multiline, scoped
):
    session = offline_compiler_session
    session._use_scoped_temp_objects = scoped
    queries = []
    for trace in (False, True):
        configure_development_features(enable_trace_sql_errors_to_dataframe=trace)
        (
            session._enable_multiline_queries
            if build_multiline
            else session._disable_multiline_queries
        )()
        child = session.sql("SELECT ? AS A", params=[9])._plan
        (
            session._enable_multiline_queries
            if multiline
            else session._disable_multiline_queries
        )()
        plan = SnowflakeCreateTable(
            ["T"],
            None,
            SaveMode.ERROR_IF_EXISTS,
            child,
            table_type="temp",
            creation_source=TableCreationSource.LARGE_QUERY_BREAKDOWN,
        )
        generated = QueryGenerator(session).generate_queries([plan])
        assert len(generated[PlanQueryType.QUERIES]) == 1
        queries.append(generated[PlanQueryType.QUERIES][0])
    assert queries[0].sql.encode() == queries[1].sql.encode()
    assert queries[0].params == queries[1].params == [9]
    assert queries[0].is_ddl_on_temp_object is queries[1].is_ddl_on_temp_object is True
    assert ("SCOPED" in queries[0].sql) == scoped


@pytest.mark.parametrize("multiline", [False, True])
@pytest.mark.parametrize("trace_enabled", [False, True])
@pytest.mark.parametrize("plan_count", [1, 2])
@pytest.mark.parametrize("lineage_enabled", [False, True])
def test_generate_queries_does_not_annotate_input_plans(
    mock_session, monkeypatch, trace_enabled, plan_count, multiline, lineage_enabled
):
    mock_session._generate_multiline_queries = multiline
    monkeypatch.setattr(context, "_enable_dataframe_trace_on_error", lineage_enabled)
    monkeypatch.setattr(
        "snowflake.snowpark.context._enable_trace_sql_errors_to_dataframe",
        trace_enabled,
    )
    plans = [
        SnowflakePlan(
            [Query(f"SELECT {index}")],
            None,
            session=mock_session,
        )
        for index in range(plan_count)
    ]
    generator = QueryGenerator(mock_session)
    monkeypatch.setattr(generator, "resolve", lambda plan: plan)
    original_queries = [plan.queries for plan in plans]
    original_last_queries = [plan.queries[-1] for plan in plans]
    for _ in range(2):
        queries = generator.generate_queries(plans)[PlanQueryType.QUERIES]
        for plan, query, original_list, original in zip(
            plans, queries, original_queries, original_last_queries
        ):
            assert plan.queries is original_list
            assert plan.queries[-1] is original
            assert original.cte_segments is None
            assert query == original
            if trace_enabled and plan_count > 1:
                assert query is not original
                assert query.cte_segments == [
                    CteSegment(0, len(query.sql), plan, cached_only=True)
                ]
                assert query.query_line_intervals == original.query_line_intervals
            else:
                assert query.cte_segments is None


@pytest.mark.parametrize("multiline", [False, True])
def test_generate_queries_keeps_existing_segment_owners(
    mock_session, monkeypatch, multiline
):
    mock_session._generate_multiline_queries = multiline
    monkeypatch.setattr(
        "snowflake.snowpark.context._enable_trace_sql_errors_to_dataframe", True
    )
    child = SnowflakePlan([Query("SELECT 1")], None, session=mock_session)
    segments = [CteSegment(0, len(child.queries[-1].sql), child)]
    plan = SnowflakePlan(
        [Query("SELECT 1", cte_segments=segments)], None, session=mock_session
    )
    other = SnowflakePlan([Query("SELECT 2")], None, session=mock_session)
    generator = QueryGenerator(mock_session)
    monkeypatch.setattr(generator, "resolve", lambda plan: plan)
    query = generator.generate_queries([plan, other])[PlanQueryType.QUERIES][0]
    # The owners and ranges are kept; the segments of the split plan are only read
    # from cached SQL. The plan-owned query and segments are not changed.
    assert query is not plan.queries[-1]
    assert [(s.start, s.end, s.plan, s.cached_only) for s in query.cte_segments] == [
        (0, len(child.queries[-1].sql), child, True)
    ]
    assert plan.queries[-1].cte_segments is segments
    assert not segments[0].cached_only


@pytest.mark.parametrize("new_line", [" ", "\n"])
@pytest.mark.parametrize("clone", [copy.copy, copy.deepcopy])
def test_generated_segments_belong_to_cloned_plan(
    mock_session, monkeypatch, clone, new_line
):
    mock_session._generate_multiline_queries = True
    monkeypatch.setattr(
        "snowflake.snowpark._internal.analyzer.analyzer_utils.NEW_LINE", new_line
    )
    monkeypatch.setattr(
        "snowflake.snowpark.context._enable_trace_sql_errors_to_dataframe", True
    )
    # Segments are attached regardless of the global formatter state: the
    # diagnosis checks the layout of the cached SQL.
    plan = SnowflakePlan([Query("SELECT 1")], None, session=mock_session)
    other = SnowflakePlan([Query("SELECT 2")], None, session=mock_session)
    generator = QueryGenerator(mock_session)
    monkeypatch.setattr(generator, "resolve", lambda plan: plan)
    original = generator.generate_queries([plan, other])[PlanQueryType.QUERIES][0]
    copied_plan = clone(plan)
    copied = generator.generate_queries([copied_plan, other])[PlanQueryType.QUERIES][0]
    assert original.cte_segments[0].plan is plan
    assert copied.cte_segments[0].plan is copied_plan
    assert copied_plan.queries[-1].cte_segments is None
    assert plan.queries[-1].query_line_intervals == [QueryLineInterval(0, 0, plan.uuid)]
    assert copied_plan.queries[-1].query_line_intervals == [
        QueryLineInterval(0, 0, copied_plan.uuid)
    ]


@pytest.mark.parametrize("trace_enabled", [False, True])
@pytest.mark.parametrize("clone", [copy.copy, copy.deepcopy])
def test_cte_generation_does_not_mutate_input_plan(
    mock_session, monkeypatch, trace_enabled, clone
):
    monkeypatch.setattr(
        "snowflake.snowpark.context._enable_trace_sql_errors_to_dataframe",
        trace_enabled,
    )
    definition = SnowflakePlan(
        [Query("SELECT ? AS A", params=[1])], None, session=mock_session
    )
    block = WithQueryBlock("CTE", definition)
    pre_query = Query("SELECT 0")
    body = Query("SELECT * FROM CTE WHERE A > ?", params=[0])
    plan = SnowflakePlan(
        [pre_query, body], None, session=mock_session, referenced_ctes={block: 1}
    )
    original_queries = plan.queries
    original_intervals = body.query_line_intervals
    prefix = cte_statement([definition.queries[-1].sql], ["CTE"])
    for iteration in range(3):
        current_plan = plan if iteration < 2 else clone(plan)
        queries = get_snowflake_plan_queries(
            current_plan, {"CTE": definition.queries[-1]}, {"CTE": definition}
        )[PlanQueryType.QUERIES]
        assert queries is not current_plan.queries
        assert queries[0] is current_plan.queries[0]
        compiled = queries[-1]
        assert compiled is not current_plan.queries[-1]
        assert compiled.sql == prefix + "SELECT * FROM CTE WHERE A > ?"
        assert compiled.params == [1, 0]
        assert current_plan.queries[-1].sql == "SELECT * FROM CTE WHERE A > ?"
        assert current_plan.queries[-1].params == [0]
        assert current_plan.queries[-1].cte_segments is None
        if trace_enabled:
            assert compiled.cte_segments[0].plan is definition
            assert compiled.cte_segments[-1].plan is current_plan
            assert compiled.cte_segments[-1].start == len(prefix)
            assert compiled.cte_segments[-1].end == len(compiled.sql)
        else:
            assert compiled.cte_segments is None
    assert plan.queries is original_queries
    assert body.query_line_intervals is original_intervals
    assert definition.queries[-1].sql == "SELECT ? AS A"
    assert definition.queries[-1].params == [1]


def test_resolve_error_line_maps_through_cte_segments():
    definition = "SELECT 1 AS A\nFROM t"
    body = "(\nSELECT A\nFROM CTE\nWHERE B > 0\n)"
    definition_plan = _plan_with_query(definition, [], uuid="definition")
    body_plan = _plan_with_query(body, [], uuid="body")
    definition_plan.df_trace_nodes = [_trace_node(11)]
    body_plan.df_trace_nodes = [_trace_node(22)]
    prefix = cte_statement([definition], ["CTE"])
    compiled_sql = prefix + body
    start = len("WITH CTE AS (")
    compiled = Query(
        compiled_sql,
        cte_segments=[
            CteSegment(start, start + len(definition), definition_plan),
            CteSegment(len(prefix), len(compiled_sql), body_plan),
        ],
    )
    top = _plan_with_query(
        "(\nSELECT A\nFROM (SELECT 1 AS A\nFROM t)\nWHERE B > 0\n)", []
    )
    top._last_execution_queries = {PlanQueryType.QUERIES: [compiled]}
    lines = compiled_sql.split("\n")

    # "FROM t" is the second line of the definition
    line = next(i for i, text in enumerate(lines) if text.startswith("FROM t"))
    assert _resolve_error_line(top, line, 0, compiled_sql) == (
        definition_plan,
        1,
        0,
        False,
        definition_plan.df_trace_nodes,
        False,
    )
    # "WHERE B > 0" is the fourth line of the body
    line = next(i for i, text in enumerate(lines) if text.startswith("WHERE"))
    assert _resolve_error_line(top, line, 6, compiled_sql) == (
        body_plan,
        3,
        6,
        False,
        body_plan.df_trace_nodes,
        False,
    )
    # a line with the end of the definition and the start of the body: the position decides
    line = next(i for i, text in enumerate(lines) if text.startswith("FROM t"))
    assert _resolve_error_line(top, line, 0, compiled_sql) == (
        definition_plan,
        1,
        0,
        False,
        definition_plan.df_trace_nodes,
        False,
    )
    assert _resolve_error_line(top, line, len(lines[line]) - 1, compiled_sql) == (
        body_plan,
        0,
        0,
        False,
        body_plan.df_trace_nodes,
        False,
    )
    assert _resolve_error_line(top, 0, start, compiled_sql) == (
        definition_plan,
        0,
        0,
        False,
        definition_plan.df_trace_nodes,
        False,
    )
    # a line past the end is not mapped
    # The WITH wrapper before either segment and a line past the end are not mapped.
    assert _resolve_error_line(top, 0, 0, compiled_sql) is None
    assert _resolve_error_line(top, len(lines) + 3, 0, compiled_sql) is None


def test_resolve_error_line_single_line_query():
    definition = "SELECT 1 AS A FROM t"
    body = "SELECT A FROM CTE WHERE B > 0"
    definition_plan = _plan_with_query(definition, [], uuid="definition")
    body_plan = _plan_with_query(body, [], uuid="body")
    definition_plan.df_trace_nodes = [_trace_node(11)]
    body_plan.df_trace_nodes = [_trace_node(22)]
    prefix = cte_statement([definition], ["CTE"])
    compiled_sql = prefix + body
    start = len("WITH CTE AS (")
    compiled = Query(
        compiled_sql,
        cte_segments=[
            CteSegment(start, start + len(definition), definition_plan),
            CteSegment(len(prefix), len(compiled_sql), body_plan),
        ],
    )
    top = _plan_with_query("SELECT A FROM (SELECT 1 AS A FROM t) WHERE B > 0", [])
    top._last_execution_queries = {PlanQueryType.QUERIES: [compiled]}
    assert _resolve_error_line(top, 0, compiled_sql.index("FROM t"), compiled_sql) == (
        definition_plan,
        0,
        definition.index("FROM t"),
        False,
        definition_plan.df_trace_nodes,
        False,
    )
    assert _resolve_error_line(top, 0, compiled_sql.index("WHERE"), compiled_sql) == (
        body_plan,
        0,
        body.index("WHERE"),
        False,
        body_plan.df_trace_nodes,
        False,
    )


def test_python_source_from_sql_error_is_absent_for_unknown_sql():
    plan = _plan_with_query("SELECT 1\nFROM t", [QueryLineInterval(0, 1, "top")])
    message = (
        "SQL compilation error: error line 2 at position 0\ninvalid identifier 'X'"
    )
    assert get_python_source_from_sql_error(plan, message, "SELECT 2\nFROM u") == ""


def _trace_node(line):
    return TraceNode(SrcPosition("f.py", line, 0, line, 0))


def _plan(trace_nodes, children=(), sql="SELECT 1", schema_query=None):
    return mock.MagicMock(
        df_trace_nodes=trace_nodes,
        children_plan_nodes=list(children),
        queries=[mock.MagicMock(sql=sql)],
        schema_query=schema_query,
        _last_execution_queries=None,
    )


@pytest.mark.parametrize(
    "error_kind",
    [
        "error",
        "syntax error",
        "parse error",
        pytest.param("xxxx error", id="synthetic-future-prefix"),
        pytest.param("new multiword diagnostic error", id="synthetic-multiword-prefix"),
    ],
)
@pytest.mark.parametrize("separator", [" ", "\n", "\r\n", "\t\r\n\t"])
@pytest.mark.parametrize("position", [0, 8, 10])
def test_sql_error_coordinates_map_source(error_kind, separator, position):
    sql = "SELECT 1 +"
    plan = _plan([_trace_node(42)], sql=sql)
    message = (
        f"001003 (42000): SQL compilation error:{separator}"
        f"{error_kind} line 1 at position {position} unexpected '<EOF>'."
    )
    with mock.patch(
        "snowflake.snowpark._internal.utils._get_plan_from_sql_coordinates",
        return_value=(plan, plan.df_trace_nodes, 0, position),
    ) as lookup:
        assert get_python_source_from_sql_error(plan, message, sql) == (
            '\nDataFrame operation that produced the failing SQL:\n  File "f.py", line 42\n'
        )
    lookup.assert_called_once_with(plan, 0, position)


@pytest.mark.parametrize("worker_thread", [False, True])
@pytest.mark.parametrize("tracing", [False, True])
@pytest.mark.parametrize(
    "sql, detail, expected_code",
    [
        ("SELECT 1 +", "error line 1 at position 0\ninvalid argument types", "1304"),
        ("SELECT 1 +", "syntax error line 1 at position 8 unexpected ')'.", "1304"),
        ("SELECT 1 +", "syntax error line 1 at position 9 unexpected '<EOF>'.", "1304"),
        ("SELECT 1 +", "syntax error line 1 at position 8 unexpected 'AS'.", "1301"),
        # These five parse diagnostics were observed on server 10.43.102.
        pytest.param(
            "SELECT 'unterminated",
            "parse error line 1 at position 20 near '<EOF>'.",
            "1304",
            id="observed-unterminated-string",
        ),
        pytest.param(
            'SELECT "unterminated',
            "parse error line 1 at position 20 near '<EOF>'.\n"
            "syntax error line 1 at position 20 unexpected '<EOF>'.",
            "1304",
            id="observed-unterminated-identifier",
        ),
        pytest.param(
            "SELECT 1 /* unterminated",
            "parse error line 1 at position 24 near '<EOF>'.",
            "1304",
            id="observed-unterminated-comment",
        ),
        pytest.param(
            "SELECT\n 'unterminated",
            "parse error line 2 at position 13 near '<EOF>'.",
            "1304",
            id="observed-multiline-string",
        ),
        pytest.param(
            "SELECT $$unterminated",
            "parse error line 1 at position 21 near '<EOF>'.",
            "1304",
            id="observed-unterminated-dollar-string",
        ),
        pytest.param(
            "SELECT 1 +",
            "xxxx error line 1 at position 9 unexpected '<EOF>'.",
            "1304",
            id="synthetic-future-prefix",
        ),
        pytest.param(
            "SELECT 1 +",
            "new multiword diagnostic error line 1 at position 9 unexpected '<EOF>'.",
            "1304",
            id="synthetic-multiword-prefix",
        ),
    ],
)
def test_sql_coordinate_dispatch_preserves_exception(
    line_less_session, tracing, sql, detail, expected_code, worker_thread
):
    from snowflake.connector.errors import ProgrammingError
    from snowflake.snowpark._internal.analyzer import snowflake_plan
    from snowflake.snowpark.exceptions import (
        SnowparkSQLException,
        SnowparkSQLUnexpectedAliasException,
    )

    session = line_less_session
    original_ast = is_ast_enabled()
    configure_development_features(enable_trace_sql_errors_to_dataframe=tracing)
    plan = SnowflakePlan([Query(sql)], sql, session=session)
    plan.df_trace_nodes = [_trace_node(42)]
    original = ProgrammingError(
        msg=f"SQL compilation error:\n{detail}",
        errno=1003,
        sqlstate="42000",
        sfqid="syntax-query-id",
    )
    original.query = sql

    @SnowflakePlan.Decorator.wrap_exception
    def fail(plan):
        raise original

    with (
        mock.patch.object(snowflake_plan, "get_line_less_error_context") as line_less,
        pytest.raises(SnowparkSQLException) as exc,
    ):
        if worker_thread:
            with ThreadPoolExecutor(max_workers=1) as executor:
                executor.submit(fail, plan).result(timeout=10)
        else:
            fail(plan)
    line_less.assert_not_called()
    assert is_ast_enabled() == original_ast
    assert plan.queries[0].sql == sql
    assert exc.value.query == sql
    assert exc.value.error_code == expected_code
    assert ('File "f.py", line 42' in (exc.value.debug_context or "")) == tracing
    if expected_code == "1301":
        assert isinstance(exc.value, SnowparkSQLUnexpectedAliasException)
        assert "You can only define aliases for the root Columns" in exc.value.message
    else:
        assert exc.value.conn_error is original
        assert exc.value.message == original.msg
        assert exc.value.raw_message == original.raw_msg
        assert exc.value.sfqid == original.sfqid
        assert exc.value.sql_error_code == original.errno
    session._conn._cursor._describe_internal.assert_not_called()


@pytest.mark.parametrize(
    "error_kind",
    [
        "error",
        "syntax error",
        "parse error",
        pytest.param("future multiword error", id="synthetic-multiword-prefix"),
    ],
)
@pytest.mark.parametrize("separator", [" ", "\n", "\r\n"])
def test_sql_error_coordinates_use_first_diagnostic(error_kind, separator):
    sql = "SELECT 1\nFROM t"
    plan = _plan([_trace_node(42)], sql=sql)
    # Synthetic conflicting coordinates distinguish the first diagnostic from
    # quoted text on its line, a second diagnostic, and SQL in later details.
    message = (
        f"001003 (42000): SQL compilation error:{separator}"
        f"{error_kind} line 2 at position 3 unexpected "
        "'error line 9 at position 99'.\n"
        "syntax error line 4 at position 40 unexpected '<EOF>'.\n"
        'SELECT "error line 5 at position 50"'
    )
    with mock.patch.object(
        debug_utils, "_resolve_error_line", wraps=debug_utils._resolve_error_line
    ) as resolve, mock.patch(
        "snowflake.snowpark._internal.utils._get_plan_from_sql_coordinates",
        return_value=(plan, plan.df_trace_nodes, 1, 3),
    ) as lookup:
        assert get_python_source_from_sql_error(plan, message, sql) == (
            '\nDataFrame operation that produced the failing SQL:\n  File "f.py", line 42\n'
        )
    resolve.assert_called_once_with(plan, 1, 3, sql)
    lookup.assert_called_once_with(plan, 1, 3)


@pytest.mark.parametrize(
    "message",
    [
        "error line 1 at position 0",
        "SQL execution error: error line 1 at position 0",
        "SQL compilation error: invalid identifier 'error line 1 at position 0'",
        'SQL compilation error: invalid identifier "error line 1 at position 0"',
        "SQL compilation error: invalid identifier\nerror line 1 at position 0",
        "SQL compilation error:\ninvalid identifier\nerror line 1 at position 0",
        "SQL compilation error:\r\ninvalid identifier\r\nerror line 1 at position 0",
        "SQL compilation error:\n\nerror line 1 at position 0",
        'SQL compilation error:\nSELECT "error line 1 at position 0"',
        "SQL compilation error:\nSELECT 'error line 1 at position 0'",
        "SQL compilation error: syntax\nerror line 1 at position 0",
        "SQL compilation error: error line -1 at position 0",
        "SQL compilation error: error line x at position 0",
        "SQL compilation error: error line 1.5 at position 0",
        "SQL compilation error: error line 1 at position -1",
        "SQL compilation error: error line 1 at position x",
        "SQL compilation error: error line 1 at position 1x",
        "SQL compilation error: error line 1 at position 1.5",
        "SQL compilation error: error line 1 at position",
        "SQL compilation error: parse error line 1 at position nope\n"
        "syntax error line 1 at position 0",
        "SQL compilation error: invalid identifier "
        "'SQL compilation error: error line 1 at position 0'",
    ],
)
def test_sql_error_coordinates_reject_non_diagnostics(line_less_session, message):
    from snowflake.connector.errors import ProgrammingError
    from snowflake.snowpark.exceptions import SnowparkSQLException

    sql = "SELECT 1"
    plan = SnowflakePlan([Query(sql)], sql, session=line_less_session)
    plan.df_trace_nodes = [_trace_node(42)]
    original = ProgrammingError(msg=message, errno=1003)
    original.query = sql

    @SnowflakePlan.Decorator.wrap_exception
    def fail(plan):
        raise original

    with mock.patch.object(
        debug_utils, "_resolve_error_line", wraps=debug_utils._resolve_error_line
    ) as resolve:
        assert get_python_source_from_sql_error(plan, original.msg, sql) == ""
        with pytest.raises(SnowparkSQLException) as exc:
            fail(plan)
    resolve.assert_not_called()
    assert not exc.value.debug_context
    assert exc.value.conn_error is original
    assert exc.value.message == original.msg
    line_less_session._conn._cursor._describe_internal.assert_not_called()


@pytest.mark.parametrize("separator", ["\n", "\r\n"])
@pytest.mark.parametrize("tracing", [False, True])
@pytest.mark.parametrize(
    "sql,detail,expected_line",
    [
        pytest.param(
            "SELECT 1 + ,\n2 + ,\n3",
            "syntax error line 1 at position 11 unexpected ','.\n"
            "syntax error line 2 at position 4 unexpected ','.",
            42,
            id="recorded-two-syntax-entries",
        ),
        pytest.param(
            'SELECT "unterminated',
            "parse error line 1 at position 20 near '<EOF>'.\n"
            "syntax error line 1 at position 20 unexpected '<EOF>'.",
            42,
            id="recorded-two-eof-entries",
        ),
        pytest.param(
            "SELECT 1 + ,\n2 + ,\n3",
            "syntax error line 1 at position 11 unexpected ','.\n"
            "syntax error line 1 at position 11 unexpected ','.",
            42,
            id="synthetic-duplicate-entry",
        ),
        *[
            pytest.param(
                "SELECT 1 + ,\n2 + ,\n3",
                f"syntax error line {line} at position {position} unexpected ','.\n"
                "syntax error line 2 at position 4 unexpected ','.",
                None,
                id=f"synthetic-invalid-first-{line}-{position}",
            )
            for line, position in [(0, 0), (-1, 0), (1, -1), (99, 0), (1, 99)]
        ],
    ],
)
def test_diagnostic_entry_selection_preserves_exception(
    line_less_session, separator, tracing, sql, detail, expected_line, monkeypatch
):
    # The two recorded cases were returned by the snowpark connection on
    # 2026-12-16. CRLF and all other variants are synthetic, not server evidence.
    # Later in-bounds coordinates alone do not establish their statement/body
    # origin (SNOW-4672708 / SNOW-4672568); do not silently select a later error.
    from snowflake.connector.errors import ProgrammingError
    from snowflake.snowpark.exceptions import SnowparkSQLException

    monkeypatch.setattr(context, "_enable_trace_sql_errors_to_dataframe", tracing)
    plan = SnowflakePlan([Query(sql)], sql, session=line_less_session)
    child = SnowflakePlan([Query("2 + ,")], "2 + ,", session=line_less_session)
    plan.df_trace_nodes = [_trace_node(42)]
    child.df_trace_nodes = [_trace_node(84)]
    plan.queries[0].query_line_intervals = [
        QueryLineInterval(0, 0, plan.uuid),
        QueryLineInterval(1, 1, child.uuid),
    ]
    original = ProgrammingError(
        msg=("SQL compilation error:\n" + detail).replace("\n", separator),
        errno=1003,
        sqlstate="42000",
        sfqid="synthetic-query-id",
    )
    original.query = sql
    before = original.__dict__.copy()
    traces = plan.df_trace_nodes, child.df_trace_nodes

    @SnowflakePlan.Decorator.wrap_exception
    def fail(plan):
        raise original

    with mock.patch.object(
        SnowflakePlan,
        "children_plan_nodes",
        new_callable=mock.PropertyMock,
        return_value=[child],
    ), pytest.raises(SnowparkSQLException) as exc:
        fail(plan)
    diagnostic = exc.value.debug_context or ""
    assert ('File "f.py", line 42' in diagnostic) == (tracing and expected_line == 42)
    assert 'File "f.py", line 84' not in diagnostic
    assert exc.value.conn_error is original
    assert exc.value.message == original.msg
    assert exc.value.raw_message == original.raw_msg
    assert exc.value.sfqid == original.sfqid
    assert exc.value.sql_error_code == original.errno
    assert exc.value.query == sql
    assert original.__dict__ == before
    assert plan.queries[0].sql == sql
    assert plan.df_trace_nodes is traces[0]
    assert child.df_trace_nodes is traces[1]
    line_less_session._conn._cursor._describe_internal.assert_not_called()


@pytest.mark.parametrize("separator", ["\n", "\r\n"])
@pytest.mark.parametrize(
    "prefix",
    [
        "Statement failed",
        "Statement 2 failed",
        "SQL UDF body failed",
        "Example SQL:",
        'SELECT "',
        "SELECT '",
        "SELECT $$",
        "invalid identifier '\"A'B",
    ],
)
def test_diagnostic_prefix_does_not_establish_coordinate_origin(separator, prefix):
    # Synthetic ambiguous wrappers/code excerpts: searching for a header after
    # arbitrary text would also accept diagnostic-looking quoted SQL. Supporting
    # a real wrapper requires evidence of its grammar and coordinate ownership.
    sql = "SELECT 1"
    plan = _plan([_trace_node(42)], sql=sql)
    message = prefix + separator + "SQL compilation error:" + separator
    message += "error line 1 at position 0"
    with mock.patch.object(debug_utils, "_resolve_error_line") as resolve:
        assert get_python_source_from_sql_error(plan, message, sql) == ""
    resolve.assert_not_called()


@pytest.mark.parametrize("separator", ["\n", "\r\n"])
@pytest.mark.parametrize(
    "first",
    [
        "SQL compilation error: error line 99 at position 0",
        "SQL compilation error: error line 0 at position -1",
        "SQL compilation error: error line 1 at position",
        "SQL compilation error: invalid identifier '\"A'B\"'",
    ],
)
def test_diagnostic_blocks_do_not_borrow_later_coordinates(separator, first):
    # Synthetic independent blocks carry no per-entry query/coordinate origin.
    sql = "SELECT 1"
    plan = _plan([_trace_node(42)], sql=sql)
    message = first + separator + "SQL compilation error: error line 1 at position 0"
    assert get_python_source_from_sql_error(plan, message, sql) == ""


@pytest.mark.parametrize("child_nodes", [None, []])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("own_only", [False, True])
def test_line_lookup_preserves_shared_provenance(child_nodes, reverse, own_only):
    from snowflake.snowpark._internal.utils import get_plan_from_line_numbers

    child = _plan(child_nodes, sql="SELECT bad")
    child.uuid = "child"
    child.queries[0].query_line_intervals = [QueryLineInterval(0, 0, child.uuid)]
    parents = [_plan([_trace_node(line)], children=[child]) for line in (11, 22)]
    for parent in parents:
        parent.queries[0].query_line_intervals = [QueryLineInterval(0, 0, child.uuid)]
    if reverse:
        parents.reverse()

    for parent in parents * 2:
        owner, trace_nodes = get_plan_from_line_numbers(parent, 0)
        assert owner is child
        assert trace_nodes is parent.df_trace_nodes
        message = get_python_source_from_sql_error(
            parent,
            "SQL compilation error: error line 1 at position 0\ninvalid identifier",
            parent.queries[0].sql if own_only else None,
        )
        expected = parent.df_trace_nodes[0].src.start_line
        assert message == (
            f'\nDataFrame operation that produced the failing SQL:\n  File "f.py", line {expected}\n'
        )
        assert child.df_trace_nodes is child_nodes


def test_line_lookup_uses_nearest_provenance_without_changing_plan():
    from snowflake.snowpark._internal.utils import get_plan_from_line_numbers

    leaf = _plan(None)
    leaf.uuid = "leaf"
    leaf.queries[0].query_line_intervals = [QueryLineInterval(0, 0, leaf.uuid)]
    middle = _plan([_trace_node(22)], children=[leaf])
    middle.uuid = "middle"
    middle.queries[0].query_line_intervals = [QueryLineInterval(0, 0, leaf.uuid)]
    root = _plan([_trace_node(11)], children=[middle])
    root.queries[0].query_line_intervals = [QueryLineInterval(0, 0, middle.uuid)]
    owner, trace_nodes = get_plan_from_line_numbers(root, 0)
    assert owner is leaf
    assert trace_nodes is middle.df_trace_nodes
    message = get_python_source_from_sql_error(
        root, "SQL compilation error: error line 1 at position 0"
    )
    assert 'File "f.py", line 22' in message
    assert 'File "f.py", line 11' not in message
    assert leaf.df_trace_nodes is None


def test_line_lookup_is_thread_safe_for_shared_children():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from snowflake.snowpark._internal.utils import (
        get_plan_from_line_numbers,
    )

    child = _plan(None)
    child.uuid = "shared"
    child.queries[0].query_line_intervals = [QueryLineInterval(0, 0, child.uuid)]
    parents = [_plan([_trace_node(line)], children=[child]) for line in (11, 22)]
    for parent in parents:
        parent.queries[0].query_line_intervals = [QueryLineInterval(0, 0, child.uuid)]
    barrier = Barrier(2)

    def lookup(parent):
        for _ in range(20):
            barrier.wait(timeout=10)
            owner, nodes = get_plan_from_line_numbers(parent, 0)
            assert owner is child
            assert nodes == parent.df_trace_nodes
            assert child.df_trace_nodes is None

    with ThreadPoolExecutor(max_workers=2) as executor:
        list(executor.map(lookup, parents))


@pytest.mark.parametrize("own_nodes", [None, [], [_trace_node(33)]])
@pytest.mark.parametrize("selectable", [False, True])
def test_line_lookup_effective_provenance_and_boundaries(own_nodes, selectable):
    from snowflake.snowpark._internal.analyzer.select_statement import SelectStatement
    from snowflake.snowpark._internal.utils import (
        get_plan_from_line_numbers,
    )

    leaf = _plan(own_nodes)
    leaf.uuid = "leaf"
    leaf.df_ast_ids = None
    leaf.queries[0].query_line_intervals = [QueryLineInterval(0, 1, leaf.uuid)]
    child = leaf
    if selectable:
        child = mock.Mock(spec=SelectStatement, uuid="selectable")
        child.get_snowflake_plan.return_value = leaf
    parent_nodes = [_trace_node(11), _trace_node(22)]
    root = _plan(parent_nodes, children=[child])
    root.uuid = "root"
    root.queries[0].query_line_intervals = [
        QueryLineInterval(0, 0, root.uuid),
        QueryLineInterval(1, 2, child.uuid),
        QueryLineInterval(3, 3, root.uuid),
    ]
    for line in (0, 1, 2, 3, 2, 1):
        owner, nodes = get_plan_from_line_numbers(root, line)
        assert owner is (root if line in (0, 3) else leaf)
        assert nodes == (own_nodes if line in (1, 2) and own_nodes else parent_nodes)
        assert leaf.df_trace_nodes is own_nodes
        assert leaf.df_ast_ids is None
        assert root.df_trace_nodes is parent_nodes
    for line in (-1, 4):
        with pytest.raises(ValueError, match="does not fall within any interval"):
            get_plan_from_line_numbers(root, line)
    root.df_trace_nodes = None
    if not own_nodes:
        assert get_plan_from_line_numbers(root, 1) == (leaf, None)


def test_line_lookup_filters_child_operations_using_effective_provenance():
    child_op, own_op = _trace_node(11), _trace_node(22)
    owner = _plan(None, children=[_plan([child_op])])
    owner.uuid = "owner"
    owner.queries[0].query_line_intervals = [QueryLineInterval(0, 0, owner.uuid)]
    root = _plan([child_op, own_op], children=[owner])
    root.queries[0].query_line_intervals = [QueryLineInterval(0, 0, owner.uuid)]
    message = get_python_source_from_sql_error(
        root, "SQL compilation error: error line 1 at position 0", "SELECT 1"
    )
    assert 'File "f.py", line 22' in message
    assert 'File "f.py", line 11' not in message
    assert owner.df_trace_nodes is None


def test_line_lookup_keeps_inherited_clause_provenance():
    nodes = [_trace_node(11), _trace_node(22), _trace_node(33)]
    owner = _flattened_plan(nodes)
    owner.uuid = "owner"
    owner.df_trace_nodes = None
    owner.queries[0].query_line_intervals = [QueryLineInterval(0, 7, owner.uuid)]
    root = _plan(nodes, children=[owner], sql=_FLATTENED_SQL)
    root.queries[0].query_line_intervals = [QueryLineInterval(0, 7, owner.uuid)]
    message = get_python_source_from_sql_error(
        root, "SQL compilation error: error line 3 at position 10", _FLATTENED_SQL
    )
    assert message == (
        '\nDataFrame operation that produced the failing SQL:\n  File "f.py", line 22\n'
    )
    assert owner.df_trace_nodes is None


@pytest.fixture(params=["line_number", "line_less", "clause"])
def render_sql_sources(request):
    def render(sources):
        nodes = [TraceNode(src) for src in sources]
        if request.param == "line_less":
            plan = _fake_plan(None)
            plan.df_trace_nodes = nodes
            return _line_less_context(plan, set())[0]
        sql = "SELECT bad"
        plan = _plan_with_query(sql, [QueryLineInterval(0, 0, "top")])
        plan.df_trace_nodes = nodes
        # A clause can have just one owner; the broader mapping covers multiple sources.
        if request.param == "clause" and len(nodes) == 1:
            plan.source_plan = _cached_statement(sql, nodes)
        return get_python_source_from_sql_error(
            plan, "SQL compilation error: error line 1 at position 7", sql
        )

    return render


@pytest.mark.parametrize("end_line", [0, 42, 44])
def test_sql_source_full_lines_and_relative_indentation(
    tmp_path, render_sql_sources, end_line
):
    source = tmp_path / "source.py"
    source.write_text(
        "# preceding line\n" * 40
        + "def enclosing_function():\n"
        + "    result = frame.select(\n"
        + '        "missing",\n'
        + "    )\n"
        + "    unrelated = 1\n",
        encoding="utf-8",
    )
    src = SrcPosition(str(source), 42, 13, end_line, 1)
    expected_location = "lines 42-44" if end_line == 44 else "line 42"
    expected_code = (
        '    result = frame.select(\n        "missing",\n    )\n'
        if end_line == 44
        else "    result = frame.select(\n"
    )
    assert render_sql_sources([src]) == (
        f'\nDataFrame operation that produced the failing SQL:\n  File "{source}", {expected_location}\n'
        + expected_code
    )


def test_sql_source_multiple_locations_deduplicate_without_losing_order(
    tmp_path, render_sql_sources
):
    source = tmp_path / "source.py"
    source.write_text("    first = 1\n    second = 2\n", encoding="utf-8")
    sources = [
        SrcPosition(str(source), 2, 4, 2, 6),
        None,
        SrcPosition(str(source), 1, 4, 1, 6),
        # Different expression columns on the same line still display once.
        SrcPosition(str(source), 2, 8, 2, 10),
    ]
    assert render_sql_sources(sources) == (
        f'\nDataFrame operation that produced the failing SQL:\n  File "{source}", line 2\n'
        f'    second = 2\n  File "{source}", line 1\n    first = 1\n'
    )


@pytest.mark.parametrize("sources", [[], [None], [None, None]])
def test_sql_source_without_positions_has_no_header(render_sql_sources, sources):
    assert render_sql_sources(sources) == ""


@pytest.mark.parametrize(
    "unavailable",
    ["missing", "permission", "directory", "empty", "past_eof", "unknown", "zero"],
)
def test_sql_source_unavailable_excerpt_keeps_location(
    tmp_path, monkeypatch, render_sql_sources, unavailable
):
    source = tmp_path / "unavailable.py"
    start_line = 42
    if unavailable == "directory":
        source.mkdir()
    elif unavailable in ("empty", "past_eof", "permission", "zero"):
        source.write_text(
            "" if unavailable == "empty" else "value = 1\n", encoding="utf-8"
        )
    if unavailable == "permission":
        monkeypatch.setattr(
            debug_utils.tokenize, "open", mock.Mock(side_effect=PermissionError)
        )
    if unavailable == "zero":
        start_line = 0
    filename = "" if unavailable == "unknown" else str(source)
    assert render_sql_sources([SrcPosition(filename, start_line)]) == (
        f'\nDataFrame operation that produced the failing SQL:\n  File "{filename or "UNKNOWN_FILE"}", line {start_line}\n'
    )


@pytest.mark.parametrize(
    "content, expected",
    [
        (b"# coding: latin-1\n    text = 'caf\xe9'\n", "    text = 'caf\u00e9'\n"),
        (
            b"\xef\xbb\xbf# utf-8 BOM\n    text = 'caf\xc3\xa9'\n",
            "    text = 'caf\u00e9'\n",
        ),
        (b"# default UTF-8\n    text = 'caf\xc3\xa9'\n", "    text = 'caf\u00e9'\n"),
        (b"# invalid UTF-8\n    text = '\xff'\n", ""),
        (b"# coding: unknown-encoding\n    value = 1\n", ""),
    ],
)
def test_sql_source_encoding(tmp_path, render_sql_sources, content, expected):
    source = tmp_path / "encoded.py"
    source.write_bytes(content)
    assert render_sql_sources([SrcPosition(str(source), 2, 8, 2, 9)]) == (
        f'\nDataFrame operation that produced the failing SQL:\n  File "{source}", line 2\n'
        + expected
    )


def test_sql_source_unreadable_location_does_not_hide_other_sources(
    tmp_path, render_sql_sources
):
    missing = tmp_path / "missing.py"
    source = tmp_path / "available.py"
    source.write_text(
        "\tresult = frame.select(\n\t\t'missing',\n\t)\n", encoding="utf-8"
    )
    assert render_sql_sources(
        [SrcPosition(str(missing), 42, 0, 44), SrcPosition(str(source), 1, 8, 3, 1)]
    ) == (
        f'\nDataFrame operation that produced the failing SQL:\n  File "{missing}", lines 42-44\n'
        f'  File "{source}", lines 1-3\n'
        "    result = frame.select(\n    \t'missing',\n    )\n"
    )


def test_independent_object_contexts_keep_their_format():
    src = SrcPosition("original.py", 42, 0, 44, 0)
    plan = _plan([TraceNode(src)])
    plan._df_trace_call_id = 2
    plan.session._df_trace_registry.items.return_value = [
        types.SimpleNamespace(
            kind="table", name_or_query="T", src=src, trace_call_id=1
        ),
        types.SimpleNamespace(
            kind="table", name_or_query="T", src=src, trace_call_id=2
        ),
    ]
    reference = _missing_object_plan("T", 1, 42)
    reference.df_trace_nodes = [TraceNode(src, trace_call_id=1)]
    assert (
        _missing_object_context(_missing_object_root([reference]))
        == "\nMissing object 'T' corresponds to Python source at original.py: lines 42-44.\n"
    )
    assert (
        debug_utils.get_existing_object_context(
            plan, "SQL compilation error: Object 'T' already exists"
        )
        == "\nObject 'T' has an earlier recorded reference at original.py: lines 42-44.\n"
        "Recorded calls may be lazy or unsuccessful.\n"
    )


def test_get_own_trace_nodes_leaves_out_child_nodes():
    source, child_op, own_op = _trace_node(1), _trace_node(2), _trace_node(3)
    child = _plan([source, child_op])
    plan = _plan([source, child_op, own_op], children=[child])
    assert _get_own_trace_nodes(plan) == [own_op]


def test_get_own_trace_nodes_with_several_children():
    left, right, join = _trace_node(1), _trace_node(2), _trace_node(3)
    plan = _plan([left, right, join], children=[_plan([left]), _plan([right])])
    assert _get_own_trace_nodes(plan) == [join]


def test_get_own_trace_nodes_keeps_nodes_copied_to_select_sql():
    # the nodes of a SelectSQL child (e.g. the RESULT_SCAN of a SHOW query) are copied
    # down from the plan, not inherited from the child
    from snowflake.snowpark._internal.analyzer.select_statement import SelectSQL

    source, op = _trace_node(1), _trace_node(2)
    select_sql = mock.MagicMock(spec=SelectSQL, df_trace_nodes=[op])
    plan = _plan([source, op], children=[select_sql])
    assert _get_own_trace_nodes(plan) == [source, op]


def test_get_own_trace_nodes_falls_back_to_all_nodes():
    # a plan that only re-wraps its child has no operation of its own
    nodes = [_trace_node(1), _trace_node(2)]
    plan = _plan(list(nodes), children=[_plan(list(nodes))])
    assert _get_own_trace_nodes(plan) == nodes
    # a leaf plan keeps all its nodes
    assert _get_own_trace_nodes(_plan(list(nodes))) == nodes


@pytest.mark.parametrize(
    "executed_sql, expected_lines",
    [
        # the failed query is the sql of the plan: only its own operation
        ("SELECT 1", [3]),
        (" SELECT 1\n", [3]),
        # Unknown query: retain legacy behavior. Out-of-range schema coordinate: unmapped.
        (None, [1, 2, 3]),
        ("SELECT 0", []),
        # a query that is not one of the plan: not mapped
        ("SELECT 2", []),
    ],
)
def test_get_python_source_from_sql_error_own_operations(executed_sql, expected_lines):
    source, child_op, own_op = _trace_node(1), _trace_node(2), _trace_node(3)
    matched = _plan([source, child_op, own_op], children=[_plan([source, child_op])])
    top_plan = _plan(
        [source, child_op, own_op], sql="SELECT 1", schema_query="SELECT 0"
    )
    with mock.patch(
        "snowflake.snowpark._internal.utils._get_plan_from_sql_coordinates",
        return_value=(matched, matched.df_trace_nodes, 0, 4),
    ) as get_plan:
        message = get_python_source_from_sql_error(
            top_plan,
            "SQL compilation error: error line 1 at position 4\ninvalid identifier",
            executed_sql,
        )
    assert [
        int(line) for line in re.findall(r'File "f\.py", line (\d+)', message)
    ] == expected_lines
    if expected_lines and executed_sql != "SELECT 0":
        get_plan.assert_called_once_with(top_plan, 0, 4)


_FLATTENED_SQL = 'SELECT\n    "A",\n    UPPER(b, a) AS "C"\nFROM (\n    SELECT 1\n)\nWHERE\n    ("A" > 0)'


def _cached_statement(sql, projection_slots=(), where_slots=(), order_slots=()):
    from snowflake.snowpark._internal.analyzer.binary_expression import And
    from snowflake.snowpark._internal.analyzer.expression import UnresolvedAttribute
    from snowflake.snowpark._internal.analyzer.select_statement import SelectStatement

    class CachedStatement(SelectStatement):
        def __getattribute__(self, name):
            if name in {
                "sql_query",
                "analyzer",
                "_generate_sql",
                "projection_in_str",
                "commented_sql",
                "from_",
            }:
                raise AssertionError(f"Diagnostics must not access {name}")
            return super().__getattribute__(name)

    # A real SelectStatement with only the diagnostic contract populated. No session or
    # analyzer is needed to inspect already-cached SQL.
    statement = object.__new__(CachedStatement)
    statement._sql_query = sql
    statement.projection = [UnresolvedAttribute("p") for _ in projection_slots]
    statement.order_by = [UnresolvedAttribute("o") for _ in order_slots]
    predicates = [UnresolvedAttribute("w") for _ in where_slots]
    statement.where = predicates[0] if predicates else None
    for predicate in predicates[1:]:
        statement.where = And(statement.where, predicate)
    statement._projection_nodes = (statement.projection, list(projection_slots))
    statement._order_by_nodes = (statement.order_by, list(order_slots))
    statement._where_nodes = (statement.where, list(zip(predicates, where_slots)))
    return statement


def _flattened_plan(nodes, plan_sql=_FLATTENED_SQL):
    """A plan of a flattened SELECT statement whose projection and WHERE conjunct were written
    by ``nodes`` (projection "A", projection UPPER, WHERE conjunct)."""
    statement = _cached_statement(_FLATTENED_SQL, nodes[:2], [nodes[2]])
    plan = _plan(list(nodes), sql=plan_sql)
    plan.source_plan = statement
    return plan


@pytest.mark.parametrize(
    "line_number, position, expected",
    [
        (1, 4, 0),  # the "A" column
        (2, 10, 1),  # inside UPPER(...)
        (7, 4, 2),  # the WHERE conjunct
        (1, 0, None),  # the indentation before "A" is no part
        (4, 4, None),  # a line of the FROM subquery
        (2, 100, None),  # a position past the end of the line
        (9, 0, None),  # a line past the end of the sql
    ],
)
def test_get_clause_trace_node(line_number, position, expected):
    nodes = [_trace_node(1), _trace_node(2), _trace_node(3)]
    plan = _flattened_plan(nodes)
    lines = _FLATTENED_SQL.split("\n")
    executed_line = lines[line_number] if line_number < len(lines) else ""
    result = _get_clause_trace_node(plan, position, executed_line)
    assert result is (nodes[expected] if expected is not None else None)


@pytest.mark.parametrize(
    "expression",
    [
        '"FROM, WHERE" AS "ORDER BY"',
        'COALESCE(\'a,b FROM\', F(1, 2)) AS "a"",b"',
        "'it''s, WHERE ORDER BY'",
        r"'it\'s, FROM'",
        "$$a,b ' WHERE ( ORDER BY$$",
        "[1, [2, 3], F(4, 5)]",
        "(SELECT x FROM t WHERE x IN (1, 2))",
        "F(a /* , FROM WHERE */ , b) -- , ORDER BY\n",
        "F(a // , FROM WHERE it's\n, b) // , ORDER BY\n",
        "a / b",
        "COUNT(*)",
        "a * b",
    ],
)
def test_cached_clause_spans_opaque_expressions(expression):
    first, second = _trace_node(1), _trace_node(2)
    sql = f"SELECT {expression}, bad FROM t"
    statement = _cached_statement(sql, [first, second])
    before = dict(statement.__dict__)
    spans, _, _ = _select_clause_spans(statement)
    assert spans[-1] == (sql.index("bad"), sql.index("bad") + 3, second)
    assert spans[0][2] is first
    assert statement.__dict__ == before
    plan = _plan([first, second], sql=sql)
    plan.source_plan = statement
    line = sql.splitlines()[-1]
    assert _get_clause_trace_node(plan, line.index("bad"), line) is second


@pytest.mark.parametrize(
    "expression",
    [
        "'FROM\nWHERE' AS \"ORDER\"",
        '$$FROM\nWHERE, ORDER BY ([])$$ AS "x"',
        '"a""b, FROM" AS "WHERE"',
        "F([1, (2 + 3)], 'a,b') /* FROM , WHERE */",
        "(SELECT F(a, b) FROM t WHERE x = 'ORDER BY')",
    ],
)
@pytest.mark.parametrize("exact_coordinates", [False, True])
def test_cached_clause_mapping_respects_opaque_boundaries(
    expression, exact_coordinates
):
    first, second = _trace_node(1), _trace_node(2)
    sql = f"SELECT {expression},\n bad FROM t"
    statement = _cached_statement(sql, [first, second])
    plan = _plan([first, second], sql=sql)
    plan.source_plan = statement
    lines = sql.split("\n")
    line_number = len(lines) - 1
    assert (
        _get_clause_trace_node(
            plan, 1, lines[-1], line_number if exact_coordinates else None
        )
        is second
    )


@pytest.mark.parametrize(
    "action",
    ["cache_result", "print_schema", "write_save_as_table", "write_insert_into"],
)
@pytest.mark.parametrize(
    "simplifier, cte, multiline",
    [
        (True, False, True),
        (True, True, True),
        (False, False, True),
        (True, False, False),
    ],
)
def test_schema_action_attribution_offline(
    offline_compiler_session, monkeypatch, action, simplifier, cte, multiline
):
    from types import SimpleNamespace

    from snowflake.connector.errors import ProgrammingError
    from snowflake.snowpark._internal.analyzer import snowflake_plan
    from tests.integ import test_df_trace_actions_and_errors as actions

    session = offline_compiler_session
    session.sql_simplifier_enabled = simplifier
    session._cte_optimization_enabled = cte
    session._large_query_breakdown_enabled = False
    context.configure_development_features(
        enable_dataframe_trace_on_error=True, enable_eager_schema_validation=False
    )
    (
        session._enable_multiline_queries
        if multiline
        else session._disable_multiline_queries
    )()
    monkeypatch.setenv("SNOWPARK_PYTHON_DATAFRAME_TRANSFORM_TRACE_LENGTH", "1000")
    analyze = snowflake_plan.analyze_attributes
    describes = []

    def describe(sql, *args, **kwargs):
        if "DOES_NOT_EXIST" not in sql:
            return analyze(sql, *args, **kwargs)
        describes.append(sql)
        offset = sql.index('"DOES_NOT_EXIST"')
        line = sql.count("\n", 0, offset) + 1
        position = offset - sql.rfind("\n", 0, offset) - 1
        error = ProgrammingError(
            msg=f"SQL compilation error: error line {line} at position {position}\ninvalid identifier 'DOES_NOT_EXIST'",
            errno=904,
            sqlstate="42000",
        )
        error.query = sql
        raise error

    monkeypatch.setattr(snowflake_plan, "analyze_attributes", describe)
    monkeypatch.setattr(snowflake_plan, "cached_analyze_attributes", describe)
    settings = SimpleNamespace(simplifier=simplifier, cte=cte, multiline=multiline)
    monkeypatch.setattr(session, "_table_exists", lambda *args: True)
    monkeypatch.setattr(
        SnowflakePlan,
        "quoted_identifiers",
        property(lambda self: ['"ID"', '"NAME"', '"V"']),
    )
    test = getattr(actions, f"test_{action}")
    if action == "write_insert_into":
        test(session, settings, "UNUSED_TARGET")
    else:
        test(session, settings)
    assert len(describes) == 1


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("clauses", [False, True])
@pytest.mark.parametrize("compiled", [False, True])
def test_schema_projection_narrowing_uses_only_schema_layout(nested, clauses, compiled):
    first, culprit, other = (_trace_node(line) for line in (1, 2, 3))
    projection = "a,\n bad"
    schema_sql = f" SELECT {projection} FROM (SELECT 0)"
    execution_sql = "SELECT\n a,\n bad\nFROM (SELECT 1)"
    if clauses:
        execution_sql += " WHERE a > 0 ORDER BY a"
    statement = _cached_statement(
        execution_sql,
        [first, culprit],
        [other] if clauses else [],
        [other] if clauses else [],
    )
    statement._schema_query = schema_sql
    statement._projection_in_str = projection
    # A compiled execution query must not disable exact schema coordinates.
    if compiled:
        execution_sql = "WITH cte AS (SELECT 1) " + execution_sql
    plan = _plan([first, culprit, other], sql=execution_sql, schema_query=schema_sql)
    plan.source_plan = statement
    plan._schema_query_line_intervals = [QueryLineInterval(0, 1, plan.uuid)]
    top = plan
    if nested:
        top = _plan([other], children=[plan], sql="SELECT execution")
        top.schema_query = f"SELECT * FROM (\n{schema_sql}\n)"
        top._schema_query_line_intervals = [
            QueryLineInterval(0, 0, top.uuid),
            QueryLineInterval(1, 2, plan.uuid),
            QueryLineInterval(3, 3, top.uuid),
        ]
    before = dict(statement.__dict__)
    message = get_python_source_from_sql_error(
        top,
        f"SQL compilation error: error line {3 if nested else 2} at position 1",
        top.schema_query,
    )
    assert re.findall(r'File "f\.py", line (\d+)', message) == ["2"]
    assert statement.__dict__ == before
    assert plan.queries[-1].sql == execution_sql


@pytest.mark.parametrize(
    "unsupported",
    [
        "missing_schema",
        "changed_projection",
        "replaced_schema",
        "missing_provenance",
        "expanded_star",
        "foreign_owner",
        "from",
        "ambiguous_line",
        "no_intervals",
    ],
)
@pytest.mark.parametrize("inherited", [False, True])
def test_schema_projection_narrowing_preserves_plan_fallback(unsupported, inherited):
    first, culprit = _trace_node(1), _trace_node(2)
    projection = "a,\n bad"
    schema_sql = f" SELECT {projection} FROM (SELECT 0)"
    execution_sql = "SELECT\n a,\n bad\nFROM (SELECT 1)"
    statement = _cached_statement(execution_sql, [first, culprit])
    statement._schema_query = schema_sql
    statement._projection_in_str = projection
    plan = _plan(
        [first, culprit],
        children=[_plan([first])] if inherited else [],
        sql=execution_sql,
        schema_query=schema_sql,
    )
    plan.source_plan = statement
    line, position = 2, 1
    expected = ["1", "2"]
    if unsupported == "missing_schema":
        statement._schema_query = None
    elif unsupported == "changed_projection":
        statement._projection_in_str = "a, other"
    elif unsupported == "replaced_schema":
        plan.schema_query = "SELECT a,\n bad FROM (SELECT 7)"
    elif unsupported == "missing_provenance":
        statement._projection_nodes = None
    elif unsupported == "expanded_star":
        plan.schema_query = statement._schema_query = " SELECT *,\n bad FROM (SELECT 0)"
        statement._projection_in_str = "*,\n bad"
    elif unsupported == "foreign_owner":
        statement._projection_nodes = (statement.projection, [first, _trace_node(3)])
    elif unsupported == "from":
        position = schema_sql.split("\n")[1].index("SELECT")
    elif unsupported == "ambiguous_line":
        # Identical text in projection and FROM must not pick the projection owner.
        statement._projection_in_str = "a,\n bad\n"
        plan.schema_query = (
            statement._schema_query
        ) = " SELECT a,\n bad\n FROM (SELECT\n bad\n)"
        top = _plan([], children=[plan], sql="SELECT execution")
        top.schema_query = f"SELECT * FROM (\n{plan.schema_query}\n)"
        top._schema_query_line_intervals = [QueryLineInterval(1, 5, plan.uuid)]
        line = 3
    plan._schema_query_line_intervals = [
        QueryLineInterval(0, plan.schema_query.count("\n"), plan.uuid)
    ]
    if unsupported == "no_intervals":
        plan._schema_query_line_intervals = []
        expected = []
    if unsupported != "ambiguous_line":
        top = plan
    message = get_python_source_from_sql_error(
        top,
        f"SQL compilation error: error line {line} at position {position}",
        top.schema_query,
    )
    assert re.findall(r'File "f\.py", line (\d+)', message) == expected


def test_clause_mapping_exact_coordinates_disambiguate_repeated_sort_key():
    first, second = _trace_node(1), _trace_node(2)
    sql = "SELECT\n a\nFROM t\nORDER BY\n a"
    statement = _cached_statement(sql, [first], [], [second])
    plan = _plan([first, second], sql=sql)
    plan.source_plan = statement
    assert _get_clause_trace_node(plan, 1, " a") is None
    assert _get_clause_trace_node(plan, 1, " a", 1) is first
    assert _get_clause_trace_node(plan, 1, " a", 4) is second
    assert _get_clause_trace_node(plan, 1, " a", 3) is None


def test_cached_clause_spans_conjunctions_and_order_keys():
    nodes = [_trace_node(line) for line in range(1, 7)]
    sql = (
        "SELECT DISTINCT F(a, b) FROM t WHERE "
        "(((a = 'AND') AND (b IN (1, 2))) AND (c > 0)) "
        "ORDER BY F(a, b) DESC NULLS LAST, [c, d] ASC LIMIT 3 OFFSET 1"
    )
    statement = _cached_statement(sql, nodes[:1], nodes[1:4], nodes[4:])
    spans, from_start, from_end = _select_clause_spans(statement)
    assert sql[from_start:from_end] == " t"
    expected = [
        "F(a, b)",
        "F(a, b) DESC NULLS LAST",
        "[c, d] ASC",
        "(a = 'AND')",
        "(b IN (1, 2))",
        "(c > 0)",
    ]
    assert [sql[start:end] for start, end, _ in spans] == expected
    plan = _plan(nodes, sql=sql)
    plan.source_plan = statement
    for text, owner in zip(expected, [nodes[index] for index in [0, 4, 5, 1, 2, 3]]):
        assert _get_clause_trace_node(plan, sql.index(text), sql) is owner
    for text in ["SELECT", "WHERE", "ORDER BY", "LIMIT", "OFFSET"]:
        assert _get_clause_trace_node(plan, sql.index(text), sql) is None


def test_cached_clause_spans_recorded_and_is_atomic():
    from snowflake.snowpark._internal.analyzer.binary_expression import And
    from snowflake.snowpark._internal.analyzer.expression import UnresolvedAttribute

    first, second = _trace_node(1), _trace_node(2)
    sql = "SELECT * FROM t WHERE ((a AND b) AND (c > 0))"
    statement = _cached_statement(sql, [], [first, second])
    atom = And(UnresolvedAttribute("a"), UnresolvedAttribute("b"))
    statement.where.left = atom
    statement._where_nodes[1][0] = (atom, first)
    spans, _, _ = _select_clause_spans(statement)
    assert [(sql[start:end], owner) for start, end, owner in spans] == [
        ("(a AND b)", first),
        ("(c > 0)", second),
    ]


@pytest.mark.parametrize("conflict", [True, False])
def test_cached_clause_spans_reused_predicate(conflict):
    from snowflake.snowpark._internal.analyzer.binary_expression import And

    first, second = _trace_node(1), _trace_node(2)
    statement = _cached_statement("SELECT * FROM t WHERE (a AND a)", [], [first])
    predicate = statement.where
    statement.where = And(predicate, predicate)
    statement._where_nodes = (
        statement.where,
        [
            (predicate, first),
            (predicate, second if conflict else first),
            (predicate, first),
        ],
    )
    spans, _, _ = _select_clause_spans(statement)
    assert [owner for _, _, owner in spans] == ([] if conflict else [first, first])


@pytest.mark.parametrize("slot", [None, object(), "not a trace node"])
def test_cached_clause_spans_unknown_slots(slot):
    statement = _cached_statement(
        "SELECT a FROM t WHERE a ORDER BY a", [slot], [slot], [slot]
    )
    assert _select_clause_spans(statement)[0] == []


@pytest.mark.parametrize("clause", ["projection", "where", "order_by"])
def test_cached_clause_spans_replaced_clause(clause):
    from snowflake.snowpark._internal.analyzer.expression import UnresolvedAttribute

    nodes = [_trace_node(line) for line in range(1, 4)]
    statement = _cached_statement(
        "SELECT a FROM t WHERE a ORDER BY a", nodes[:1], nodes[1:2], nodes[2:]
    )
    replacement = UnresolvedAttribute("a")
    setattr(statement, clause, replacement if clause == "where" else [replacement])
    spans, _, _ = _select_clause_spans(statement)
    replaced_owner = nodes[["projection", "where", "order_by"].index(clause)]
    assert len(spans) == 2
    assert all(owner is not replaced_owner for _, _, owner in spans)


@pytest.mark.parametrize(
    "sql",
    [
        None,
        "",
        "SELECT a",
        "SELECT a FROM",
        "SELECT FROM t",
        "SELECT a, FROM t",
        "SELECT a, b FROM t",
        "SELECT * FROM t",
        "SELECT t.* FROM t",
        "SELECT a FROM t WHERE a",
        "SELECT a FROM t ORDER BY a",
        "SELECT (a] FROM t",
        "SELECT (a FROM t",
        "SELECT a) FROM t",
        "SELECT 'unclosed FROM t",
        'SELECT "unclosed FROM t',
        "SELECT $$unclosed FROM t",
        "SELECT a /* unclosed FROM t",
        "SELECT a /* nested /* comment */ FROM t",
        "SELECT {a: 1} FROM t",
        "SELECT a FROM t; SELECT b FROM t",
        "SELECT a FROM t GROUP BY a",
        "SELECT a FROM t QUALIFY a = 1",
        "SELECT a FROM t UNION SELECT a FROM u",
        "SELECT TOP 1 a FROM t",
        "SELECT a FROM t LIMIT",
        "SELECT a FROM t LIMIT 1 unexpected",
        "SELECT a FROM t ORDER a",
        "SELECT a FROM t OFFSET 1 LIMIT 2",
        "WITH c AS (SELECT a FROM t) SELECT a FROM c",
    ],
)
def test_cached_clause_spans_rejects_unknown_or_malformed_sql(sql):
    statement = _cached_statement(sql, [_trace_node(1)])
    assert _select_clause_spans(statement) is None


@pytest.mark.parametrize("wrapped", [False, True])
def test_cached_clause_spans_rejects_expanded_star(wrapped):
    from snowflake.snowpark._internal.analyzer.expression import Star
    from snowflake.snowpark._internal.analyzer.unary_expression import UnresolvedAlias

    statement = _cached_statement("SELECT a FROM t", [_trace_node(1)])
    star = Star([])
    statement.projection[0] = UnresolvedAlias(star) if wrapped else star
    assert _select_clause_spans(statement) is None


@pytest.mark.parametrize(
    "where_sql",
    [
        "a AND b",
        "(a OR b)",
        "(a AND b AND c)",
        "(a) AND (b)",
        "(AND b)",
        "(a BETWEEN b AND c)",
        "(a OR b AND c)",
    ],
)
def test_cached_clause_spans_rejects_unknown_and_layout(where_sql):
    statement = _cached_statement(
        f"SELECT * FROM t WHERE {where_sql}", [], [_trace_node(1), _trace_node(2)]
    )
    assert _select_clause_spans(statement) is None


def test_cached_clause_spans_missing_cache_or_unknown_predicate():
    node = _trace_node(1)
    statement = _cached_statement("SELECT * FROM t WHERE a", [], [node])
    del statement._sql_query
    assert _select_clause_spans(statement) is None
    statement._sql_query = "SELECT * FROM t WHERE a"
    statement._where_nodes = (statement.where, [])
    assert _select_clause_spans(statement) is None
    statement._sql_query = "SELECT a FROM t WHERE a"
    assert _select_clause_spans(statement) is None


def test_cached_clause_spans_rejects_order_count_and_slot_count_mismatch():
    statement = _cached_statement(
        "SELECT a FROM t ORDER BY a, b", [_trace_node(1)], [], [_trace_node(2)]
    )
    assert _select_clause_spans(statement) is None
    statement._sql_query = "SELECT a FROM t ORDER BY a"
    statement._projection_nodes[1].append(_trace_node(3))
    assert _select_clause_spans(statement) is None


@pytest.mark.parametrize("inside_from", [False, True])
def test_get_clause_trace_node_ambiguous_lines(inside_from):
    first, second = _trace_node(1), _trace_node(2)
    sql = "SELECT\n a\nFROM t\nORDER BY\n a"
    if inside_from:
        sql = "SELECT\n a\nFROM (SELECT\n a\nFROM t)\nORDER BY b"
    statement = _cached_statement(sql, [first], [], [second])
    plan = _plan([first, second], sql=sql)
    plan.source_plan = statement
    assert _get_clause_trace_node(plan, 1, " a") is None


def test_get_clause_trace_node_cte_style_from_and_leading_whitespace():
    first, second = _trace_node(1), _trace_node(2)
    sql = " SELECT a FROM (SELECT a FROM t) WHERE b"
    statement = _cached_statement(sql, [first], [second])
    plan_sql = " SELECT a FROM CTE_1 WHERE b"
    plan = _plan([first, second], sql=plan_sql)
    plan.source_plan = statement
    executed = plan_sql.lstrip()
    assert _get_clause_trace_node(plan, executed.index("a"), executed) is first
    assert _get_clause_trace_node(plan, executed.index("b"), executed) is second
    assert _get_clause_trace_node(plan, executed.index("CTE_1"), executed) is None
    # A WITH prefix does not share this statement's coordinate system.
    compiled = "WITH CTE_1 AS (SELECT a FROM t) " + executed
    assert _get_clause_trace_node(plan, compiled.index("WHERE") + 6, compiled) is None


def test_get_clause_trace_node_needs_the_executed_line():
    nodes = [_trace_node(1), _trace_node(2), _trace_node(3)]
    plan = _flattened_plan(nodes)
    assert _get_clause_trace_node(plan, 10, "    UPPER(c) AS X") is None


def test_get_clause_trace_node_with_a_differently_laid_out_from_clause():
    # the sql of the plan has the uuid comments of the FROM subquery removed, which may leave
    # other line breaks in it; the parts outside it are the same
    nodes = [_trace_node(1), _trace_node(2), _trace_node(3)]
    plan_sql = _FLATTENED_SQL.replace(
        "FROM (\n    SELECT 1\n)", "FROM (\n\n    SELECT 1\n\n)"
    )
    plan = _flattened_plan(nodes, plan_sql=plan_sql)
    assert _get_clause_trace_node(plan, 4, '    ("A" > 0)') is nodes[2]
    # Parse the plan's cached layout directly, without requiring matching prefixes/suffixes.
    plan = _flattened_plan(nodes, plan_sql=_FLATTENED_SQL.replace('"C"', '"D"'))
    assert _get_clause_trace_node(plan, 10, '    UPPER(b, a) AS "D"') is nodes[1]
    # Missing statement SQL must not trigger SQL generation or hide cached plan SQL.
    plan = _flattened_plan(nodes)
    plan.source_plan._sql_query = None
    assert _get_clause_trace_node(plan, 10, '    UPPER(b, a) AS "C"') is nodes[1]
    # not a SELECT statement
    plan.source_plan = mock.MagicMock()
    assert _get_clause_trace_node(plan, 10, '    UPPER(b, a) AS "C"') is None


@pytest.mark.parametrize("multiline", [False, True])
@pytest.mark.parametrize("missing_cache", ["none", "absent"])
def test_get_clause_trace_node_uses_plan_without_statement_cache(
    multiline, missing_cache
):
    nodes = [_trace_node(line) for line in range(1, 4)]
    separator = "\n" if multiline else " "
    sql = separator.join(
        [" SELECT bad_projection", "FROM t", "WHERE bad_filter", "ORDER BY bad_sort"]
    )
    statement = _cached_statement(None, nodes[:1], nodes[1:2], nodes[2:])
    if missing_cache == "absent":
        del statement._sql_query
    before = dict(statement.__dict__)
    plan = _plan(nodes, sql=sql)
    plan.source_plan = statement
    spans, _, _ = _select_clause_spans(statement, sql)
    assert len(spans) == 3
    for text, node in zip(["bad_projection", "bad_filter", "bad_sort"], nodes):
        line = next(line for line in sql.lstrip().split("\n") if text in line)
        assert _get_clause_trace_node(plan, line.index(text), line) is node
    assert statement.__dict__ == before


@pytest.mark.parametrize("clause", ["projection", "where", "order_by"])
def test_get_clause_trace_node_uses_commented_cache_with_compiled_with(clause):
    nodes = [_trace_node(line) for line in range(1, 4)]
    uuid_comment = "-- 12345678-1234-1234-1234-123456789abc"
    body = (
        "SELECT\n bad_projection\nFROM CTE_1\nWHERE\n bad_filter\nORDER BY\n bad_sort"
    )
    compiled = "WITH CTE_1 AS (SELECT a, b FROM t)\n" + body
    statement = _cached_statement(None, nodes[:1], nodes[1:2], nodes[2:])
    statement._commented_sql = body.replace(
        "CTE_1", f"(\n{uuid_comment}\nSELECT a, b FROM t\n{uuid_comment}\n)"
    )
    before = dict(statement.__dict__)
    plan = _plan_with_query(
        compiled, [QueryLineInterval(0, compiled.count("\n"), "top")]
    )
    plan.source_plan = statement
    plan.df_trace_nodes = nodes
    index = ["projection", "where", "order_by"].index(clause)
    text = ["bad_projection", "bad_filter", "bad_sort"][index]
    line_number = compiled.split("\n").index(" " + text)
    executed_line = compiled.split("\n")[line_number]
    assert _get_clause_trace_node(plan, 1, executed_line) is nodes[index]
    error = f"SQL compilation error: error line {line_number + 1} at position 1\ninvalid identifier"
    assert get_python_source_from_sql_error(plan, error, compiled) == (
        f'\nDataFrame operation that produced the failing SQL:\n  File "f.py", line {index + 1}\n'
    )
    assert statement._sql_query is None
    assert statement.__dict__ == before


@pytest.mark.parametrize("layout", ["duplicate", "from", "conflict", "unknown"])
def test_commented_cache_ambiguous_layout_keeps_broader_mapping(layout):
    first, second = _trace_node(1), _trace_node(2)
    sql = "SELECT\n bad\nFROM t\nORDER BY good"
    uuid_comment = "-- 12345678-1234-1234-1234-123456789abc"
    layouts = {
        "duplicate": "SELECT\n bad\nFROM t\nORDER BY\n bad",
        "from": "SELECT good\nFROM (SELECT\n bad\nFROM t)\nORDER BY good",
        "conflict": "SELECT good\nFROM t\nORDER BY\n bad",
        "unknown": "SELECT good\nFROM t\nORDER BY\n bad",
    }
    statement = _cached_statement(None, [first], [], [second])
    statement._commented_sql = layouts[layout].replace(
        "FROM t", f"FROM t {uuid_comment}"
    )
    if layout == "duplicate":
        # Duplicate matching lines are ambiguous even when their owners agree.
        statement._order_by_nodes = (statement.order_by, [first])
    elif layout == "unknown":
        statement._order_by_nodes = (statement.order_by, [None])
    before = dict(statement.__dict__)
    plan = _plan_with_query(sql, [QueryLineInterval(0, 4, "top")])
    plan.source_plan = statement
    plan.df_trace_nodes = [first, second]
    assert _get_clause_trace_node(plan, 1, " bad") is None
    message = get_python_source_from_sql_error(
        plan,
        "SQL compilation error: error line 2 at position 1\ninvalid identifier",
        sql,
    )
    # Exact executed-query coordinates disambiguate the plan layout; unrelated
    # cache layouts are only consulted when those coordinates are unavailable.
    assert re.findall(r'File "f\.py", line (\d+)', message) == ["1"]
    assert statement.__dict__ == before


def test_get_python_source_from_sql_error_reports_inherited_lifted_sort():
    source, sort, select = (_trace_node(line) for line in range(1, 4))
    sql = 'SELECT\n ("A" + 1) AS "A"\nFROM (\n SELECT "A" FROM t\n)\nORDER BY\n "A" ASC NULLS FIRST'
    child = _plan([source, sort], sql='SELECT "A" FROM t')
    plan = _plan_with_query(sql, [QueryLineInterval(0, 6, "top")])
    plan.children_plan_nodes = [child]
    plan.df_trace_nodes = [source, sort, select]
    plan.source_plan = _cached_statement(sql, [select], [], [sort])
    assert _get_own_trace_nodes(plan) == [select]
    assert _get_clause_trace_node(plan, 1, sql.split("\n")[-1]) is sort
    message = get_python_source_from_sql_error(
        plan,
        "SQL compilation error: error line 7 at position 1\ninvalid identifier",
        sql,
    )
    assert message == (
        '\nDataFrame operation that produced the failing SQL:\n  File "f.py", line 2\n'
    )


def test_get_clause_trace_node_uses_nested_singleline_statement_cache():
    first, second = _trace_node(1), _trace_node(2)
    statement_sql = " SELECT bad FROM (SELECT 1) WHERE predicate"
    plan_sql = statement_sql.replace("(SELECT 1)", "(\nSELECT 1\n)")
    statement = _cached_statement(statement_sql, [first], [second])
    plan = _plan([first, second], sql=plan_sql)
    plan.source_plan = statement
    for text, owner in [("bad", first), ("predicate", second)]:
        assert (
            _get_clause_trace_node(plan, statement_sql.index(text), statement_sql)
            is owner
        )
    statement._sql_query = None
    assert (
        _get_clause_trace_node(plan, statement_sql.index("bad"), statement_sql) is None
    )


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "other_layout", ["agree", "conflict", "from", "duplicate", "unknown", "malformed"]
)
def test_get_clause_trace_node_requires_unambiguous_agreeing_layouts(
    reverse, other_layout
):
    first, second = _trace_node(1), _trace_node(2)
    sql = "SELECT\n bad\nFROM t\nORDER BY good"
    alternatives = {
        "agree": "SELECT\n bad\nFROM (SELECT 1)\nORDER BY good",
        "conflict": "SELECT good\nFROM t\nORDER BY\n bad",
        "from": "SELECT good\nFROM (SELECT\n bad\nFROM t)\nORDER BY good",
        "duplicate": "SELECT\n bad\nFROM t\nORDER BY\n bad",
        "unknown": "SELECT good\nFROM t\nORDER BY good -- comment\n bad",
        "malformed": "SELECT\n bad\nFROM t\nORDER good",
    }
    plan_sql, statement_sql = sql, alternatives[other_layout]
    if reverse:
        plan_sql, statement_sql = statement_sql, plan_sql
    statement = _cached_statement(statement_sql, [first], [], [second])
    if other_layout == "duplicate":
        # Repeated matching lines are ambiguous even if both have the same owner.
        statement._order_by_nodes = (statement.order_by, [first])
    if other_layout == "unknown":
        statement._order_by_nodes = (statement.order_by, [None])
    plan = _plan([first, second], sql=plan_sql)
    plan.source_plan = statement
    assert _get_clause_trace_node(plan, 1, " bad") is (
        first if other_layout == "agree" else None
    )


@pytest.mark.parametrize("statement_cached", [False, True])
def test_get_python_source_from_sql_error_flattened_statement(statement_cached):
    nodes = [_trace_node(1), _trace_node(2), _trace_node(3)]
    plan = _flattened_plan(nodes)
    if not statement_cached:
        plan.source_plan._sql_query = None
    message = "SQL compilation error: error line 3 at position 10\ntoo many arguments"
    with mock.patch(
        "snowflake.snowpark._internal.utils._get_plan_from_sql_coordinates",
        side_effect=lambda *args: (plan, plan.df_trace_nodes, 2, 10),
    ):
        assert get_python_source_from_sql_error(plan, message, _FLATTENED_SQL) == (
            '\nDataFrame operation that produced the failing SQL:\n  File "f.py", line 2\n'
        )
        # the operation is not one of the plan's: all of them are reported
        plan.df_trace_nodes = [nodes[0], nodes[2]]
        broader = get_python_source_from_sql_error(plan, message, _FLATTENED_SQL)
        assert re.findall(r'File "f\.py", line (\d+)', broader) == ["1", "3"]
        # A schema coordinate outside its query must not use execution intervals.
        plan.df_trace_nodes = list(nodes)
        plan.schema_query = "SELECT 0"
        # These coordinates are outside this schema query.
        assert get_python_source_from_sql_error(plan, message, "SELECT 0") == ""


def test_resolve_error_line_maps_a_query_before_the_last_through_its_own_intervals():
    # e.g. session.sql(<non-select>): the statement runs before the RESULT_SCAN query
    owner = _plan_with_query("SELECT 1", [QueryLineInterval(0, 0, "owner")], "owner")
    top = _plan_with_query("SELECT *\nFROM x", [QueryLineInterval(0, 1, "top")])
    top.children_plan_nodes = [owner]
    pre_action_sql = "CREATE TEMP TABLE t AS\nSELECT\nbad"
    pre_action = Query(
        pre_action_sql, query_line_intervals=[QueryLineInterval(0, 2, "owner")]
    )
    last = Query("SELECT *\nFROM x")
    top._last_execution_queries = {PlanQueryType.QUERIES: [pre_action, last]}
    # line 2 only exists in the pre-action
    assert _resolve_error_line(top, 2, 0, pre_action_sql) == (
        owner,
        None,
        0,
        False,
        None,
        False,
    )
    # the owner of the line is not part of the plan (e.g. large query breakdown)
    pre_action.query_line_intervals = [QueryLineInterval(0, 2, "not_in_plan")]
    assert _resolve_error_line(top, 2, 0, pre_action_sql) is None
    # the last compiled query is never mapped through its own intervals
    top._last_execution_queries = {PlanQueryType.QUERIES: [last, pre_action]}
    assert _resolve_error_line(top, 2, 0, pre_action_sql) is None


def _plan_node(uuid, children=(), df_trace_nodes=None, wrapped_plan=None):
    # Strings stand in for the df trace nodes.
    return types.SimpleNamespace(
        uuid=uuid,
        children_plan_nodes=list(children),
        df_trace_nodes=df_trace_nodes,
        _snowflake_plan=wrapped_plan,
    )


def _pre_query(*intervals):
    query = Query("pre-action")
    query.query_line_intervals = [QueryLineInterval(*i) for i in intervals]
    return query


@pytest.mark.parametrize(
    "line_number, owner_uuid, expected_uuid, expected_trace_nodes",
    [
        # owned by the top-level plan itself
        (0, "top", "top", ["sql", "filter"]),
        # owned by a node several levels down that has its own trace nodes
        (0, "leaf", "leaf", ["leaf"]),
        # owned by a node without trace nodes: inherits the closest ancestor's
        (0, "middle_no_nodes", "middle_no_nodes", ["sql", "filter"]),
        # owned by the snowflake plan wrapped by a selectable (large local relation)
        (0, "wrapped", "wrapper", ["sql", "filter"]),
        # owner not in the tree (e.g. a large query breakdown partition)
        (0, "not_in_tree", None, None),
        # line not in the query's intervals
        (5, "top", None, None),
    ],
)
def test_get_plan_from_pre_query_line_number(
    line_number, owner_uuid, expected_uuid, expected_trace_nodes
):
    leaf = _plan_node("leaf", df_trace_nodes=["leaf"])
    middle_no_nodes = _plan_node("middle_no_nodes", children=[leaf])
    wrapper = _plan_node("wrapper", wrapped_plan=_plan_node("wrapped"))
    top = _plan_node(
        "top", children=[middle_no_nodes, wrapper], df_trace_nodes=["sql", "filter"]
    )
    result = get_plan_from_pre_query_line_number(
        top, _pre_query((0, 3, owner_uuid)), line_number
    )
    if expected_uuid is None:
        assert result is None
    else:
        owner, trace_nodes = result
        assert owner.uuid == expected_uuid
        assert trace_nodes == expected_trace_nodes


@pytest.mark.parametrize("wrapped_owner", [False, True])
@pytest.mark.parametrize("selectable_has_nodes", [False, True])
@pytest.mark.parametrize("converted_nodes", [None, [], [_trace_node(33)]])
def test_pre_query_selectable_conversion_preserves_effective_nodes(
    wrapped_owner, selectable_has_nodes, converted_nodes
):
    from snowflake.snowpark._internal.analyzer.select_statement import Selectable

    converted = _plan_with_query("SELECT 1", [], uuid="converted")
    converted.df_trace_nodes = converted_nodes
    selectable = mock.Mock(spec=Selectable)
    selectable.uuid = "selectable"
    selectable.df_trace_nodes = [_trace_node(22)] if selectable_has_nodes else None
    selectable._snowflake_plan = converted if wrapped_owner else None
    selectable.children_plan_nodes = []
    selectable.get_snowflake_plan.return_value = converted
    top = _plan_with_query("SELECT 1", [])
    top.df_trace_nodes = [_trace_node(11)]
    top.children_plan_nodes = [selectable]
    query = _pre_query((0, 0, converted.uuid if wrapped_owner else selectable.uuid))
    top._last_execution_queries = {PlanQueryType.QUERIES: [query, top.queries[-1]]}
    expected = converted_nodes or selectable.df_trace_nodes or top.df_trace_nodes
    before = _pre_query_trace_snapshot([top, selectable, converted])

    owner, trace_nodes = get_plan_from_pre_query_line_number(top, query, 0)
    assert owner is converted
    assert trace_nodes is expected
    selectable.get_snowflake_plan.assert_called_once_with(skip_schema_query=False)
    assert _resolve_error_line(top, 0, 0, query.sql) == (
        converted,
        None,
        0,
        False,
        expected,
        False,
    )
    assert get_python_source_from_sql_error(
        top, "SQL compilation error: error line 1 at position 0", query.sql
    ) == (
        "\nDataFrame operation that produced the failing SQL:\n"
        f'  File "f.py", line {expected[0].src.start_line}\n'
    )
    assert _pre_query_trace_snapshot([top, selectable, converted]) == before


@pytest.mark.parametrize("nodes", [None, []])
def test_pre_query_owner_without_provenance(nodes):
    owner = _plan_with_query("SELECT 1", [], uuid="owner")
    owner.df_trace_nodes = nodes
    top = _plan_with_query("SELECT 1", [])
    top.children_plan_nodes = [owner]
    query = _pre_query((0, 0, owner.uuid))
    top._last_execution_queries = {PlanQueryType.QUERIES: [query, top.queries[-1]]}
    assert get_plan_from_pre_query_line_number(top, query, 0) == (owner, None)
    assert _resolve_error_line(top, 0, 0, query.sql) == (
        owner,
        None,
        0,
        False,
        None,
        False,
    )
    assert (
        get_python_source_from_sql_error(
            top, "SQL compilation error: error line 1 at position 0", query.sql
        )
        == ""
    )
    assert owner.df_trace_nodes is nodes


@pytest.mark.parametrize("intervals", [[], [(0, 0, "not_found")]])
def test_pre_query_unmapped_cyclic_plan(intervals):
    top = _plan_node("top", df_trace_nodes=[_trace_node(11)])
    child = _plan_node("child", children=[top])
    top.children_plan_nodes = [child]
    before = _pre_query_trace_snapshot([top, child])
    assert get_plan_from_pre_query_line_number(top, _pre_query(*intervals), 0) is None
    assert _pre_query_trace_snapshot([top, child]) == before


def test_pre_query_inherited_nodes_survive_own_only_fallback():
    child = _plan_with_query("SELECT 1", [], uuid="child")
    child.df_trace_nodes = [_trace_node(11)]
    owner = _plan_with_query("SELECT 1", [], uuid="owner")
    owner.children_plan_nodes = [child]
    top = _plan_with_query("SELECT 1", [])
    top.df_trace_nodes = child.df_trace_nodes
    top.children_plan_nodes = [owner]
    query = _pre_query((0, 0, owner.uuid))
    top._last_execution_queries = {PlanQueryType.QUERIES: [query, top.queries[-1]]}
    before = _pre_query_trace_snapshot([top, owner, child])
    assert (
        get_python_source_from_sql_error(
            top, "SQL compilation error: error line 1 at position 0", query.sql
        )
        == '\nDataFrame operation that produced the failing SQL:\n  File "f.py", line 11\n'
    )
    assert _pre_query_trace_snapshot([top, owner, child]) == before


@pytest.fixture(params=["none", "empty", "own"])
def shared_pre_query_plans(request):
    owner = _plan_with_query("SELECT 1", [], uuid="shared")
    owner.df_trace_nodes = {
        "none": None,
        "empty": [],
        "own": [_trace_node(33)],
    }[request.param]
    pre_query = Query(
        "CREATE TEMP TABLE t AS\nSELECT\nbad",
        query_line_intervals=[QueryLineInterval(0, 2, owner.uuid)],
    )
    parents = []
    plans = [owner]
    for line in (11, 22):
        middle = _plan_with_query("SELECT 1", [], uuid=f"middle-{line}")
        middle.df_trace_nodes = [_trace_node(line)]
        middle.children_plan_nodes = [owner]
        unvisited = _plan_with_query("SELECT 1", [], uuid=f"unvisited-{line}")
        unvisited.df_trace_nodes = None if line == 11 else []
        parent = _plan_with_query("SELECT 1", [], uuid=f"parent-{line}")
        parent.df_trace_nodes = [_trace_node(line + 100)]
        # The stack visits middle first; the other branch must remain untouched too.
        parent.children_plan_nodes = [unvisited, middle]
        parent._last_execution_queries = {
            PlanQueryType.QUERIES: [pre_query, parent.queries[-1]]
        }
        parents.append(parent)
        plans.extend([parent, middle, unvisited])
    return owner, parents, pre_query, plans


def _pre_query_trace_snapshot(plans):
    # TraceNode.__deepcopy__ returns self, so snapshot its fields explicitly.
    return [
        (
            id(plan.df_trace_nodes),
            [
                (
                    id(node),
                    node.src,
                    id(node.parents),
                    tuple(node.parents),
                    node.kind,
                    node.node_id,
                    node.trace_call_id,
                )
                for node in plan.df_trace_nodes or []
            ],
        )
        for plan in plans
    ]


def _run_shared_pre_query_lookups(parents, lookup, order):
    if order == "concurrent":
        from threading import Barrier

        barrier = Barrier(2)

        def run(parent):
            results = []
            for _ in range(10):
                barrier.wait(timeout=10)
                results.append((parent, lookup(parent)))
            return results

        # Assert only after both workers finish, so a failure cannot strand a barrier.
        with ThreadPoolExecutor(max_workers=2) as executor:
            return [result for batch in executor.map(run, parents) for result in batch]
    ordered = parents if order == "a-b" else parents[::-1]
    return [(parent, lookup(parent)) for parent in ordered * 3]


@pytest.mark.parametrize("order", ["a-b", "b-a", "concurrent"])
def test_pre_query_lookup_preserves_shared_provenance(shared_pre_query_plans, order):
    owner, parents, pre_query, plans = shared_pre_query_plans
    before = _pre_query_trace_snapshot(plans)
    expected_nodes = {
        id(parent): owner.df_trace_nodes
        or parent.children_plan_nodes[-1].df_trace_nodes
        for parent in parents
    }
    results = _run_shared_pre_query_lookups(
        parents,
        lambda parent: get_plan_from_pre_query_line_number(parent, pre_query, 2),
        order,
    )
    # Check the actual mutation before checking the planned tuple return contract.
    assert _pre_query_trace_snapshot(plans) == before
    for parent, result in results:
        assert result is not None
        resolved_owner, trace_nodes = result
        assert resolved_owner is owner
        assert trace_nodes is expected_nodes[id(parent)]


@pytest.mark.parametrize("order", ["a-b", "b-a", "concurrent"])
def test_pre_query_error_source_preserves_shared_provenance(
    shared_pre_query_plans, order
):
    owner, parents, pre_query, plans = shared_pre_query_plans
    before = _pre_query_trace_snapshot(plans)
    expected_lines = {
        id(parent): (
            owner.df_trace_nodes or parent.children_plan_nodes[-1].df_trace_nodes
        )[0].src.start_line
        for parent in parents
    }
    results = _run_shared_pre_query_lookups(
        parents,
        lambda parent: get_python_source_from_sql_error(
            parent,
            "SQL compilation error: error line 3 at position 0\ninvalid identifier 'BAD'",
            pre_query.sql,
        ),
        order,
    )
    for parent, message in results:
        expected = expected_lines[id(parent)]
        assert message == (
            f'\nDataFrame operation that produced the failing SQL:\n  File "f.py", line {expected}\n'
        )
        for other in {11, 22, 33, 111, 122} - {expected}:
            assert f'File "f.py", line {other}\n' not in message
    assert _pre_query_trace_snapshot(plans) == before


def _line_less_error(message="Invalid identifier TYPE", errno=2004):
    from snowflake.connector.errors import ProgrammingError

    return ProgrammingError(msg=f"SQL compilation error:\n{message}", errno=errno)


def _fake_plan(line, children=(), sql=None, queries=None, inherit=True):
    """A plan whose own operation is at ``line`` (no own operation if None); it inherits the
    trace nodes of its children like a real plan, unless ``inherit`` is False."""
    trace_nodes = []
    if inherit:
        for child in children:
            trace_nodes.extend(child.df_trace_nodes)
    if line is not None:
        trace_nodes.append(TraceNode(SrcPosition("f.py", line, 0, line, 0)))
    return types.SimpleNamespace(
        children_plan_nodes=list(children),
        df_trace_nodes=trace_nodes,
        queries=queries or [Query(sql or f"select {line}")],
        post_actions=[],
        _last_execution_queries=None,
        schema_query=None,
    )


def _line_less_context(top, failing_sql, other_error_sql=()):
    describes = []

    def describe(sql, params):
        describes.append(sql)
        if sql in other_error_sql:
            raise _line_less_error("Object 'T' does not exist or not authorized.", 2003)
        if sql in failing_sql:
            raise _line_less_error()

    top.session = types.SimpleNamespace(_get_result_attributes=describe)
    return (
        get_line_less_error_context(top, _line_less_error(), top.queries[-1].sql),
        describes,
    )


def test_line_less_error_reports_the_failing_child():
    source = _fake_plan(1, sql="source")
    join = _fake_plan(2, [source], sql="join")
    top = _fake_plan(3, [join], sql="top")
    context, describes = _line_less_context(top, {"join", "top"})
    assert (
        context
        == '\nDataFrame operation that produced the failing SQL:\n  File "f.py", line 2\n'
    )
    assert describes == ["join", "source"]


def test_line_less_error_reports_the_top_plan():
    left, right = _fake_plan(1, sql="left"), _fake_plan(2, sql="right")
    top = _fake_plan(3, [left, right], sql="top")
    context, _ = _line_less_context(top, {"top"})
    assert (
        context
        == '\nDataFrame operation that produced the failing SQL:\n  File "f.py", line 3\n'
    )


def test_line_less_error_reports_every_failing_branch():
    left = _fake_plan(1, [_fake_plan(None, sql="l0")], sql="left")
    right = _fake_plan(2, [_fake_plan(None, sql="r0")], sql="right")
    top = _fake_plan(3, [left, right], sql="top")
    context, _ = _line_less_context(top, {"left", "right", "top"})
    assert 'File "f.py", line 1' in context and 'File "f.py", line 2' in context
    assert 'File "f.py", line 3' not in context


@pytest.mark.parametrize("call_id", [None, 122, 123])
def test_line_less_error_wrapper_without_operation_uses_its_parent(call_id):
    # An empty trace is internal only with provenance from the owning public call.
    source = _fake_plan(1, sql="source")
    wrapper = _fake_plan(None, [source], sql="wrapper", inherit=False)
    top = _fake_plan(2, [wrapper], sql="top", inherit=False)
    top.df_trace_nodes[-1].trace_call_id = 123
    wrapper._df_trace_call_id = call_id
    context, _ = _line_less_context(top, {"wrapper", "top"})
    assert context == (
        '\nDataFrame operation that produced the failing SQL:\n  File "f.py", line 2\n'
        if call_id == 123
        else ""
    )


@pytest.mark.parametrize(
    "child",
    [
        # another error
        _fake_plan(1, sql="other"),
        # needs queries that run before it
        _fake_plan(
            1,
            queries=[
                types.SimpleNamespace(sql="create temp table"),
                types.SimpleNamespace(sql="child"),
            ],
        ),
        # refers to an object created at execution time
        _fake_plan(1, sql="select * from temp_name_placeholder_abc"),
    ],
    ids=["other_error", "pre_queries", "placeholder"],
)
def test_line_less_error_not_verified(child):
    top = _fake_plan(2, [child], sql="top")
    context, _ = _line_less_context(top, {"top"}, other_error_sql={"other"})
    assert context == ""


def test_line_less_error_plan_without_own_operation():
    # the plan only re-wraps its child: the operation that generated its SQL is unknown
    child = _fake_plan(1, sql="child")
    rewrap = _fake_plan(None, [child], sql="rewrap")
    top = _fake_plan(None, [rewrap], sql="top")
    context, _ = _line_less_context(top, {"rewrap", "top"})
    assert context == ""


def test_line_less_error_describe_limit(monkeypatch):
    monkeypatch.setattr(debug_utils, "_MAX_LINE_LESS_ERROR_DESCRIBES", 1)
    top = _fake_plan(3, [_fake_plan(1, sql="a"), _fake_plan(2, sql="b")], sql="top")
    context, describes = _line_less_context(top, {"top"})
    assert context == ""
    assert describes == ["a"]


@pytest.fixture(autouse=True)
def reset_development_features(monkeypatch):
    for flag in (
        "_debug_eager_schema_validation",
        "_enable_dataframe_trace_on_error",
        "_enable_trace_sql_errors_to_dataframe",
    ):
        monkeypatch.setattr(context, flag, False)


@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("raises", [False, True])
def test_development_feature_fixture_restores_globals(monkeypatch, enabled, raises):
    flags = (
        "_debug_eager_schema_validation",
        "_enable_dataframe_trace_on_error",
        "_enable_trace_sql_errors_to_dataframe",
    )
    for flag in flags:
        monkeypatch.setattr(context, flag, enabled)
    try:
        with monkeypatch.context() as scoped:
            reset_development_features.__wrapped__(scoped)
            assert not any(getattr(context, flag) for flag in flags)
            configure_development_features(enable_trace_sql_errors_to_dataframe=True)
            if raises:
                raise RuntimeError("test failure")
    except RuntimeError:
        assert raises
    assert all(getattr(context, flag) == enabled for flag in flags)


@pytest.mark.parametrize("eager", [False, True])
@pytest.mark.parametrize("dataframe_trace", [False, True])
@pytest.mark.parametrize("sql_trace", [False, True])
@pytest.mark.parametrize("fail", [False, True])
def test_development_feature_fixture_restores_flags(
    monkeypatch, eager, dataframe_trace, sql_trace, fail
):
    original = {
        "_debug_eager_schema_validation": eager,
        "_enable_dataframe_trace_on_error": dataframe_trace,
        "_enable_trace_sql_errors_to_dataframe": sql_trace,
    }
    for flag, value in original.items():
        monkeypatch.setattr(snowpark_context, flag, value)

    def run_test():
        with monkeypatch.context() as scoped_patch:
            reset_development_features.__wrapped__(scoped_patch)
            assert not any(getattr(snowpark_context, flag) for flag in original)
            configure_development_features(
                enable_eager_schema_validation=True,
                enable_dataframe_trace_on_error=True,
                enable_trace_sql_errors_to_dataframe=True,
            )
            if fail:
                raise RuntimeError("test body failed")

    if fail:
        with pytest.raises(RuntimeError, match="test body failed"):
            run_test()
    else:
        run_test()
    assert {flag: getattr(snowpark_context, flag) for flag in original} == original


@pytest.mark.parametrize("eager", [False, True])
@pytest.mark.parametrize("lineage", [False, True])
@pytest.mark.parametrize("sql_trace", [False, True])
def test_development_features_fixture_restores_flags_after_failure(
    monkeypatch, eager, lineage, sql_trace
):
    flags = (
        "_debug_eager_schema_validation",
        "_enable_dataframe_trace_on_error",
        "_enable_trace_sql_errors_to_dataframe",
    )
    initial = (eager, lineage, sql_trace)
    for flag, value in zip(flags, initial):
        monkeypatch.setattr(context, flag, value)
    with pytest.raises(RuntimeError, match="test failure"):
        with monkeypatch.context() as scoped:
            reset_development_features.__wrapped__(scoped)
            assert not any(getattr(context, flag) for flag in flags)
            configure_development_features(
                enable_eager_schema_validation=True,
                enable_dataframe_trace_on_error=True,
                enable_trace_sql_errors_to_dataframe=True,
            )
            raise RuntimeError("test failure")
    assert tuple(getattr(context, flag) for flag in flags) == initial


@pytest.mark.parametrize("clone", [copy.copy, copy.deepcopy])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("simplifier", [False, True])
def test_plan_copy_preserves_child_intervals(
    offline_compiler_session, clone, cte, simplifier
):
    from snowflake.snowpark._internal.utils import get_plan_from_line_numbers

    session = offline_compiler_session
    session.sql_simplifier_enabled = simplifier
    session._enable_multiline_queries()
    child = session.sql("SELECT 1 AS A").filter(col("BAD") > 0)
    child._plan.df_trace_nodes = [_trace_node(10)]
    if child._select_statement is not None:
        child._select_statement.df_trace_nodes = child._plan.df_trace_nodes
    original = child.sort("A")._plan
    session._cte_optimization_enabled = cte
    intervals = list(original.queries[-1].query_line_intervals)
    copied = clone(original)
    assert original.queries[-1].query_line_intervals == intervals
    assert copied.queries[-1] is not original.queries[-1]
    assert copied.queries[-1].sql == original.queries[-1].sql
    assert copied.queries[-1].params == original.queries[-1].params
    assert len(copied.queries[-1].query_line_intervals) == len(intervals)
    sql = copied.queries[-1].sql
    line = sql.count("\n", 0, sql.index('"BAD"'))
    owner, trace_nodes = get_plan_from_line_numbers(copied, line)
    assert owner is not None
    assert trace_nodes[0].src.start_line == 10
    assert any(
        interval.uuid == copied.uuid
        for interval in copied.queries[-1].query_line_intervals
    )


@pytest.fixture
def line_less_session(mock_server_connection):
    from snowflake.snowpark import Session

    session = mock.create_autospec(Session)
    session._conn = mock_server_connection
    session._join_alias_fix = False
    session._cte_optimization_enabled = False
    session._query_compilation_stage_enabled = False
    session._collect_snowflake_plan_telemetry_at_critical_path = False
    session._last_canceled_id = 0
    session._generate_new_action_id.return_value = 1
    session._get_result_attributes = types.MethodType(
        Session._get_result_attributes, session
    )
    configure_development_features(enable_trace_sql_errors_to_dataframe=True)
    return session


@pytest.mark.parametrize("with_line_number", [False, True])
def test_sql_source_disabled_does_not_read_or_disclose_source(
    line_less_session, tmp_path, monkeypatch, with_line_number
):
    from snowflake.snowpark.exceptions import SnowparkSQLException

    source = tmp_path / "private_source.py"
    source.write_text('result = frame.select("private-literal")\n', encoding="utf-8")
    sql = "SELECT missing"
    plan = SnowflakePlan([Query(sql)], sql, session=line_less_session, expr_to_alias={})
    plan.queries[0].query_line_intervals = [QueryLineInterval(0, 0, plan.uuid)]
    plan.df_trace_nodes = [TraceNode(SrcPosition(str(source), 1, 0, 1, 40))]
    original = _line_less_error(
        "error line 1 at position 7\ntoo many arguments"
        if with_line_number
        else "too many arguments"
    )
    original.query = sql
    configure_development_features()
    read_source = mock.Mock(side_effect=AssertionError("Tracing is disabled"))
    monkeypatch.setattr(debug_utils.tokenize, "open", read_source)

    @SnowflakePlan.Decorator.wrap_exception
    def execute_plan(plan):
        raise original

    with pytest.raises(SnowparkSQLException) as exc:
        execute_plan(plan)
    read_source.assert_not_called()
    assert not exc.value.debug_context
    assert str(source) not in str(exc.value)
    assert "private-literal" not in str(exc.value)
    assert exc.value.conn_error is original
    line_less_session._conn._cursor._describe_internal.assert_not_called()


@pytest.mark.parametrize("with_line_number", [False, True])
@pytest.mark.parametrize("invalid_identifier", [False, True])
def test_sql_source_wrapper_preserves_error_and_real_traceback(
    line_less_session, tmp_path, with_line_number, invalid_identifier
):
    from snowflake.connector.errors import ProgrammingError
    from snowflake.snowpark.exceptions import SnowparkSQLException

    source = tmp_path / "related_source.py"
    source.write_text(
        "# source\n" * 41 + '    result = frame.select("missing")\n', encoding="utf-8"
    )
    sql = "SELECT missing"
    plan = SnowflakePlan([Query(sql)], sql, session=line_less_session, expr_to_alias={})
    plan.queries[0].query_line_intervals = [QueryLineInterval(0, 0, plan.uuid)]
    plan.df_trace_nodes = [TraceNode(SrcPosition(str(source), 42, 13, 42, 30))]
    # No children means there are no quoted identifiers to suggest. This exercises
    # the invalid-identifier fallback that previously discarded debug_context.
    assert plan.children_plan_nodes == []
    message = "SQL compilation error:\n"
    if with_line_number:
        message += "error line 1 at position 7\n"
    message += (
        "invalid identifier 'MISSING'" if invalid_identifier else "too many arguments"
    )
    original = ProgrammingError(
        msg=message, errno=904, sqlstate="42000", sfqid="original-id"
    )
    original.query = sql
    metadata = {
        name: getattr(original, name)
        for name in ("query", "msg", "raw_msg", "errno", "sqlstate", "sfqid", "args")
    }

    @SnowflakePlan.Decorator.wrap_exception
    def execute_plan(plan):
        raise original

    with pytest.raises(SnowparkSQLException) as exc:
        execute_plan(plan)

    error = exc.value
    assert error.conn_error is original
    assert error.message == original.msg
    assert error.raw_message == original.raw_msg
    assert error.query == sql
    assert error.sql_error_code == 904
    assert error.error_code == "1304"
    assert error.sfqid == "original-id"
    assert {name: getattr(original, name) for name in metadata} == metadata
    expected_block = (
        f'\nDataFrame operation that produced the failing SQL:\n  File "{source}", line 42\n'
        '    result = frame.select("missing")\n'
    )
    assert error.debug_context == "\n" + expected_block
    assert str(error).endswith(error.debug_context)
    frames = list(traceback.walk_tb(error.__traceback__))
    original_frames = list(traceback.walk_tb(original.__traceback__))
    # The wrapper retains the exact connector traceback frames after its raise site.
    assert frames[-len(original_frames) :] == original_frames
    assert frames[-1][0].f_code.co_name == "execute_plan"
    assert all(frame.f_code.co_filename != str(source) for frame, _ in frames)
    assert error.__cause__ is None and error.__suppress_context__
    rendered = "".join(
        traceback.format_exception(type(error), error, error.__traceback__)
    )
    assert rendered.count("Traceback (most recent call last):") == 1
    assert rendered.count("DataFrame operation that produced the failing SQL:") == 1
    assert rendered.index("in execute_plan") < rendered.index("SnowparkSQLException:")
    assert "--- Additional Debug Information ---" not in rendered
    assert rendered.index(original.msg) < rendered.index(expected_block)
    assert rendered.endswith(expected_block + "\n")


@pytest.mark.parametrize("child_fails", [False, True])
def test_line_less_error_describe_preserves_bindings(line_less_session, child_fails):
    child = _fake_plan(10, queries=[Query("select ? as ID", params=[7])])
    top = _fake_plan(20, [child], sql="top")
    top.session = line_less_session
    cursor = line_less_session._conn._cursor

    def describe(sql, params=None):
        assert sql == "select ? as ID"
        assert params == [7]
        if child_fails:
            raise _line_less_error()
        return []

    cursor._describe_internal.side_effect = describe
    context = get_line_less_error_context(top, _line_less_error(), "top")
    assert f'File "f.py", line {10 if child_fails else 20}' in context
    cursor._describe_internal.assert_called_once_with("select ? as ID", params=[7])


@pytest.mark.parametrize("matching_child_error", [False, True])
@pytest.mark.parametrize(
    "layout",
    [
        "main",
        "pre_action",
        "multiquery_main",
        "missing",
        "unknown",
        "schema",
        "compiled_pre_action",
        "compiled_main",
        "compiled_with",
        "compiled_unknown",
        "duplicate_pre_action",
        "duplicate_post_action",
        "post_action",
        "placeholder",
    ],
)
def test_line_less_error_wrapper_checks_failed_query(
    line_less_session, matching_child_error, layout
):
    from snowflake.snowpark.exceptions import SnowparkSQLException

    session = line_less_session
    server = session._conn
    source = SnowflakePlan([Query("source SQL")], "source schema", session=session)
    source.df_trace_nodes = [_trace_node(10)]
    top = SnowflakePlan([Query("final SQL")], "top schema", session=session)
    top.source_plan = types.SimpleNamespace(children=[source])
    top.df_trace_nodes = source.df_trace_nodes + [_trace_node(20)]
    queries = list(top.queries)
    post_actions = []
    executed_sql = "final SQL"
    if layout in ("pre_action", "multiquery_main", "duplicate_pre_action"):
        pre_sql = "final SQL" if layout == "duplicate_pre_action" else "pre-action SQL"
        top.queries.insert(0, Query(pre_sql))
        queries = list(top.queries)
        executed_sql = "final SQL" if layout == "multiquery_main" else pre_sql
    elif layout == "missing":
        executed_sql = None
    elif layout == "unknown":
        executed_sql = "unknown SQL"
    elif layout == "schema":
        executed_sql = top.schema_query
    elif layout in ("compiled_pre_action", "compiled_main"):
        queries.insert(0, Query("compiled pre-action SQL"))
        if layout == "compiled_pre_action":
            executed_sql = queries[0].sql
    elif layout == "compiled_with":
        queries = [Query("WITH c AS (source SQL) SELECT * FROM c")]
        executed_sql = queries[0].sql
    elif layout == "compiled_unknown":
        queries = [Query("unrelated compiled SQL")]
    elif layout in ("post_action", "duplicate_post_action"):
        post_actions = [
            Query(
                "final SQL" if layout == "duplicate_post_action" else "post-action SQL"
            )
        ]
        top.post_actions = post_actions
        executed_sql = post_actions[0].sql
    elif layout == "placeholder":
        top.queries = queries = [Query("select * from temp_name_placeholder_abc")]
        executed_sql = ' select * from "DB"."SC".SNOWPARK_TEMP_TABLE_123 \n'
    execution = {
        PlanQueryType.QUERIES: queries,
        PlanQueryType.POST_ACTIONS: post_actions,
    }
    error = _line_less_error()
    error.query = executed_sql

    def run_query(sql, *args, **kwargs):
        if layout == "multiquery_main" and sql == "pre-action SQL":
            return {"sfqid": "pre-action-id", "data": []}
        raise error

    server.run_query = mock.Mock(side_effect=run_query)
    server._cursor._describe_internal.return_value = []
    if matching_child_error:
        server._cursor._describe_internal.side_effect = _line_less_error()

    def execution_queries(plan):
        # Match the compiler cache populated by the actual property.
        plan._last_execution_queries = execution
        return execution

    with mock.patch.object(
        SnowflakePlan, "execution_queries", property(execution_queries)
    ):
        with pytest.raises(SnowparkSQLException) as exc:
            server.get_result_set(top)
    assert exc.value.query == executed_sql
    if layout in ("main", "placeholder"):
        assert (
            f'File "f.py", line {10 if matching_child_error else 20}'
            in exc.value.debug_context
        )
        server._cursor._describe_internal.assert_called_once_with(
            "source SQL", params=[]
        )
    else:
        assert not exc.value.debug_context
        server._cursor._describe_internal.assert_not_called()
    if layout in ("pre_action", "duplicate_pre_action", "compiled_pre_action"):
        assert server.run_query.call_count == 1
        assert server.run_query.call_args.args[0] == queries[0].sql


@pytest.mark.parametrize("describe_error_type", ["operational", "value"])
@pytest.mark.parametrize("trace_sql_errors", [False, True])
@pytest.mark.parametrize("trace_on_error", [False, True])
def test_line_less_error_wrapper_preserves_lineage_on_describe_failure(
    line_less_session, describe_error_type, trace_sql_errors, trace_on_error, caplog
):
    from snowflake.connector.errors import OperationalError
    from snowflake.snowpark._internal.analyzer import snowflake_plan
    from snowflake.snowpark.exceptions import SnowparkSQLException

    session = line_less_session
    configure_development_features(
        enable_trace_sql_errors_to_dataframe=trace_sql_errors,
        enable_dataframe_trace_on_error=trace_on_error,
    )
    child = SnowflakePlan([Query("select 1")], "select 1", session=session)
    child.df_trace_nodes = [_trace_node(10)]
    top = SnowflakePlan([Query("select 2")], "select 2", session=session)
    top.source_plan = types.SimpleNamespace(children=[child])
    top.df_trace_nodes = child.df_trace_nodes + [_trace_node(20)]
    original = _line_less_error()
    original.query = "select 2"
    original.sfqid = "original-query-id"
    original.sqlstate = "42000"
    original_metadata = {
        name: getattr(original, name)
        for name in ("query", "msg", "raw_msg", "errno", "sqlstate", "sfqid", "args")
    }
    describe_error = (
        OperationalError(msg="Connection timed out", errno=250003)
        if describe_error_type == "operational"
        else ValueError("diagnostic conversion failed")
    )
    cursor = session._conn._cursor
    cursor._describe_internal.side_effect = describe_error

    @SnowflakePlan.Decorator.wrap_exception
    def fail(plan):
        raise original

    with (
        mock.patch.object(
            snowflake_plan,
            "get_line_less_error_context",
            wraps=snowflake_plan.get_line_less_error_context,
        ) as line_less_context,
        mock.patch.object(
            snowflake_plan,
            "get_df_transform_trace_message",
            wraps=snowflake_plan.get_df_transform_trace_message,
        ) as lineage,
        caplog.at_level("DEBUG", logger=snowflake_plan.__name__),
        pytest.raises(SnowparkSQLException) as exc,
    ):
        fail(top)

    error = exc.value
    assert error.conn_error is original
    assert error.error_code == "1304"
    assert error.query == original_metadata["query"]
    assert error.message == original_metadata["msg"]
    assert error.raw_message == original_metadata["raw_msg"]
    assert error.sql_error_code == original_metadata["errno"]
    assert error.sfqid == original_metadata["sfqid"]
    for name, value in original_metadata.items():
        assert getattr(original, name) == value
    context = error.debug_context or ""
    assert (
        "Trace of the most recent dataframe operations" in context
    ) == trace_on_error
    assert "DataFrame operation that produced the failing SQL:" not in context
    assert str(describe_error) not in str(error)
    if trace_sql_errors:
        line_less_context.assert_called_once_with(top, original, original.query)
        cursor._describe_internal.assert_called_once_with("select 1", params=[])
        assert "Error when getting the debug context" in caplog.text
    else:
        line_less_context.assert_not_called()
        cursor._describe_internal.assert_not_called()
        assert "Error when getting the debug context" not in caplog.text
    if trace_on_error:
        lineage.assert_called_once_with(top.df_trace_nodes[-1])
    else:
        lineage.assert_not_called()


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("tracing", ["late", "gap", "continuous"])
@pytest.mark.parametrize("operation", ["union", "join"])
def test_line_less_error_real_plan_trace_ownership(
    mock_server_connection, simplifier, tracing, operation
):
    from snowflake.snowpark import Session
    from snowflake.snowpark._internal.analyzer import snowflake_plan
    from snowflake.snowpark.functions import col
    from snowflake.snowpark.exceptions import SnowparkSQLException

    server = mock_server_connection
    with Session(server) as session:
        session.sql_simplifier_enabled = simplifier
        session._cte_optimization_enabled = False
        session._ast_enabled = False
        configure_development_features(
            enable_trace_sql_errors_to_dataframe=tracing != "late",
            enable_dataframe_trace_on_error=tracing != "late",
        )
        left = session.create_dataframe([[1]], schema=["A"])
        right = session.create_dataframe([[1, 2]], schema=["A", "B"])
        if tracing == "gap":
            configure_development_features(
                enable_trace_sql_errors_to_dataframe=False,
                enable_dataframe_trace_on_error=False,
            )
        bad = left.union_all(right) if operation == "union" else left.join(right, "B")
        configure_development_features(
            enable_trace_sql_errors_to_dataframe=True,
            enable_dataframe_trace_on_error=True,
        )
        result = bad.filter(col("A") > 0)
        top = result._plan
        message = (
            "invalid number of result columns for set operator input branches"
            if operation == "union"
            else "Invalid identifier B"
        )
        original = _line_less_error(message)
        original.sfqid = "original-query-id"
        original.sqlstate = "42000"

        def fail_query(sql, *args, **kwargs):
            original.query = sql
            raise original

        def describe(sql, params=None):
            if ("UNION ALL" if operation == "union" else "JOIN") in sql:
                raise _line_less_error(message)
            return []

        cursor = server._cursor
        with (
            mock.patch.object(server, "run_query", side_effect=fail_query) as execute,
            mock.patch.object(
                cursor, "_describe_internal", side_effect=describe
            ) as probes,
            mock.patch.object(
                snowflake_plan,
                "get_line_less_error_context",
                wraps=snowflake_plan.get_line_less_error_context,
            ) as diagnostic,
            pytest.raises(SnowparkSQLException) as exc,
        ):
            result.collect()
        error = exc.value
        assert error.conn_error is original
        assert error.query == original.query == top.queries[-1].sql
        assert error.sfqid == original.sfqid == "original-query-id"
        assert error.sql_error_code == original.errno
        assert error.message == original.msg
        assert error.raw_message == original.raw_msg
        assert original.sqlstate == "42000"
        execute.assert_called_once()
        diagnostic.assert_called_once_with(top, original, original.query)
        assert top._last_execution_queries is not None
        assert 0 < probes.call_count <= debug_utils._MAX_LINE_LESS_ERROR_DESCRIBES
        context = error.debug_context
        assert "Trace of the most recent dataframe operations" in context
        assert 'bad.filter(col("A") > 0)' in context
        if tracing == "continuous":
            attribution = context.split(
                "Trace of the most recent dataframe operations"
            )[0]
            assert "DataFrame operation that produced the failing SQL:" in attribution
            assert (
                _format_source_location(bad._trace_node.src, traceback_style=True)
                in attribution
            )
            if operation != "union" or not simplifier:
                assert (
                    _format_source_location(
                        result._trace_node.src, traceback_style=True
                    )
                    not in attribution
                )
        else:
            assert bad._trace_node is None
            assert "DataFrame operation that produced the failing SQL:" not in context
        configure_development_features()


@pytest.mark.parametrize("copy_plan", [copy.copy, copy.deepcopy])
def test_line_less_error_trace_call_provenance_survives_wrapping_and_copying(
    mock_server_connection, copy_plan
):
    from snowflake.snowpark import Session
    from snowflake.snowpark._internal import df_trace
    from snowflake.snowpark._internal.analyzer.select_statement import (
        SelectSnowflakePlan,
    )
    from snowflake.snowpark._internal.utils import publicapi

    with Session(mock_server_connection) as session:
        session._ast_enabled = False
        configure_development_features(enable_trace_sql_errors_to_dataframe=True)
        traced = session.create_dataframe([[1]], schema=["A"])
        token = traced._trace_node.trace_call_id
        assert token is not None
        assert traced._plan._df_trace_call_id == token
        for plan in (traced._plan, traced._select_statement):
            assert copy_plan(plan)._df_trace_call_id == plan._df_trace_call_id

        configure_development_features(enable_trace_sql_errors_to_dataframe=False)
        # The public API wrapper can be active while the session does not trace.
        with mock.patch.object(df_trace, "tracing_flags_on", return_value=True):
            untraced = session.create_dataframe([[2]], schema=["A"])
        assert untraced._plan._df_trace_call_id is None
        configure_development_features(enable_trace_sql_errors_to_dataframe=True)

        @publicapi
        def rewrap():
            assert df_trace.current_trace_call() != token
            return SelectSnowflakePlan(untraced._plan, analyzer=session._analyzer)

        # Creating a wrapper now must not relabel an older untraced plan as internal.
        wrapped = rewrap()
        assert wrapped._df_trace_call_id is None
        assert copy_plan(wrapped)._df_trace_call_id is None
        copied_selectable = copy_plan(untraced._select_statement)
        assert copied_selectable.snowflake_plan._df_trace_call_id is None
        assert df_trace.current_trace_call() is None

        @publicapi
        def fail():
            assert df_trace.current_trace_call() is not None
            raise ValueError("test failure")

        with pytest.raises(ValueError, match="test failure"):
            fail()
        assert df_trace.current_trace_call() is None
        configure_development_features()


@pytest.mark.parametrize("executed_sql", [None, "", "unknown SQL"])
def test_line_less_error_without_execution_cache_requires_provenance(executed_sql):
    top = _fake_plan(1, sql="top")
    top.session = mock.Mock()
    assert get_line_less_error_context(top, _line_less_error(), executed_sql) == ""
    top.session._get_result_attributes.assert_not_called()


@pytest.mark.parametrize("main_result", ["same_error", "different_error", "success"])
@pytest.mark.parametrize("budget", [0, 1, 2])
def test_line_less_schema_error_verifies_main_query(
    line_less_session, monkeypatch, main_result, budget
):
    from snowflake.snowpark.exceptions import SnowparkSQLException

    monkeypatch.setattr(debug_utils, "_MAX_LINE_LESS_ERROR_DESCRIBES", budget)
    child = SnowflakePlan(
        [Query("child SQL")], "child schema", session=line_less_session
    )
    child.df_trace_nodes = [_trace_node(10)]
    top = SnowflakePlan(
        [Query("select ? as ID", params=[7])], "schema SQL", session=line_less_session
    )
    top.source_plan = types.SimpleNamespace(children=[child])
    top.df_trace_nodes = child.df_trace_nodes + [_trace_node(20)]
    error = _line_less_error()
    error.query = "schema SQL"

    @SnowflakePlan.Decorator.wrap_exception
    def fail_schema(plan):
        raise error

    def describe(sql, params):
        if sql == "select ? as ID":
            assert params == [7]
            if main_result == "same_error":
                raise _line_less_error()
            if main_result == "different_error":
                raise _line_less_error("different error")
        else:
            assert sql == "child SQL"
        return []

    cursor = line_less_session._conn._cursor
    cursor._describe_internal.side_effect = describe
    with pytest.raises(SnowparkSQLException) as exc:
        fail_schema(top)
    if main_result == "same_error" and budget == 2:
        assert 'File "f.py", line 20' in exc.value.debug_context
        assert 'File "f.py", line 10' not in exc.value.debug_context
    else:
        assert not exc.value.debug_context
    expected_describes = min(budget, 2 if main_result == "same_error" else 1)
    assert cursor._describe_internal.call_count == expected_describes


@pytest.mark.parametrize("child_count", [32, 33])
def test_line_less_error_describe_budget_and_listeners(line_less_session, child_count):
    from snowflake.snowpark.query_history import QueryHistory

    session = line_less_session
    server = session._conn
    included = QueryHistory(session, include_describe=True, include_error=True)
    excluded = QueryHistory(session, include_describe=False, include_error=True)
    server.add_query_listener(included)
    server.add_query_listener(excluded)
    server._cursor._describe_internal.return_value = []
    top = _fake_plan(100, [_fake_plan(index + 1) for index in range(child_count)])
    top.session = session
    context = get_line_less_error_context(top, _line_less_error(), top.queries[0].sql)
    assert bool(context) == (child_count == 32)
    assert server._cursor._describe_internal.call_count == 32
    assert len(included.queries) == 32
    assert not excluded.queries
    included.queries.clear()
    server._cursor._describe_internal.side_effect = _line_less_error()
    top = _fake_plan(20, [_fake_plan(10)])
    top.session = session
    assert 'File "f.py", line 10' in get_line_less_error_context(
        top, _line_less_error(), top.queries[0].sql
    )
    # Failed describes do not notify listeners, even with include_error=True.
    assert not included.queries
    assert not excluded.queries


@pytest.mark.parametrize("kind", ["with_query", "plain", "cte_partition"])
def test_annotate_breakdown_query_copies_plan_owned_queries(kind):
    plan = mock.MagicMock()
    plan.referenced_ctes = [mock.MagicMock()] if kind == "cte_partition" else []
    interval = QueryLineInterval(0, 0, "uuid")
    last = Query("CREATE TABLE T AS SELECT 1")
    last.query_line_intervals = [interval]
    segments = None
    if kind == "with_query":
        segments = [CteSegment(0, 3, plan), CteSegment(3, 6, plan)]
        last.cte_segments = segments
    first = Query("SELECT 0")
    owned = [first, last]
    plan_queries = {PlanQueryType.QUERIES: owned}
    QueryGenerator._annotate_breakdown_query(plan, plan_queries)
    queries = plan_queries[PlanQueryType.QUERIES]
    assert queries is not owned and queries[0] is first and queries[1] is not last
    # The plan-owned objects are not changed.
    assert owned == [first, last] and last.query_line_intervals == [interval]
    assert last.cte_segments is segments
    if segments is not None:
        assert not any(segment.cached_only for segment in segments)
    annotated = queries[1]
    assert annotated.sql == last.sql
    if kind == "with_query":
        assert [
            (s.start, s.end, s.plan, s.cached_only) for s in annotated.cte_segments
        ] == [
            (0, 3, plan, True),
            (3, 6, plan, True),
        ]
        assert annotated.query_line_intervals == [interval]
    elif kind == "plain":
        assert [
            (s.start, s.end, s.plan, s.cached_only) for s in annotated.cte_segments
        ] == [(0, len(last.sql), plan, True)]
        assert annotated.query_line_intervals == [interval]
    else:
        assert annotated.cte_segments is None
        assert annotated.query_line_intervals == []
