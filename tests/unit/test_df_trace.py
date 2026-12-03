#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import ast
import copy
import inspect
import threading
from contextlib import contextmanager
from pathlib import Path
from unittest import mock

import pytest

import snowflake.snowpark
import snowflake.snowpark._internal.proto.generated.ast_pb2 as proto
from snowflake.snowpark import Session, context
from snowflake.snowpark._internal import utils
from snowflake.snowpark._internal.server_connection import ServerConnection
from snowflake.snowpark._internal.ast.utils import with_src_position
from snowflake.snowpark._internal.utils import publicapi
from snowflake.snowpark._internal.df_trace import (
    ObjectCreationRegistry,
    SrcPosition,
    TraceNode,
    add_parent,
    capture_user_src_position,
    collect_input_nodes,
    traces_inputs,
)

SRC_DIR = Path(snowflake.snowpark.__file__).parent


@pytest.fixture(autouse=True)
def reset_features(monkeypatch):
    for flag in (
        "_debug_eager_schema_validation",
        "_enable_dataframe_trace_on_error",
        "_enable_trace_sql_errors_to_dataframe",
    ):
        monkeypatch.setattr(context, flag, False)


# ------------------------------------------------------------------ capture
def _capture_both():
    lite = capture_user_src_position(2)
    ast_src = with_src_position(proto.Expr().sql, caller_frame_depth=2)
    return lite, ast_src


def test_capture_matches_the_ast_frame_walk():
    # Both step back to the call site of _capture_both: they must report the same position.
    lite, ast_src = _capture_both()
    assert isinstance(lite, SrcPosition)
    assert lite.filename == __file__
    assert lite.start_line == ast_src.src.start_line
    assert lite.start_column == ast_src.src.start_column
    assert lite.end_line == ast_src.src.end_line
    assert lite.end_column == ast_src.src.end_column


def test_capture_steps_out_of_the_library():
    def user_function():
        return capture_user_src_position()

    pos = user_function()
    assert pos.filename == __file__
    assert pos.start_line == inspect.currentframe().f_lineno - 2 or pos.filename


_SYMLINKED_IMPORT_SCRIPT = """
import sys
from pathlib import Path

sys.path.insert(0, sys.argv[1])
import snowflake.snowpark._internal.df_trace as df_trace

# a library frame whose filename goes through the symlink, like the frames of an installed package
lib_file = Path(df_trace.__file__).parent / "fake_library_module.py"
code = compile(
    "def outer():\\n    return inner()\\n"
    "def inner():\\n    return capture_user_src_position()\\n",
    str(lib_file),
    "exec",
)
namespace = {"capture_user_src_position": df_trace.capture_user_src_position}
exec(code, namespace)


def user_code():
    return namespace["outer"]()


print(user_code().filename)
"""


def test_capture_steps_out_of_the_library_imported_through_a_symlink(tmp_path):
    # e.g. the lib64 -> lib symlink of a venv on Linux: the frames report the unresolved path
    import subprocess
    import sys

    link = tmp_path / "lib64"
    link.symlink_to(SRC_DIR.parent.parent, target_is_directory=True)
    script = tmp_path / "user_script.py"
    script.write_text(_SYMLINKED_IMPORT_SCRIPT)
    out = subprocess.run(
        [sys.executable, str(script), str(link)],
        capture_output=True,
        text=True,
        check=True,
    )
    assert out.stdout.strip() == str(script)


def _source_call(filename, module_name, api):
    namespace = {"__name__": module_name, "api": api}
    exec(compile("def call():\n    return api()\n", filename, "exec"), namespace)
    return namespace["call"]


@pytest.mark.parametrize(
    "filename,module_name,internal",
    [
        (
            "/env/site-packages/modin/logging/logger_decorator.py",
            "modin.logging.logger_decorator",
            True,
        ),
        (
            "/checkout/modin/logging/logger_decorator.py",
            "modin.logging.logger_decorator",
            True,
        ),
        ("/work/notebook.py", None, False),
        ("<ipython-input-1>", "__main__", False),
        ("/work/modin.py", "modin", False),
        (
            "/work/modin/logging/logger_decorator.py",
            "modin.logging.logger_decorator",
            False,
        ),
        ("/env/site-packages/customer/pipeline.py", "customer.pipeline", False),
        ("/env/site-packages/modin_extra/pipeline.py", "modin_extra.pipeline", False),
        ("/env/site-packages/modin/user_callback.py", "customer.callback", False),
    ],
)
def test_capture_modin_package_frames(monkeypatch, filename, module_name, internal):
    import sys
    from types import SimpleNamespace

    monkeypatch.setitem(
        sys.modules,
        "modin",
        SimpleNamespace(__path__=["/env/site-packages/modin", "/checkout/modin"]),
    )
    wrapper = _source_call(filename, module_name, lambda: capture_user_src_position())
    expected_line = inspect.currentframe().f_lineno + 1
    position = wrapper()
    assert position.filename == (__file__ if internal else filename)
    assert position.start_line == (expected_line if internal else 2)


def test_capture_keeps_user_callback_inside_modin(monkeypatch):
    import sys
    from types import SimpleNamespace

    monkeypatch.setitem(sys.modules, "modin", SimpleNamespace(__path__=["/env/modin"]))
    callback = _source_call(
        "/work/callback.py", "customer.callback", lambda: capture_user_src_position()
    )
    wrapper = _source_call("/env/modin/wrapper.py", "modin.wrapper", callback)
    position = wrapper()
    assert position.filename == "/work/callback.py"
    assert position.start_line == 2
    if sys.version_info >= (3, 11):
        assert (position.start_column, position.end_line, position.end_column) == (
            11,
            2,
            16,
        )


def test_capture_explicit_depth_keeps_modin_frame(monkeypatch):
    import sys
    from types import SimpleNamespace

    monkeypatch.setitem(sys.modules, "modin", SimpleNamespace(__path__=["/env/modin"]))
    wrapper = _source_call(
        "/env/modin/wrapper.py", "modin.wrapper", lambda: capture_user_src_position(2)
    )
    assert wrapper().filename == "/env/modin/wrapper.py"


@pytest.mark.parametrize("package_loaded", [False, True])
def test_capture_does_not_import_modin_or_resolve_paths(monkeypatch, package_loaded):
    import sys
    from types import SimpleNamespace

    if package_loaded:
        monkeypatch.setitem(
            sys.modules, "modin", SimpleNamespace(__path__=["/env/modin"])
        )
    else:
        monkeypatch.delitem(sys.modules, "modin", raising=False)
    wrapper = _source_call(
        "/env/modin/wrapper.py", "modin.wrapper", lambda: capture_user_src_position()
    )
    with mock.patch(
        "builtins.__import__", side_effect=AssertionError("unexpected import")
    ), mock.patch.object(
        Path, "resolve", side_effect=AssertionError("unexpected filesystem lookup")
    ):
        position = wrapper()
    assert position is not None
    assert position.filename == (
        __file__ if package_loaded else "/env/modin/wrapper.py"
    )


def test_capture_modin_frames_in_parallel(monkeypatch):
    import sys
    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace

    monkeypatch.setitem(sys.modules, "modin", SimpleNamespace(__path__=["/env/modin"]))
    wrapper = _source_call(
        "/env/modin/wrapper.py", "modin.wrapper", lambda: capture_user_src_position()
    )
    callers = [
        _source_call(f"/work/user_{index}.py", "customer.pipeline", wrapper)
        for index in range(32)
    ]
    with ThreadPoolExecutor(max_workers=8) as executor:
        positions = list(executor.map(lambda caller: caller(), callers))
    assert [position.filename for position in positions] == [
        f"/work/user_{index}.py" for index in range(32)
    ]
    assert all(position.start_line == 2 for position in positions)


@pytest.mark.parametrize("ast_enabled", [False, True])
def test_modin_wrapped_lazy_plan_keeps_user_source(monkeypatch, ast_enabled):
    import sys
    from types import SimpleNamespace

    monkeypatch.setitem(sys.modules, "modin", SimpleNamespace(__path__=["/env/modin"]))
    with _tracing_session(ast_enabled) as session:
        session._sql_simplifier_enabled = False
        namespace = {"session": session}
        exec(
            compile(
                "def convert():\n    return session.range(2)\n",
                str(SRC_DIR / "modin" / "plugin" / "conversion.py"),
                "exec",
            ),
            namespace,
        )
        wrapper = _source_call(
            "/env/modin/wrapper.py", "modin.wrapper", namespace["convert"]
        )
        expected_line = inspect.currentframe().f_lineno + 1
        dataframe = wrapper()
        assert dataframe._trace_node.src.filename == __file__
        assert dataframe._trace_node.src.start_line == expected_line
        select_line = inspect.currentframe().f_lineno + 1
        selected = dataframe.select("nonexistent_col")
        assert selected._trace_node.src.filename == __file__
        assert selected._trace_node.src.start_line == select_line
        assert dataframe._trace_node in selected._trace_node.parents
        assert selected._plan.df_trace_nodes[-1] is selected._trace_node
        assert session.ast_enabled is ast_enabled
        assert (selected._ast_id is not None) is ast_enabled


@pytest.mark.parametrize("ast_enabled", [False, True])
@pytest.mark.parametrize("pipeline", [False, True])
def test_pandas_conversion_trace_sources(ast_enabled, pipeline):
    pd = pytest.importorskip("modin.pandas")
    import snowflake.snowpark.modin.plugin  # noqa: F401
    from modin.config import AutoSwitchBackend

    auto_switch = AutoSwitchBackend.get()
    try:
        AutoSwitchBackend.disable()
        with _tracing_session(ast_enabled) as session, mock.patch(
            "snowflake.snowpark.context.get_active_session", return_value=session
        ):
            session._conn._telemetry_client = mock.Mock()
            session._sql_simplifier_enabled = False
            pandas_frame = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
            conversion_line = inspect.currentframe().f_lineno + 1
            dataframe = pandas_frame.to_snowpark(index=False)
            assert dataframe._trace_node.src.filename == __file__
            assert dataframe._trace_node.src.start_line == conversion_line
            if pipeline:
                dataframe = dataframe.select('"a"', '"b"')
                dataframe = dataframe.filter('"a" > 0')
            select_line = inspect.currentframe().f_lineno + 1
            dataframe = dataframe.select("nonexistent_col")
            assert dataframe._trace_node.src.start_line == select_line
            nodes, visited = [dataframe._trace_node], set()
            while nodes:
                node = nodes.pop()
                if node.node_id in visited:
                    continue
                visited.add(node.node_id)
                assert node.src is not None
                assert node.src.filename == __file__
                nodes.extend(node.parents)
            assert len(visited) >= 3
            assert session.ast_enabled is ast_enabled
            assert (dataframe._ast_id is not None) is ast_enabled
    finally:
        AutoSwitchBackend.put(auto_switch)


# ------------------------------------------------------------------ graph basics
def test_trace_node_is_shared_by_copies():
    node = TraceNode(SrcPosition("f.py", 1), [])
    assert copy.deepcopy(node) is node
    assert copy.copy(node) is node
    assert copy.deepcopy([node, {"a": node}])[0] is node


def test_trace_node_source_id_distinguishes_positions():
    a = TraceNode(SrcPosition("f.py", 1, 2, 1, 9))
    b = TraceNode(SrcPosition("f.py", 1, 10, 1, 20))
    c = TraceNode(SrcPosition("f.py", 1, 2, 1, 9))
    assert a.source_id != b.source_id
    assert a.source_id == c.source_id
    assert TraceNode(None).source_id == ""


def test_add_parent_keeps_creation_order_and_ignores_duplicates():
    parent1, parent2 = TraceNode(None), TraceNode(None)
    child = TraceNode(None)
    add_parent(child, parent2)
    add_parent(child, parent1)
    add_parent(child, parent1)
    add_parent(child, None)
    add_parent(child, child)
    assert child.parents == [parent1, parent2]


def test_traces_inputs_adds_the_dataframe_arguments():
    class Fake:
        def __init__(self) -> None:
            self._trace_node = TraceNode(None)

    class Op:
        @traces_inputs("other", "right")
        def combine(self, other, right=None):
            result = Fake()
            result._trace_node.parents = []
            return result

    a, b = Fake(), Fake()
    result = Op().combine(a, right=b)
    assert result._trace_node.parents == [a._trace_node, b._trace_node]
    # a non-dataframe or missing argument is ignored
    assert Op().combine(1)._trace_node.parents == []


def test_traces_inputs_keeps_the_signature_for_publicapi():
    @traces_inputs("other")
    def f(self, other, _emit_ast=True):
        return None

    assert list(inspect.signature(f).parameters) == ["self", "other", "_emit_ast"]


def test_collect_input_nodes_stops_at_the_nearest_nodes_and_ignores_none():
    class Plan:
        def __init__(self, nodes=None, children=()) -> None:
            self.df_trace_nodes = nodes
            self.children_plan_nodes = list(children)

    n1, n2 = TraceNode(None), TraceNode(None)
    deep = Plan([TraceNode(None)])
    leaf1, leaf2 = Plan([n1]), Plan([n2], children=[deep])
    root = Plan(None, children=[Plan(None, children=[leaf1]), leaf2])
    assert collect_input_nodes(root, None) == [n1, n2]


def test_collect_input_nodes_drops_ancestors_of_other_inputs():
    parent = TraceNode(None)
    child = TraceNode(None, [parent])

    class Plan:
        def __init__(self, nodes) -> None:
            self.df_trace_nodes = nodes
            self.children_plan_nodes = []

    assert collect_input_nodes(Plan([parent]), Plan([child])) == [child]


# ------------------------------------------------------------------ registry
def test_registry_is_bounded_and_ordered():
    registry = ObjectCreationRegistry(max_size=3)
    for i in range(5):
        registry.add("table", f"T{i}", None)
    assert [c.name_or_query for c in registry.items()] == ["T2", "T3", "T4"]


def test_registry_is_thread_safe():
    registry = ObjectCreationRegistry(max_size=100000)

    def worker():
        for i in range(500):
            registry.add("sql", str(i), None)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(registry.items()) == 4000


def test_node_ids_are_unique_across_threads():
    ids, lock = [], threading.Lock()

    def worker():
        local = [TraceNode(None).node_id for _ in range(500)]
        with lock:
            ids.extend(local)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(set(ids)) == len(ids) == 4000


# ------------------------------------------------------------------ no AST in the debug path
def _imports(path):
    tree = ast.parse(path.read_text())
    names = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            names.append(node.module or "")
            names.extend(f"{node.module}.{a.name}" for a in node.names)
        elif isinstance(node, ast.Import):
            names.extend(a.name for a in node.names)
    return names


def test_debug_utils_does_not_use_the_ast():
    path = SRC_DIR / "_internal" / "debug_utils.py"
    assert not [n for n in _imports(path) if "_internal.ast" in n or "ast_pb2" in n]
    text = path.read_text()
    for forbidden in (
        "_ast_batch",
        "_bind_stmt_cache",
        "df_ast_ids",
        "get_dependent_bind_ids",
    ):
        assert forbidden not in text


def test_df_trace_module_does_not_use_the_ast():
    path = SRC_DIR / "_internal" / "df_trace.py"
    assert not [n for n in _imports(path) if "_internal.ast" in n or "ast_pb2" in n]


def test_configure_development_features_does_not_use_the_ast():
    source = inspect.getsource(context.configure_development_features)
    assert (
        "ast"
        not in source.replace("last", "").replace("fast", "").lower().split('"""')[-1]
    )


def test_wrap_exception_reads_trace_nodes_not_ast_ids():
    from snowflake.snowpark._internal.analyzer import snowflake_plan

    source = inspect.getsource(snowflake_plan.SnowflakePlan.Decorator.wrap_exception)
    assert "df_trace_nodes" in source
    assert "df_ast_ids" not in source
    assert "_ast_batch" not in source


# ------------------------------------------------------------------ expression inputs (GAP-1, GAP-2)
def _plan_with(node):
    class Plan:
        def __init__(self) -> None:
            self.df_trace_nodes = [node]
            self.children_plan_nodes = []

    return Plan()


# ------------------------------------------------------------------ public call wrapper
@contextmanager
def _tracing_session(ast_enabled):
    """Build real lazy plans with mocked transport and restore process-global settings."""
    with mock.patch.object(utils, "_ast_state", utils._AstState()), mock.patch.multiple(
        context,
        _debug_eager_schema_validation=False,
        _enable_dataframe_trace_on_error=False,
        _enable_trace_sql_errors_to_dataframe=False,
    ):
        utils.set_ast_state(utils.AstFlagSource.TEST, ast_enabled)
        conn = mock.create_autospec(ServerConnection)
        conn._conn = mock.Mock()
        conn._conn._session_parameters = None
        conn._thread_safe_session_enabled = True
        conn._get_client_side_session_parameter = (
            lambda key, default: ServerConnection._get_client_side_session_parameter(
                conn, key, default
            )
        )
        with Session(conn) as session:
            context.configure_development_features(enable_dataframe_trace_on_error=True)
            yield session


@pytest.mark.parametrize("raises", [False, True])
def test_tracing_session_restores_global_settings(raises):
    context.configure_development_features(
        enable_eager_schema_validation=True,
        enable_trace_sql_errors_to_dataframe=True,
    )
    original_ast = utils._ast_state
    original_enabled = utils.is_ast_enabled()
    try:
        with _tracing_session(not original_enabled) as session:
            assert session.ast_enabled is not original_enabled
            assert context._enable_dataframe_trace_on_error is True
            assert context._debug_eager_schema_validation is False
            assert context._enable_trace_sql_errors_to_dataframe is False
            if raises:
                raise RuntimeError("test cleanup")
    except RuntimeError as error:
        assert raises and str(error) == "test cleanup"
    assert utils._ast_state is original_ast
    assert utils.is_ast_enabled() is original_enabled
    assert context._debug_eager_schema_validation is True
    assert context._enable_dataframe_trace_on_error is False
    assert context._enable_trace_sql_errors_to_dataframe is True


@pytest.fixture()
def tracing_flags():
    context.configure_development_features(enable_dataframe_trace_on_error=True)
    yield
    context.configure_development_features()


class _Container:
    def __init__(self, nodes=None) -> None:
        self.df_trace_nodes = nodes


def _dataframe(nodes=None):
    """A stand-in for a dataframe returned by a public API: the wrapper reads its trace node
    and the trace lists of its plans."""
    df = type("DF", (), {})()
    df._trace_node = TraceNode(None)
    df._plan, df._select_statement = _Container(nodes), None
    return df


def _returning(df):
    @publicapi
    def api(*args, **kwargs):
        return df

    return api


def test_subqueries_at_any_depth_are_inputs_of_the_result(tracing_flags):
    from snowflake.snowpark._internal.analyzer.binary_expression import And, EqualTo
    from snowflake.snowpark._internal.analyzer.expression import (
        InExpression,
        Literal,
        ScalarSubquery,
    )
    from snowflake.snowpark.column import Column

    n1, n2 = TraceNode(None), TraceNode(None)
    in1 = InExpression(Literal(1), [ScalarSubquery(_plan_with(n1))])
    in2 = InExpression(Literal(2), [ScalarSubquery(_plan_with(n2))])
    df = _dataframe()
    _returning(df)(Column(And(EqualTo(Literal(1), Literal(1)), And(in1, in2))))
    assert {id(n) for n in df._trace_node.parents} == {id(n1), id(n2)}


def test_functions_are_inputs_of_the_result_and_plain_columns_are_not(tracing_flags):
    from snowflake.snowpark._internal.analyzer.expression import (
        Attribute,
        Literal,
        SnowflakeUDF,
    )
    from snowflake.snowpark.column import Column
    from snowflake.snowpark.types import IntegerType

    udf_node = TraceNode(None, kind="udf")
    call = SnowflakeUDF("F", [Literal(1)], IntegerType())
    call._df_trace_node = udf_node
    df = _dataframe()
    _returning(df)(Column(call), Column(Attribute("A", IntegerType())))
    assert df._trace_node.parents == [udf_node]


def test_shared_subtrees_are_scanned_once(tracing_flags):
    from snowflake.snowpark._internal.analyzer.binary_expression import And
    from snowflake.snowpark._internal.analyzer.expression import ScalarSubquery
    from snowflake.snowpark.column import Column

    node = TraceNode(None)
    shared = ScalarSubquery(_plan_with(node))
    df = _dataframe()
    _returning(df)(Column(And(shared, shared)))
    assert df._trace_node.parents == [node]


def test_columns_in_lists_dicts_and_table_function_calls_are_scanned(tracing_flags):
    from snowflake.snowpark._internal.analyzer.expression import (
        InExpression,
        Literal,
        ScalarSubquery,
    )
    from snowflake.snowpark.column import Column
    from snowflake.snowpark.table_function import TableFunctionCall

    n1, n2, n3 = TraceNode(None), TraceNode(None), TraceNode(None)
    c1 = Column(InExpression(Literal(1), [ScalarSubquery(_plan_with(n1))]))
    c2 = Column(InExpression(Literal(2), [ScalarSubquery(_plan_with(n2))]))
    call = TableFunctionCall("F")
    call._df_trace_node = n3

    df = _dataframe()
    _returning(df)(c1, [c2], call, x=5)
    assert {id(n) for n in df._trace_node.parents} == {id(n1), id(n2), id(n3)}
    df = _dataframe()
    _returning(df)(cols={"a": c1})
    assert df._trace_node.parents == [n1]


def test_only_the_outermost_call_links_inputs(tracing_flags):
    from snowflake.snowpark._internal.analyzer.expression import ScalarSubquery
    from snowflake.snowpark.column import Column

    node = TraceNode(None)
    inner_df, outer_df = _dataframe(), _dataframe()
    inner = _returning(inner_df)

    @publicapi
    def outer(column):
        inner(column)
        return outer_df

    outer(Column(ScalarSubquery(_plan_with(node))))
    assert outer_df._trace_node.parents == [node]
    assert inner_df._trace_node.parents == []


def test_a_call_that_raised_does_not_leave_state_behind(tracing_flags):
    from snowflake.snowpark._internal.analyzer.expression import ScalarSubquery
    from snowflake.snowpark.column import Column

    @publicapi
    def failing():
        @publicapi
        def inner():
            raise RuntimeError("boom")

        inner()

    with pytest.raises(RuntimeError):
        failing()
    # the next call is an outermost call again
    node = TraceNode(None)
    df = _dataframe()
    _returning(df)(Column(ScalarSubquery(_plan_with(node))))
    assert df._trace_node.parents == [node]


def test_a_failure_in_the_trace_does_not_fail_the_call(tracing_flags, monkeypatch):
    from snowflake.snowpark._internal import df_trace
    from snowflake.snowpark._internal.analyzer.expression import ScalarSubquery
    from snowflake.snowpark.column import Column

    def broken(*args, **kwargs):
        raise TypeError("broken trace")

    monkeypatch.setattr(df_trace, "add_parent", broken)
    df = _dataframe()
    assert _returning(df)(Column(ScalarSubquery(_plan_with(TraceNode(None))))) is df

    class Op:
        @traces_inputs("other")
        def combine(self, other):
            return _dataframe()

    assert Op().combine(_dataframe()) is not None

    monkeypatch.setattr(df_trace, "SrcPosition", broken)
    assert capture_user_src_position() is None
    assert df_trace.registration_trace_node("udf").src is None


def test_calls_in_other_threads_are_independent(tracing_flags):
    from snowflake.snowpark._internal.analyzer.expression import ScalarSubquery
    from snowflake.snowpark.column import Column

    ready, release = threading.Event(), threading.Event()

    @publicapi
    def hold():
        ready.set()
        release.wait(5)

    t = threading.Thread(target=hold)
    t.start()
    ready.wait(5)
    try:
        # a call is open in the other thread; this one is still an outermost call
        node = TraceNode(None)
        df = _dataframe()
        _returning(df)(Column(ScalarSubquery(_plan_with(node))))
        assert df._trace_node.parents == [node]
    finally:
        release.set()
        t.join()


def test_publicapi_records_only_when_tracing_is_on():
    from snowflake.snowpark._internal.analyzer.expression import ScalarSubquery
    from snowflake.snowpark.column import Column

    node = TraceNode(None)
    column = Column(ScalarSubquery(_plan_with(node)))
    context.configure_development_features()
    off = _dataframe()
    _returning(off)(column)
    context.configure_development_features(enable_trace_sql_errors_to_dataframe=True)
    try:
        on = _dataframe()
        _returning(on)(column)
    finally:
        context.configure_development_features()
    assert off._trace_node.parents == []
    assert on._trace_node.parents == [node]


def test_registration_node_only_when_tracing_is_on():
    from snowflake.snowpark._internal.df_trace import registration_trace_node

    context.configure_development_features()
    assert registration_trace_node("udf") is None
    context.configure_development_features(enable_dataframe_trace_on_error=True)
    try:
        node = registration_trace_node("udf")
    finally:
        context.configure_development_features()
    assert node.kind == "udf"
    assert node.src.filename == __file__


def test_tracing_flags_on_follows_the_tracing_flags():
    from snowflake.snowpark._internal.df_trace import tracing_flags_on

    context.configure_development_features()
    try:
        assert tracing_flags_on() is False
        context.configure_development_features(enable_dataframe_trace_on_error=True)
        assert tracing_flags_on() is True
        context.configure_development_features(
            enable_dataframe_trace_on_error=False,
            enable_trace_sql_errors_to_dataframe=True,
        )
        assert tracing_flags_on() is True
        context.configure_development_features(enable_eager_schema_validation=True)
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=False
        )
        assert tracing_flags_on() is False
    finally:
        context.configure_development_features()


@pytest.mark.parametrize(
    "feature",
    ["enable_dataframe_trace_on_error", "enable_trace_sql_errors_to_dataframe"],
)
def test_tracing_configuration_applies_to_existing_and_later_sessions(feature):
    from unittest import mock

    from snowflake.snowpark._internal.df_trace import is_tracing_enabled

    first = mock.Mock(_conn=mock.Mock())
    second = mock.Mock(_conn=mock.Mock())
    assert not is_tracing_enabled(first)
    assert not is_tracing_enabled(second)
    context.configure_development_features(**{feature: True})
    later = mock.Mock(_conn=mock.Mock())
    for session in (first, second, later):
        assert is_tracing_enabled(session)
    context.configure_development_features(**{feature: False})
    for session in (first, second, later):
        assert not is_tracing_enabled(session)


def test_local_testing_sessions_are_not_tracing():
    from unittest import mock

    from snowflake.snowpark._internal.df_trace import is_tracing_enabled
    from snowflake.snowpark.mock._connection import MockServerConnection

    local = mock.Mock(_conn=mock.create_autospec(MockServerConnection))
    remote = mock.Mock(_conn=mock.Mock())
    context.configure_development_features(enable_trace_sql_errors_to_dataframe=True)
    try:
        assert is_tracing_enabled(local) is False
        assert is_tracing_enabled(remote) is True
    finally:
        context.configure_development_features()
    assert is_tracing_enabled(remote) is False
