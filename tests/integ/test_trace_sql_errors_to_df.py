#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import copy
import os
import re
import sys
from unittest import mock

import pytest

import snowflake.snowpark.context as context
from snowflake.snowpark import Row
from snowflake.snowpark._internal.analyzer.snowflake_plan import PlanQueryType
from snowflake.snowpark._internal.utils import (
    AstFlagSource,
    TempObjectType,
    is_ast_enabled,
    set_ast_state,
)
from snowflake.snowpark.exceptions import SnowparkSQLException
from snowflake.snowpark.functions import (
    array_construct,
    col,
    length,
    lit,
    sql_expr,
    sum,
    when,
    when_matched,
)
from snowflake.snowpark.types import IntegerType, StructField, StructType
from snowflake.snowpark.window import Window
from tests.integ.df_trace_utils import mapped_source_locations, src
from tests.utils import Utils

pytestmark = [
    pytest.mark.xfail(
        "config.getoption('local_testing_mode', default=False)",
        reason="This is a SQL test suite",
        run=False,
    ),
    pytest.mark.skipif(
        sys.version_info < (3, 11),
        reason="Line numbers are flaky before Python 3.11",
        run=False,
    ),
    pytest.mark.skipif(
        "FIPS_TEST" in os.environ,
        reason="SNOW-2204213: Reading source file location is not correct in FIPS mode",
        run=False,
    ),
]


@pytest.fixture(autouse=True)
def setup(request, session, monkeypatch):
    from snowflake.snowpark._internal.df_trace import ObjectCreationRegistry

    original = session.ast_enabled
    monkeypatch.setattr(session, "_df_trace_registry", ObjectCreationRegistry())
    for flag in (
        "_debug_eager_schema_validation",
        "_enable_dataframe_trace_on_error",
        "_enable_trace_sql_errors_to_dataframe",
    ):
        monkeypatch.setattr(context, flag, False)
    try:
        # The SQL error tracing does not use the AST collection; keep it off to make sure.
        set_ast_state(AstFlagSource.TEST, False)
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=True
        )
        yield
        assert not is_ast_enabled(), "the debug features must not turn the AST on"
    finally:
        set_ast_state(AstFlagSource.TEST, original)


@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("emit_ast", [False, True])
@pytest.mark.parametrize("tracing", [False, True])
@pytest.mark.parametrize(
    "operation",
    [
        "limit_sort",
        "rename",
        "sample_by",
        "union_all",
        "view",
        "merge",
        "update",
        "delete",
        "copy_location",
    ],
)
def test_builder_child_error_at_execution(
    session, multiline, cte, simplifier, operation, emit_ast, tracing
):
    original_ast = is_ast_enabled()
    original_tracing = context._enable_trace_sql_errors_to_dataframe
    original_cte = session._cte_optimization_enabled
    original_simplifier = session.sql_simplifier_enabled
    original_reduce = session.reduce_describe_query_enabled
    original_sample = session.conf.get("use_simplified_query_generation")
    table = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    stage = Utils.random_name_for_temp_object(TempObjectType.STAGE)
    view = Utils.random_name_for_temp_object(TempObjectType.VIEW)
    try:
        set_ast_state(AstFlagSource.TEST, emit_ast)
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=tracing
        )
        session._cte_optimization_enabled = cte
        session.sql_simplifier_enabled = simplifier
        session.reduce_describe_query_enabled = True
        session.conf.set("use_simplified_query_generation", True)
        session.sql(f"CREATE TEMPORARY TABLE {table} (ID INT, V INT)").collect()
        session.sql(f"CREATE TEMPORARY STAGE {stage}").collect()
        target = session.table(table)
        df = session.create_dataframe([[1, 2]], schema=["src_key", "z"])
        # Cache valid metadata so column lookup cannot fail before the tested command.
        _ = df.schema
        _ = target.schema
        bad = df.filter(array_construct(col("z")) + lit(5) > 0)
        culprit = Utils.get_current_line_number_sys() - 1
        if operation == "limit_sort":
            result = bad.sort("src_key").limit(5)
        elif operation == "rename":
            result = bad.rename({"src_key": "renamed"})
        elif operation == "sample_by":
            result = bad.sample_by("src_key", {1: 1.0})
        elif operation == "union_all":
            result = bad.union_all(df)
        with session.query_history(
            include_describe=True, include_error=True
        ) as history:
            with pytest.raises(SnowparkSQLException) as ex:
                if operation == "view":
                    bad.create_or_replace_temp_view(view)
                elif operation == "merge":
                    target.merge(
                        bad,
                        target["id"] == bad["src_key"],
                        [when_matched().update({"v": bad["z"]})],
                    )
                elif operation == "update":
                    target.update(
                        {"v": bad["z"]}, target["id"] == bad["src_key"], source=bad
                    )
                elif operation == "delete":
                    target.delete(target["id"] == bad["src_key"], source=bad)
                elif operation == "copy_location":
                    bad.write.copy_into_location(
                        "@" + stage,
                        file_format_type="CSV",
                        validation_mode="RETURN_ROWS",
                    )
                else:
                    result.collect()
        submitted = [
            record for record in history.queries if record.query_id == ex.value.sfqid
        ]
        assert len(submitted) == 1
        assert not submitted[0].is_describe
        assert submitted[0].sql_text == ex.value.query
        statement = ex.value.query.lstrip().upper()
        if operation in ("merge", "update", "delete"):
            assert statement.startswith(operation.upper())
        elif operation == "view":
            assert "CREATE" in statement and "VIEW" in statement
        elif operation == "copy_location":
            assert statement.startswith("COPY")
        elif operation == "union_all":
            assert "UNION ALL" in statement
        assert _mapped_lines(ex) == ([culprit] if tracing else []), (
            ex.value.debug_context,
            ex.value.query,
        )
        assert is_ast_enabled() == emit_ast
        assert not re.search(r"\n-- [0-9a-f-]{36}\n", ex.value.query)
    finally:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=original_tracing
        )
        set_ast_state(AstFlagSource.TEST, original_ast)
        session.sql(f"DROP VIEW IF EXISTS {view}").collect()
        session.sql(f"DROP TABLE IF EXISTS {table}").collect()
        session.sql(f"DROP STAGE IF EXISTS {stage}").collect()
        session._cte_optimization_enabled = original_cte
        session.sql_simplifier_enabled = original_simplifier
        session.reduce_describe_query_enabled = original_reduce
        session.conf.set("use_simplified_query_generation", original_sample)


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("emit_ast", [False, True])
@pytest.mark.parametrize("operation", ["dynamic_table", "copy_table"])
def test_dynamic_and_copy_action_attribution(
    session, multiline, simplifier, cte, emit_ast, operation
):
    original_ast = is_ast_enabled()
    original_tracing = context._enable_trace_sql_errors_to_dataframe
    original_cte = session._cte_optimization_enabled
    original_simplifier = session.sql_simplifier_enabled
    source = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    target = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    stage = Utils.random_name_for_temp_object(TempObjectType.STAGE)
    try:
        set_ast_state(AstFlagSource.TEST, emit_ast)
        session._cte_optimization_enabled = cte
        session.sql_simplifier_enabled = simplifier
        if operation == "dynamic_table":
            # Dynamic tables need a real, non-temporary source table.
            session.sql(f"CREATE TABLE {source} (A INT)").collect()
            session.sql(f"INSERT INTO {source} VALUES (1)").collect()
        else:
            session.sql(f"CREATE TEMP TABLE {target} (A INT)").collect()
            session.sql(f"CREATE TEMP STAGE {stage}").collect()
            session.sql(
                f"COPY INTO @{stage} FROM (SELECT 1) "
                "FILE_FORMAT=(TYPE=CSV COMPRESSION=NONE) SINGLE=TRUE"
            ).collect()
        failed_sql, valid_sql, results = [], [], []
        for tracing in (False, True):
            context.configure_development_features(
                enable_trace_sql_errors_to_dataframe=tracing
            )
            if operation == "dynamic_table":
                upstream = session.table(source)
                bad = upstream.select((array_construct(col("A")) + lit(5)).alias("Z"))
                culprit = src(
                    'upstream.select((array_construct(col("A")) + lit(5)).alias("Z"))'
                ).line
            else:
                reader = session.read.schema(
                    StructType([StructField("A", IntegerType())])
                ).csv("@" + stage)
                # COPY transformations belong to this action, not to the reader SQL.
                transformation = array_construct(col("$1")) + lit(5)
                culprit = src(
                    "reader.copy_into_table(target, transformations=[transformation])"
                ).line
            with session.query_history(
                include_describe=True, include_error=True
            ) as history:
                with pytest.raises(SnowparkSQLException) as ex:
                    if operation == "dynamic_table":
                        bad.create_or_replace_dynamic_table(
                            target,
                            warehouse=session.get_current_warehouse(),
                            lag="1 minute",
                        )
                    else:
                        reader.copy_into_table(target, transformations=[transformation])
            submitted = [
                query for query in history.queries if query.query_id == ex.value.sfqid
            ]
            assert len(submitted) == 1
            assert not submitted[0].is_describe
            assert submitted[0].sql_text == ex.value.query
            statement = " ".join(ex.value.query.upper().split())
            assert statement.startswith(
                "CREATE OR REPLACE DYNAMIC TABLE"
                if operation == "dynamic_table"
                else "COPY INTO"
            )
            assert "Invalid argument types for function '+'" in str(ex.value)
            assert mapped_source_locations(ex.value.debug_context) == (
                [(__file__, culprit, culprit)] if tracing else []
            )
            failed_sql.append(ex.value.query)
            with session.query_history(include_describe=True) as history:
                if operation == "dynamic_table":
                    upstream.create_or_replace_dynamic_table(
                        target,
                        warehouse=session.get_current_warehouse(),
                        lag="1 minute",
                    )
                else:
                    reader.copy_into_table(
                        target, transformations=[col("$1")], force=True
                    )
            valid_sql.append(
                [query.sql_text for query in history.queries if not query.is_describe]
            )
            results.append(session.table(target).collect())
            assert results[-1] == [Row(A=1)]
            if operation == "dynamic_table":
                session.sql(f"DROP DYNAMIC TABLE {target}").collect()
            else:
                session.sql(f"TRUNCATE TABLE {target}").collect()
            assert is_ast_enabled() == emit_ast
        assert failed_sql[0] == failed_sql[1]
        assert valid_sql[0] == valid_sql[1]
        assert results[0] == results[1]
    finally:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=original_tracing
        )
        set_ast_state(AstFlagSource.TEST, original_ast)
        if operation == "dynamic_table":
            session.sql(f"DROP DYNAMIC TABLE IF EXISTS {target}").collect()
            session.sql(f"DROP TABLE IF EXISTS {source}").collect()
        else:
            session.sql(f"DROP TABLE IF EXISTS {target}").collect()
            session.sql(f"DROP STAGE IF EXISTS {stage}").collect()
        session._cte_optimization_enabled = original_cte
        session.sql_simplifier_enabled = original_simplifier


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("emit_ast", [False, True])
def test_trace_markers_preserve_submitted_sql(
    session, multiline, simplifier, cte, emit_ast
):
    old_simplifier, old_cte = (
        session.sql_simplifier_enabled,
        session._cte_optimization_enabled,
    )
    old_ast = is_ast_enabled()
    old_tracing = context._enable_trace_sql_errors_to_dataframe
    try:
        session.sql_simplifier_enabled = simplifier
        session._cte_optimization_enabled = cte
        set_ast_state(AstFlagSource.TEST, emit_ast)
        statements, results = [], []
        for tracing in (False, True):
            context.configure_development_features(
                enable_trace_sql_errors_to_dataframe=tracing
            )
            df = (
                session.sql("SELECT 1 AS A, 'a\n\n-- ordinary comment\nb' AS B")
                .filter(col("A") > 0)
                .select("A", "B")
                .sort("A")
            )
            with session.query_history(include_error=True) as history:
                results.append(df.collect())
            statements.append(
                [query.sql_text for query in history.queries if not query.is_describe]
            )
        assert statements[0] == statements[1]
        assert results[0] == results[1] == [Row(A=1, B="a\n\n-- ordinary comment\nb")]
    finally:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=old_tracing
        )
        session.sql_simplifier_enabled, session._cte_optimization_enabled = (
            old_simplifier,
            old_cte,
        )
        set_ast_state(AstFlagSource.TEST, old_ast)


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("emit_ast", [False, True])
@pytest.mark.parametrize("identifier", ["A$$B", "A$$"])
def test_dollar_identifier_marker_cleanup(
    session, multiline, simplifier, cte, emit_ast, identifier
):
    old_simplifier, old_cte = (
        session.sql_simplifier_enabled,
        session._cte_optimization_enabled,
    )
    old_ast = is_ast_enabled()
    old_tracing = context._enable_trace_sql_errors_to_dataframe
    try:
        session.sql_simplifier_enabled, session._cte_optimization_enabled = (
            simplifier,
            cte,
        )
        set_ast_state(AstFlagSource.TEST, emit_ast)
        statements, results = [], []
        for tracing in (False, True):
            context.configure_development_features(
                enable_trace_sql_errors_to_dataframe=tracing
            )
            source = session.sql(f"SELECT 1 AS {identifier}")
            with session.query_history(include_error=True) as history:
                results.append(source.filter(col(identifier) > 0).collect())
            statements.append(
                [query.sql_text for query in history.queries if not query.is_describe]
            )
        assert statements[0] == statements[1]
        assert results[0] == results[1] == [Row(1)]
        broken = source.filter(sql_expr("TO_DATE(1,2,3,4) IS NULL"))
        line = Utils.get_current_line_number_sys() - 1
        with session.query_history(include_error=True) as history:
            with pytest.raises(SnowparkSQLException) as ex:
                broken.collect()
        assert not re.search(r"\n-- [0-9a-f-]{36}\n", ex.value.query)
        assert any(
            query.query_id == ex.value.sfqid and query.sql_text == ex.value.query
            for query in history.queries
        )
        assert _mapped_lines(ex) == [line]
    finally:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=old_tracing
        )
        session.sql_simplifier_enabled, session._cte_optimization_enabled = (
            old_simplifier,
            old_cte,
        )
        set_ast_state(AstFlagSource.TEST, old_ast)


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("emit_ast", [False, True])
def test_result_scan_placeholder_source_coordinates(
    session, multiline, simplifier, cte, emit_ast
):
    old_simplifier, old_cte = (
        session.sql_simplifier_enabled,
        session._cte_optimization_enabled,
    )
    old_ast = is_ast_enabled()
    try:
        session.sql_simplifier_enabled, session._cte_optimization_enabled = (
            simplifier,
            cte,
        )
        set_ast_state(AstFlagSource.TEST, emit_ast)
        source = session.sql("SHOW PARAMETERS LIKE 'TIMEZONE' IN SESSION")
        broken = source.filter(sql_expr("x"))
        line = Utils.get_current_line_number_sys() - 1
        with session.query_history(include_error=True) as history:
            with pytest.raises(SnowparkSQLException) as ex:
                broken.collect()
        assert "RESULT_SCAN" in ex.value.query
        assert "query_id_place_holder_" not in ex.value.query
        assert any(
            query.query_id == ex.value.sfqid and query.sql_text == ex.value.query
            for query in history.queries
        )
        assert _mapped_lines(ex) == [line]
    finally:
        session.sql_simplifier_enabled, session._cte_optimization_enabled = (
            old_simplifier,
            old_cte,
        )
        set_ast_state(AstFlagSource.TEST, old_ast)


@pytest.mark.parametrize("attempt", range(3))
def test_trace_marker_cleanup_after_concurrent_disable(session, attempt):
    import threading

    ready, resume = threading.Event(), threading.Event()
    result = {}
    old_simplifier = session.sql_simplifier_enabled
    old_tracing = context._enable_trace_sql_errors_to_dataframe
    session.sql_simplifier_enabled = False
    context.configure_development_features(enable_trace_sql_errors_to_dataframe=True)

    def trace(frame, event, arg):
        if event == "call" and frame.f_code.co_name == "set_last_query_line_intervals":
            plan = frame.f_locals.get("self")
            if plan and re.search(r"\n-- [0-9a-f-]{36}\n", plan.queries[-1].sql):
                result["marked"] = plan.queries[-1].sql
                ready.set()
                assert resume.wait(10)
        return trace

    def build():
        sys.settrace(trace)
        try:
            result["df"] = session.range(1).filter(col("id") >= 0)
        except BaseException as error:
            result["error"] = error
        finally:
            sys.settrace(None)

    worker = threading.Thread(target=build)
    worker.start()
    try:
        assert ready.wait(10)
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=False
        )
        resume.set()
        worker.join(10)
        assert not worker.is_alive()
        assert "error" not in result
        with session.query_history() as history:
            assert result["df"].collect() == [Row(ID=0)]
        assert history.queries
        assert all(
            not re.search(r"\n-- [0-9a-f-]{36}\n", query.sql_text)
            for query in history.queries
        )
        assert all(
            not re.search(r"\n-- [0-9a-f-]{36}\n", sql)
            for sql in result["df"].queries["queries"]
        )
    finally:
        resume.set()
        worker.join(10)
        session.sql_simplifier_enabled = old_simplifier
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=old_tracing
        )


def test_missing_object_with_apostrophe(session):
    name = '"' + Utils.random_table_name() + "'B\""
    df = session.table(name)
    line = Utils.get_current_line_number_sys() - 1
    with session.query_history(include_error=True) as history:
        with pytest.raises(SnowparkSQLException) as ex:
            df.collect()
    assert ex.value.sfqid
    assert any(
        query.query_id == ex.value.sfqid and query.sql_text == ex.value.query
        for query in history.queries
    )
    assert (
        f"Missing object '{name}' corresponds to Python source at {__file__}: line {line}."
        in ex.value.debug_context
    )


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("emit_ast", [False, True])
@pytest.mark.parametrize("tracing", [False, True])
@pytest.mark.parametrize("case", ["raw", "raw_multiline", "eof", "pivot"])
def test_syntax_error_source_location(
    session, multiline, simplifier, cte, emit_ast, tracing, case
):
    original_simplifier = session.sql_simplifier_enabled
    original_cte = session._cte_optimization_enabled
    original_ast = is_ast_enabled()
    original_tracing = context._enable_trace_sql_errors_to_dataframe
    try:
        session.sql_simplifier_enabled = simplifier
        session._cte_optimization_enabled = cte
        set_ast_state(AstFlagSource.TEST, emit_ast)
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=tracing
        )
        if case == "pivot":
            source = session.create_dataframe([(1, "x")], schema=["b", "s"])
            df = source.pivot("s", ["x", "z"]).agg(sum(col("b") + lit(5)))
            line = Utils.get_current_line_number_sys() - 1
        else:
            sql = {
                "raw": "select )",
                "raw_multiline": "select 1\nfrom (\nselect )",
                "eof": "select 1 +",
            }[case]
            df = session.sql(sql)
            line = Utils.get_current_line_number_sys() - 1
        with session.query_history(include_error=True) as history:
            with pytest.raises(SnowparkSQLException) as ex:
                df.collect()
        assert "syntax error line" in ex.value.message
        if case == "eof":
            assert "<EOF>" in ex.value.message
        assert ex.value.sfqid
        assert any(
            query.query_id == ex.value.sfqid and query.sql_text == ex.value.query
            for query in history.queries
        )
        assert _mapped_lines(ex) == ([line] if tracing else [])
        assert is_ast_enabled() == emit_ast
    finally:
        session.sql_simplifier_enabled = original_simplifier
        session._cte_optimization_enabled = original_cte
        set_ast_state(AstFlagSource.TEST, original_ast)
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=original_tracing
        )


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("cte", [False, True])
def test_error_lookup_does_not_mutate_plan_provenance(session, simplifier, cte):
    from snowflake.snowpark._internal.analyzer.select_statement import Selectable

    original_simplifier = session.sql_simplifier_enabled
    original_cte = session.cte_optimization_enabled
    session.sql_simplifier_enabled = simplifier
    session.cte_optimization_enabled = cte
    try:
        df = session.range(3)
        result = df.filter(col("MISSING_LOOKUP_COLUMN") > 0)
        line = Utils.get_current_line_number_sys() - 1
        plan = result._plan
        stack, seen, snapshots = [plan], set(), []
        while stack:
            node = stack.pop()
            if id(node) in seen:
                continue
            seen.add(id(node))
            if isinstance(node, Selectable):
                stack.append(node.get_snowflake_plan(skip_schema_query=False))
            snapshots.append(
                (node, node.df_trace_nodes, list(node.df_trace_nodes or []))
            )
            stack.extend(node.children_plan_nodes)
        sql = plan.queries[-1].sql
        for _ in range(2):
            with session.query_history(
                include_describe=True, include_error=True
            ) as history:
                with pytest.raises(SnowparkSQLException) as ex:
                    result.collect()
            assert _mapped_lines(ex) == [line]
            assert any(
                query.query_id == ex.value.sfqid
                and query.sql_text == ex.value.query
                and not query.is_describe
                for query in history.queries
            )
            assert plan.queries[-1].sql == sql
            for node, nodes, contents in snapshots:
                assert node.df_trace_nodes is nodes
                assert list(node.df_trace_nodes or []) == contents
        assert df.collect() == [Row(ID=0), Row(ID=1), Row(ID=2)]
    finally:
        session.sql_simplifier_enabled = original_simplifier
        session.cte_optimization_enabled = original_cte


@pytest.mark.parametrize("action", ["schema", "with_column", "collect"])
@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("trace_on_error", [False, True])
def test_join_schema_coordinates(
    session, action, simplifier, cte, trace_on_error, multiline
):
    from snowflake.snowpark._internal.analyzer import snowflake_plan

    from contextlib import ExitStack

    original = session.sql_simplifier_enabled, session.cte_optimization_enabled
    original_debug = {
        "enable_trace_sql_errors_to_dataframe": context._enable_trace_sql_errors_to_dataframe,
        "enable_dataframe_trace_on_error": context._enable_dataframe_trace_on_error,
        "enable_eager_schema_validation": context._debug_eager_schema_validation,
    }
    session.sql_simplifier_enabled = simplifier
    session.cte_optimization_enabled = cte
    try:
        with ExitStack() as cleanup:
            cleanup.callback(context.configure_development_features, **original_debug)
            context.configure_development_features(
                enable_trace_sql_errors_to_dataframe=True,
                enable_dataframe_trace_on_error=trace_on_error,
                enable_eager_schema_validation=False,
            )
            left = (
                session.create_dataframe([[1, 2]], schema=["a", "b"])
                .filter(col("a") > 0)
                .select("a", "b")
            )
            right = (
                session.create_dataframe([[3, 4]], schema=["c", "d"])
                .filter(col("c") > 0)
                .select("c", "d")
            )
            culprit = Utils.get_current_line_number_sys() + 1
            bad = left.join(right, (col("a") + array_construct(col("c"))) > 0)
            schema_sql = bad._plan.schema_query
            execution_sql = bad._plan.queries[-1].sql
            assert schema_sql != execution_sql
            original_mapper = snowflake_plan.get_python_source_from_sql_error

            def map_without_queries(*args):
                with mock.patch.object(
                    session,
                    "_get_result_attributes",
                    side_effect=AssertionError("diagnostic describe"),
                ), mock.patch.object(
                    session._conn,
                    "run_query",
                    side_effect=AssertionError("diagnostic query"),
                ):
                    return original_mapper(*args)

            phase = action
            with mock.patch.object(
                snowflake_plan,
                "get_python_source_from_sql_error",
                side_effect=map_without_queries,
            ) as mapper:
                with pytest.raises(SnowparkSQLException) as ex:
                    if action == "schema":
                        bad.schema
                    elif action == "with_column":
                        extended = bad.with_column("e", lit(1))
                        phase = "collect"
                        extended.collect()
                    else:
                        bad.collect()
            assert _mapped_lines(ex) == [culprit]
            assert mapper.call_count == 1
            assert (
                "Trace of the most recent dataframe operations"
                in (ex.value.debug_context or "")
            ) == trace_on_error
            assert phase == (
                "collect" if action == "with_column" and simplifier else action
            )
            if phase != "collect":
                assert ex.value.query.strip() == schema_sql.strip()
            elif action == "collect":
                assert ex.value.query.strip() == execution_sql.strip()
    finally:
        session.sql_simplifier_enabled, session.cte_optimization_enabled = original


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("wrapper", ["sort", "limit", "filter", "nested_project"])
def test_schema_mapping_preserves_inherited_context(
    session, simplifier, cte, wrapper, multiline
):
    from contextlib import ExitStack

    from snowflake.snowpark._internal.analyzer import snowflake_plan
    from snowflake.snowpark._internal.analyzer.select_statement import Selectable

    original = session.sql_simplifier_enabled, session.cte_optimization_enabled
    original_debug = {
        "enable_trace_sql_errors_to_dataframe": context._enable_trace_sql_errors_to_dataframe,
        "enable_dataframe_trace_on_error": context._enable_dataframe_trace_on_error,
        "enable_eager_schema_validation": context._debug_eager_schema_validation,
    }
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

    try:
        session.sql_simplifier_enabled = simplifier
        session.cte_optimization_enabled = cte
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=True,
            enable_dataframe_trace_on_error=True,
            enable_eager_schema_validation=False,
        )
        source = session.sql("SELECT 1 AS A")
        culprit = Utils.get_current_line_number_sys() + 1
        bad = source.select((col("A") + array_construct(col("A"))).alias("B"))
        with mock.patch.object(
            snowflake_plan,
            "get_python_source_from_sql_error",
            side_effect=guarded_mapper,
        ) as guarded:
            with pytest.raises(SnowparkSQLException) as caught:
                if wrapper == "sort":
                    result = bad.sort("B")
                elif wrapper == "limit":
                    result = bad.limit(1)
                elif wrapper == "filter":
                    result = bad.filter(col("B") > 0)
                else:
                    result = bad.limit(1).select((col("B") + 1).alias("C"))
                result.schema
        mapping = caught.value.debug_context.split("Trace of the most recent")[0]
        assert (__file__, culprit, culprit) in mapped_source_locations(mapping)
        assert "Trace of the most recent" in caught.value.debug_context
        assert caught.value.conn_error is not None
        assert caught.value.sfqid == caught.value.conn_error.sfqid
        assert guarded.call_count == 1
    finally:
        context.configure_development_features(**original_debug)
        session.sql_simplifier_enabled, session.cte_optimization_enabled = original


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("trace_errors", [False, True])
def test_union_child_schema_projection_attribution(
    session, simplifier, cte, trace_errors, multiline
):
    from unittest import mock
    from snowflake.snowpark.functions import array_construct
    from snowflake.snowpark._internal.analyzer import snowflake_plan

    original = session.sql_simplifier_enabled, session.cte_optimization_enabled
    original_debug = {
        "enable_trace_sql_errors_to_dataframe": context._enable_trace_sql_errors_to_dataframe,
        "enable_dataframe_trace_on_error": context._enable_dataframe_trace_on_error,
        "enable_eager_schema_validation": context._debug_eager_schema_validation,
    }
    try:
        session.sql_simplifier_enabled = simplifier
        session.cte_optimization_enabled = cte
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=trace_errors,
            enable_dataframe_trace_on_error=False,
            enable_eager_schema_validation=False,
        )
        base = session.create_dataframe([[1, 2]], schema=["a", "b"])
        culprit = Utils.get_current_line_number_sys() + 1
        bad = base.select(col("a"), (array_construct(col("b")) + lit(5)).alias("z"))
        good = base.select(col("a"), col("b").alias("z"))
        schema_sql = bad._plan.schema_query
        execution_sql = bad._plan.queries[-1].sql
        assert schema_sql != execution_sql
        original_mapper = snowflake_plan.get_python_source_from_sql_error

        def map_without_queries(*args):
            with mock.patch.object(
                session,
                "_get_result_attributes",
                side_effect=AssertionError("diagnostic describe"),
            ), mock.patch.object(
                session._conn,
                "run_query",
                side_effect=AssertionError("diagnostic query"),
            ):
                return original_mapper(*args)

        with mock.patch.object(
            snowflake_plan,
            "get_python_source_from_sql_error",
            side_effect=map_without_queries,
        ) as mapper:
            # UNION describes its child before it can build an execution plan.
            with pytest.raises(SnowparkSQLException) as ex:
                bad.union_all(good)
        assert ex.value.query.strip() == schema_sql.strip()
        assert "Invalid argument types for function '+'" in str(ex.value)
        assert _mapped_lines(ex) == ([culprit] if trace_errors else [])
        assert mapper.call_count == int(trace_errors)
        assert bad._plan.schema_query == schema_sql
        assert bad._plan.queries[-1].sql == execution_sql
        assert base.collect() == [Row(1, 2)]
        assert good.union_all(good).collect() == [Row(1, 2), Row(1, 2)]
    finally:
        context.configure_development_features(**original_debug)
        session.sql_simplifier_enabled, session.cte_optimization_enabled = original


@pytest.fixture(params=[False, True], ids=["ast_off", "ast_on"])
def flatten_ast(request):
    original = is_ast_enabled()
    set_ast_state(AstFlagSource.TEST, request.param)
    try:
        yield
        assert is_ast_enabled() == request.param
    finally:
        set_ast_state(AstFlagSource.TEST, original)


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("invalid_upstream", [False, True])
def test_flatten_schema_error_provenance(
    session, monkeypatch, flatten_ast, simplifier, cte, invalid_upstream
):
    monkeypatch.setattr(session, "sql_simplifier_enabled", simplifier)
    monkeypatch.setattr(session, "_cte_optimization_enabled", cte)
    df = session.create_dataframe([(1,)], schema=["a"])
    if invalid_upstream:
        upstream_line = Utils.get_current_line_number_sys() + 1
        df = session.sql("select array_construct(1) + 5 as a")
    containers = [df._plan, df._select_statement]
    snapshots = [
        (container, container.df_trace_nodes, list(container.df_trace_nodes or []))
        for container in containers
        if container is not None
    ]
    expression = array_construct(col("a"))
    if not invalid_upstream:
        expression = expression + lit(5)
    with mock.patch.object(
        session, "_get_result_attributes", wraps=session._get_result_attributes
    ) as describe:
        with pytest.raises(SnowparkSQLException) as ex:
            flatten_line = Utils.get_current_line_number_sys() + 1
            df.flatten(expression)
    assert "Invalid argument types for function '+'" in str(ex.value)
    assert _mapped_lines(ex) == [
        upstream_line if invalid_upstream else flatten_line
    ], ex.value.debug_context
    # The error is from the construction-time describe, not a subsequent collect.
    assert describe.called
    submitted_query = describe.call_args.args[0]
    if invalid_upstream:
        assert "ARRAY_CONSTRUCT(1)" in submitted_query.upper(), submitted_query
    else:
        assert "FLATTEN" in submitted_query.upper()
        assert "ARRAY_CONSTRUCT" in submitted_query.upper()
    for container, original, nodes in snapshots:
        assert container.df_trace_nodes is original
        assert list(container.df_trace_nodes or []) == nodes


@pytest.mark.parametrize("simplifier", [False, True])
@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("trace_enabled", [False, True])
@pytest.mark.parametrize("conflicting_name", [False, True])
def test_flatten_provenance_valid_controls(
    session, monkeypatch, flatten_ast, simplifier, cte, trace_enabled, conflicting_name
):
    monkeypatch.setattr(session, "sql_simplifier_enabled", simplifier)
    monkeypatch.setattr(session, "_cte_optimization_enabled", cte)
    context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=trace_enabled
    )
    name = "value" if conflicting_name else "a"
    df = session.create_dataframe([(1,)], schema=[name])
    original_nodes = list(df._plan.df_trace_nodes or [])
    result = df.flatten(array_construct(lit(1)))
    rows = result.collect()
    assert len(rows) == 1
    assert rows[0][0] == 1
    assert rows[0]["VALUE"] == "1"
    assert len(set(result.columns)) == len(result.columns) == 7
    assert list(df._plan.df_trace_nodes or []) == original_nodes
    assert df.collect() == [Row(1)]
    if not trace_enabled:
        assert result._trace_node is None
        with pytest.raises(SnowparkSQLException) as ex:
            df.flatten(array_construct(col(name)) + lit(5))
        assert not ex.value.debug_context


@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("ast", [False, True])
def test_in_subquery_upstream_error(session, simplifier, cte, ast):
    original_cte = session.cte_optimization_enabled
    original_ast = session.ast_enabled
    try:
        session.cte_optimization_enabled = cte
        set_ast_state(AstFlagSource.TEST, ast)
        data = session.create_dataframe([[1, 2]], schema=["a", "b"])
        culprit = data.filter((array_construct(col("b")) + lit(5)) > 0)
        line = Utils.get_current_line_number_sys() - 1
        # Keep schema inference for the IN operand valid with either simplifier setting.
        subquery = data.select(col("a").alias("c"))
        result = culprit.filter(col("a").in_(subquery))
        with session.query_history(include_error=True) as history:
            with pytest.raises(SnowparkSQLException) as ex:
                result.collect()
        assert _mapped_lines(ex) == [line]
        assert ex.value.sfqid == history.queries[-1].query_id
        assert ex.value.query.strip() == history.queries[-1].sql_text.strip()
        assert not re.search(r"(?m)^-- [0-9a-f-]{36}$", ex.value.query)
    finally:
        set_ast_state(AstFlagSource.TEST, original_ast)
        session.cte_optimization_enabled = original_cte


@pytest.mark.parametrize("cte", [False, True])
@pytest.mark.parametrize("ast", [False, True])
@pytest.mark.parametrize(
    "operation", ["group_by", "agg", "distinct", "pivot", "select", "union"]
)
def test_in_subquery_no_marker_leaks(session, simplifier, cte, ast, operation):
    original_cte = session.cte_optimization_enabled
    original_ast = session.ast_enabled
    original_tracing = context._enable_trace_sql_errors_to_dataframe
    try:
        session.cte_optimization_enabled = cte
        set_ast_state(AstFlagSource.TEST, ast)
        results = []
        for tracing in (False, True):
            context.configure_development_features(
                enable_trace_sql_errors_to_dataframe=tracing
            )
            data = session.create_dataframe(
                [[1, 2, "x,y"], [3, -4, "z"]], schema=["a", "b", "s"]
            )
            filtered = data.filter(col("a").in_(data.select("a")))
            if operation == "group_by":
                result = filtered.group_by("a").agg(sum("b"))
            elif operation == "agg":
                result = filtered.agg(sum("b"))
            elif operation == "distinct":
                result = filtered.distinct()
            elif operation == "pivot":
                result = filtered.pivot("s", ["x,y", "z"]).agg(sum("b"))
            elif operation == "select":
                result = filtered.select("a")
            else:
                result = filtered.union_all(filtered)
            sqls = [result._plan.schema_query, *result.queries["queries"]]
            with session.query_history() as history:
                rows = result.collect()
            sqls.extend(query.sql_text for query in history.queries)
            assert all(not re.search(r"(?m)^-- [0-9a-f-]{36}$", sql) for sql in sqls)
            results.append(sorted(map(repr, rows)))
        assert results[0] == results[1]
    finally:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=original_tracing
        )
        set_ast_state(AstFlagSource.TEST, original_ast)
        session.cte_optimization_enabled = original_cte


def test_python_source_location_in_sql_error(session):
    df = session.create_dataframe([[1, 2], [3, 4]], schema=["a", "b"])
    df1 = df.select(col("a").alias("x"), col("b").alias("y"))
    df2 = df1.select(col("x") + col("a"))
    with pytest.raises(SnowparkSQLException) as ex:
        df2.collect()
    assert _mapped_lines(ex) == [src('df1.select(col("x") + col("a"))').line]


def _mapped_lines(ex) -> list:
    """The lines of this file that the debug context maps the SQL error to."""
    return [
        start
        for filename, start, _ in mapped_source_locations(str(ex.value.debug_context))
        if filename == __file__
    ]


@pytest.fixture(params=[True, False], ids=["multiline", "singleline"])
def multiline(request, session):
    original = session._generate_multiline_queries
    if request.param:
        session._enable_multiline_queries()
    else:
        session._disable_multiline_queries()
    yield request.param
    if original:
        session._enable_multiline_queries()
    else:
        session._disable_multiline_queries()


def test_sql_error_maps_to_operation_of_its_subquery(session, multiline):
    """An operation that wraps the previous ones in a subquery is reported alone, not
    with the operations of the subquery (SNOW-4412764)."""
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    bad = sql_expr("TO_DATE(a, b, a, b)")
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.with_column("c", col("a") + 1)
    df = df.with_column("d", bad)
    line = Utils.get_current_line_number_sys() - 1
    df = df.with_column("e", col("a") * 2)
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    assert _mapped_lines(ex) == [line]


def test_sql_error_in_case_expression(session, multiline):
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    bad = sql_expr("TO_DATE(a, b, a, b)")
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.with_column("c", col("a") + 1)
    df = df.with_column("k", when(col("a") > 0, bad).otherwise(lit(None)))
    line = Utils.get_current_line_number_sys() - 1
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    assert _mapped_lines(ex) == [line]


def test_sql_error_in_flattened_operations(session, multiline):
    """Operations that the SQL simplifier flattens into one SELECT share the statement; the
    error is mapped to the one that wrote the part of it with the error (SNOW-2688933).
    """
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    bad = sql_expr("TO_DATE(a, b, a, b)")
    first = Utils.get_current_line_number_sys() + 1
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.select("a", "b")
    df = df.filter(col("a") > 0)
    df = df.filter(bad.is_not_null())
    df = df.sort(col("a"))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    assert _mapped_lines(ex) == [first + 3]


def test_sql_error_in_flattened_projection(session, multiline):
    """A column added after a filter that was flattened into the same SELECT (SNOW-2688933)."""
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.filter(col("a") > 0)
    df = df.with_column("c", sql_expr("UPPER(b, a)"))
    line = Utils.get_current_line_number_sys() - 1
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    assert _mapped_lines(ex) == [line]


def test_sql_error_in_flattened_unchanged_column(session, multiline):
    """A column kept by a later select is mapped to the operation that added it."""
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.with_column("c", sql_expr("UPPER(b, a)"))
    line = Utils.get_current_line_number_sys() - 1
    df = df.select("a", "c")
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    assert _mapped_lines(ex) == [line]


def test_sql_error_in_flattened_filters(session, multiline):
    """The filter with the error among the filters flattened into one WHERE clause."""
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.filter(col("a") > 0)
    df = df.filter(sql_expr("UPPER(b, a)") == "x")
    line = Utils.get_current_line_number_sys() - 1
    df = df.filter(col("a") < 9)
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    assert _mapped_lines(ex) == [line]


def test_sql_error_in_flattened_sort(session, multiline):
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.filter(col("a") > 0)
    df = df.sort(sql_expr("UPPER(b, a)"))
    line = Utils.get_current_line_number_sys() - 1
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    assert _mapped_lines(ex) == [line]


@pytest.mark.parametrize("tracing_enabled", [False, True])
def test_clause_metadata_follows_global_setting(session, tracing_enabled):
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    context.configure_development_features(
        enable_trace_sql_errors_to_dataframe=tracing_enabled
    )
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    projected = df.select("a", "b")
    filtered = projected.filter(col("a") > 0)
    sorted_df = filtered.sort("b")
    for result in (df, projected, filtered, sorted_df):
        statement = result._select_statement
        if not tracing_enabled:
            assert statement._projection_nodes is None
            assert statement._where_nodes is None
            assert statement._order_by_nodes is None
    if tracing_enabled:
        assert projected._select_statement._projection_nodes is not None
        assert filtered._select_statement._where_nodes is not None
        assert sorted_df._select_statement._order_by_nodes is not None


@pytest.mark.parametrize("text", ["ascii", "\u00e9", "\u4e2d", "\U00010400"])
def test_flattened_projection_mapping_after_unicode(session, multiline, text):
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.with_column("text", lit(text))
    df = df.with_column("bad", sql_expr("UPPER(b, a)"))
    line = Utils.get_current_line_number_sys() - 1
    with pytest.raises(SnowparkSQLException) as ex:
        # Without the simplifier, this operation may describe the failing input.
        df = df.with_column("last", lit(2))
        df.collect()
    assert _mapped_lines(ex) == [line]


def test_flattened_filters_mapping_after_double_slash_comment(session, multiline):
    """Snowflake treats ``//`` as a line comment: its text must not split the clauses."""
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.filter(sql_expr("a > 0 // , FROM t WHERE it's\n"))
    df = df.filter(sql_expr("UPPER(b, a)") == "x")
    line = Utils.get_current_line_number_sys() - 1
    df = df.filter(col("a") < 9)
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    assert _mapped_lines(ex) == [line]


@pytest.mark.parametrize("operation", ["copy", "star", "reorder", "filter", "sort"])
@pytest.mark.parametrize("cache_before", [False, True])
def test_flattened_projection_owner_survives_later_operations(
    session, multiline, operation, cache_before
):
    from copy import copy

    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.with_column("c", sql_expr("UPPER(b, a)"))
    line = Utils.get_current_line_number_sys() - 1
    if cache_before:
        _ = df.queries
    if operation == "copy":
        df = copy(df)
    elif operation == "star":
        df = df.select("*")
    elif operation == "reorder":
        df = df.select("c", "a")
    elif operation == "filter":
        df = df.filter(col("a") > 0)
    else:
        df = df.sort("a")
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    assert _mapped_lines(ex) == [line]


@pytest.mark.parametrize("clause", ["projection", "where", "order_by"])
@pytest.mark.parametrize("trace_during_copy", [False, True])
def test_clause_mapping_after_debug_and_layout_toggle(
    session, multiline, clause, trace_during_copy
):
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    if clause == "projection":
        df = df.with_column("c", sql_expr("UPPER(b, a)"))
        line = Utils.get_current_line_number_sys() - 1
    elif clause == "where":
        df = df.filter(sql_expr("UPPER(b, a)") == "x")
        line = Utils.get_current_line_number_sys() - 1
    else:
        df = df.sort(sql_expr("UPPER(b, a)"))
        line = Utils.get_current_line_number_sys() - 1
    _ = df.queries
    original_trace = context._enable_trace_sql_errors_to_dataframe
    try:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=trace_during_copy
        )
        df = df.limit(5)
    finally:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=original_trace
        )
    if multiline:
        session._disable_multiline_queries()
    else:
        session._enable_multiline_queries()
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    # A plan built while tracing is off has no line intervals. Enabling tracing
    # later must preserve the SQL exception, without inventing a location.
    assert _mapped_lines(ex) == ([line] if trace_during_copy else [])


@pytest.mark.parametrize("operation", ["alias", "star", "bound_star", "quoted_alias"])
def test_filter_owner_survives_projection_changes(session, multiline, operation):
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.filter(sql_expr("UPPER(b, a)") == "x")
    line = Utils.get_current_line_number_sys() - 1
    expected_lines = [line]
    with pytest.raises(SnowparkSQLException) as ex:
        # Resolving bound columns may describe the input before collect().
        if operation == "alias":
            # Without a SelectStatement, the alias copy shares the trace-node list.
            alias_line = Utils.get_current_line_number_sys() + 3
            if not session.sql_simplifier_enabled:
                expected_lines.append(alias_line)
            df = df.alias("T").select(col("T", "a"))
        elif operation == "star":
            df = df.select("*")
        elif operation == "bound_star":
            df = df.select(df["*"])
        else:
            df = df.select(col("a").alias('"WHERE, FROM"'), "b")
        df.collect()
    assert _mapped_lines(ex) == expected_lines


@pytest.mark.parametrize(
    "parser_error", [ValueError, TypeError, RecursionError, RuntimeError]
)
def test_clause_parser_failure_preserves_sql_exception(
    session, multiline, monkeypatch, parser_error
):
    from snowflake.snowpark._internal import debug_utils

    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.with_column("bad", sql_expr("UPPER(b, a)"))
    parsed_sql = []

    def broken_parser(sql):
        parsed_sql.append(sql)
        raise parser_error("diagnostic parser failed")

    monkeypatch.setattr(debug_utils, "_clause_tokens", broken_parser)
    with pytest.raises(SnowparkSQLException, match="too many arguments") as ex:
        df.collect()
    assert parsed_sql
    assert ex.value.sql_error_code == 939


def test_reused_filter_predicate_keeps_broader_mapping(session, multiline):
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    predicate = sql_expr("UPPER(b, a)") == "x"
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.filter(predicate)
    first = Utils.get_current_line_number_sys() - 1
    df = df.filter(predicate)
    second = Utils.get_current_line_number_sys() - 1
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    assert {first, second}.issubset(_mapped_lines(ex))


def test_lifted_sort_keeps_original_trace_owner(session, multiline, monkeypatch):
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    monkeypatch.setattr(context, "_is_snowpark_connect_compatible_mode", True)
    monkeypatch.setattr(context, "_snowpark_connect_flatten_select_after_sort", True)
    df = session.create_dataframe([(1, "a")], schema=["a", "b"])
    df = df.sort(col("a"))
    sort_line = Utils.get_current_line_number_sys() - 1
    owner = df._select_statement._order_by_nodes[1][0]
    selected = df.select((col("a") + 1).alias("a"), "b")
    statement = selected._select_statement
    assert statement.order_by is not None
    assert statement._order_by_nodes[1][0] is owner
    assert statement._order_by_nodes[1][0] is not selected._trace_node

    from snowflake.snowpark._internal.debug_utils import (
        get_python_source_from_sql_error,
    )

    # Use the actual generated SQL: the server error is synthetic, not the lifted sort.
    plan = selected._plan
    executed_sql = plan.queries[-1].sql.strip()
    assert executed_sql.upper().count("SELECT") >= 2
    outer_order_by = executed_sql.upper().rindex("ORDER BY")
    offset = executed_sql.index('"A"', outer_order_by)
    sql_line = executed_sql[:offset].count("\n")
    position = offset - executed_sql.rfind("\n", 0, offset) - 1
    message = get_python_source_from_sql_error(
        plan,
        f"SQL compilation error: error line {sql_line + 1} at position {position}\ninvalid identifier 'A'",
        executed_sql,
    )
    assert mapped_source_locations(message) == [(__file__, sort_line, sort_line)]


def test_sql_error_of_another_query_reports_all_operations(session, multiline):
    """The schema query run when the join is created has other lines than the sql of the
    plan, so all the operations of the matched plan are reported."""
    bad = sql_expr("TO_DATE(a, b, a, b)")
    first = Utils.get_current_line_number_sys() + 1
    left = session.create_dataframe([(1, "a")], schema=["a", "b"])
    left = left.with_column("x", bad)
    right = session.create_dataframe([(1, "z")], schema=["a", "y"])
    with pytest.raises(SnowparkSQLException) as ex:
        left.join(right, left["a"] == right["a"])
    if session.sql_simplifier_enabled:
        assert _mapped_lines(ex) == [first, first + 1, first + 4]
    else:
        # Without the simplifier the join resolves the schema of ``left`` with the sql
        # of its own plan, so the line maps precisely to the failing operation.
        assert _mapped_lines(ex) == [first + 1]


def test_python_source_location_in_session_sql(session):
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    df3 = session.sql(
        "SELECT a, b, c + '5' AS invalid_operation FROM (select 1 as a, 2 as b, array_construct(1, 2, 3) as c) WHERE a > 0"
    )
    with pytest.raises(SnowparkSQLException) as ex:
        df3.show()
    call = src("session.sql...")
    assert mapped_source_locations(str(ex.value.debug_context)) == [
        (call.path, call.line, call.position[2])
    ]


def test_join_ambiguous_column_error(session):
    df1 = session.create_dataframe([[1, "a"], [2, "b"]], schema=["id", "value"])
    df2 = session.create_dataframe([[1, "x"], [2, "y"]], schema=["id", "data"])
    joined = df1.join(df2, df1["id"] == df2["id"])
    df_error = joined.select(col("id"))
    with pytest.raises(SnowparkSQLException) as ex:
        df_error.collect()
    assert _mapped_lines(ex) == [src('joined.select(col("id"))').line]


def test_window_function_error(session):
    df = session.create_dataframe(
        [[1, 10], [2, 20], [3, 30]], schema=["group_id", "value"]
    )
    window_spec = Window.partition_by("nonexistent_column").order_by("value")
    df_error = df.select(col("value"), sum(col("value")).over(window_spec))
    with pytest.raises(SnowparkSQLException) as ex:
        df_error.collect()
    assert _mapped_lines(ex) == [src("df.select...").line]


def test_invalid_identifier_error_message(session):
    # we reuse tests from test_snowflake_plan_suite.py since AST is not enabled in that test suite
    df = session.create_dataframe([[1, 2, 3]], schema=['"abc"', '"abd"', '"def"'])
    with pytest.raises(SnowparkSQLException) as ex:
        df.select("abc").collect()
    assert ex.value.sql_error_code == 904
    assert "invalid identifier 'ABC'" in str(ex.value)
    assert (
        "There are existing quoted column identifiers: ['\"abc\"', '\"abd\"', '\"def\"']"
        in str(ex.value)
    )
    assert "Do you mean '\"abc\"'?" in str(ex.value)
    assert "\nDataFrame operation that produced the failing SQL:\n" in str(ex.value)
    line_number = Utils.get_current_line_number_sys()
    assert _mapped_lines(ex) == [line_number - 9]

    with pytest.raises(SnowparkSQLException) as ex:
        df.select("_ab").collect()
    assert "invalid identifier '_AB'" in str(ex.value)
    assert (
        "There are existing quoted column identifiers: ['\"abc\"', '\"abd\"', '\"def\"']"
        in str(ex.value)
    )
    assert "Do you mean '\"abd\"' or '\"abc\"'?" in str(ex.value)
    assert "\nDataFrame operation that produced the failing SQL:\n" in str(ex.value)
    line_number = Utils.get_current_line_number_sys()
    assert _mapped_lines(ex) == [line_number - 8]

    with pytest.raises(SnowparkSQLException) as ex:
        df.select('"abC"').collect()
    assert "invalid identifier '\"abC\"'" in str(ex.value)
    assert (
        "There are existing quoted column identifiers: ['\"abc\"', '\"abd\"', '\"def\"']"
        in str(ex.value)
    )
    assert "Do you mean" not in str(ex.value)
    assert "\nDataFrame operation that produced the failing SQL:\n" in str(ex.value)
    line_number = Utils.get_current_line_number_sys()
    assert _mapped_lines(ex) == [line_number - 8]

    df = session.create_dataframe([list(range(20))], schema=[str(i) for i in range(20)])
    with pytest.raises(
        SnowparkSQLException, match="There are existing quoted column identifiers:*..."
    ) as ex:
        df.select("20").collect()
    assert "\nDataFrame operation that produced the failing SQL:\n" in str(ex.value)
    line_number = Utils.get_current_line_number_sys()
    assert _mapped_lines(ex) == [line_number - 2]

    df = session.create_dataframe([1, 2, 3], schema=["A"])
    with pytest.raises(
        SnowparkSQLException, match="There are existing quoted column identifiers:*..."
    ) as ex:
        df.select("B").schema
    assert "There are existing quoted column identifiers: ['\"A\"']" in str(ex.value)
    assert "\nDataFrame operation that produced the failing SQL:\n" in str(ex.value)
    line_number = Utils.get_current_line_number_sys()
    assert _mapped_lines(ex) == [line_number - 3]


@pytest.fixture(params=[True, False], ids=["simplifier", "no_simplifier"])
def simplifier(request, session):
    original = session.sql_simplifier_enabled
    session.sql_simplifier_enabled = request.param
    yield
    session.sql_simplifier_enabled = original


def _line_less_error(ex) -> str:
    assert "SQL compilation error:" in str(ex.value)
    assert "error line" not in str(ex.value)
    return str(ex.value)


def _assert_maps_to(df, line):
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    _line_less_error(ex)
    assert _mapped_lines(ex) == [line]


def test_line_less_error_join_using(session, simplifier):
    """A join USING a column that its left side does not have reports no error line: the
    join is reported, not the operations before it that removed or renamed the column.
    """
    lookup = session.create_dataframe([(1, "Animal")], schema=["type", "category"])

    # an unrelated dataframe dropped its own TYPE column
    other = session.create_dataframe([(1, 2)], schema=["ID", "TYPE"]).select("ID")
    base = session.create_dataframe([(1, 3)], schema=["ID", "KIND"]).join(other, "ID")
    line = Utils.get_current_line_number_sys() + 1
    _assert_maps_to(base.join(lookup, on="TYPE"), line)

    # TYPE was aggregated away
    df = session.create_dataframe([(1, 2)], schema=["ID", "TYPE"])
    agg = df.group_by("ID").agg(sum("TYPE").alias("S"))
    line = Utils.get_current_line_number_sys() + 1
    _assert_maps_to(agg.join(lookup, on="TYPE"), line)

    # the join renamed the TYPE columns of both sides
    a = session.create_dataframe([(1, 2)], schema=["ID", "TYPE"])
    b = session.create_dataframe([(1, 3)], schema=["ID", "TYPE"])
    joined = a.join(b, a["ID"] == b["ID"])
    line = Utils.get_current_line_number_sys() + 1
    _assert_maps_to(joined.join(lookup, on="TYPE"), line)


def test_line_less_error_ticket_example(session):
    """The cast removed TYPE. With the SQL simplifier the join USING reports no error line."""
    session.sql_simplifier_enabled, original = True, session.sql_simplifier_enabled
    try:
        df = session.create_dataframe([("cat", "1")], schema=["object", "type"])
        lookup = session.create_dataframe([(1, "Animal")], schema=["type", "category"])
        normalized = df.select("OBJECT", df.TYPE.cast(IntegerType()))
        filtered = normalized.where(col("TYPE") < 3)
        line = Utils.get_current_line_number_sys() + 1
        _assert_maps_to(filtered.join(lookup, on="TYPE"), line)
    finally:
        session.sql_simplifier_enabled = original


@pytest.mark.parametrize("wrap_join", [False, True], ids=["top", "child"])
def test_line_less_error_with_bind_parameters(session, simplifier, wrap_join):
    left = session.sql("select ? as ID", params=[7])
    right = session.sql("select ? as TYPE", params=[7])
    join_line = Utils.get_current_line_number_sys() + 1
    joined = left.join(right, on="TYPE")
    result = joined.select("ID") if wrap_join else joined
    _assert_maps_to(result, join_line)


def test_line_less_error_in_child(session, simplifier):
    """The failing join is wrapped by later operations: only the join is reported."""
    lookup = session.create_dataframe([(1, "Animal")], schema=["type", "category"])
    df = session.create_dataframe([(1, 2)], schema=["ID", "V"])
    join_line = Utils.get_current_line_number_sys() + 1
    joined = df.join(lookup, on="TYPE")
    result = joined.select("ID").filter(col("ID") > 0)
    with pytest.raises(SnowparkSQLException) as ex:
        result.collect()
    _line_less_error(ex)
    assert _mapped_lines(ex) == [join_line]


def test_line_less_error_set_operation(session, simplifier):
    """A set operation whose branches have different numbers of columns reports no error
    line: the union is reported. With the SQL simplifier, the select and filter on top of it
    are part of the same SQL statement and are reported too."""
    a = session.create_dataframe([(1,)], schema=["A"])
    b = session.create_dataframe([(1, 2)], schema=["A", "B"]).filter(col("A") > 0)
    union_line = Utils.get_current_line_number_sys() + 1
    union = a.union_all(b)
    result = union.select("A").filter(col("A") > 0)
    with pytest.raises(SnowparkSQLException) as ex:
        result.collect()
    assert "invalid number of result columns" in _line_less_error(ex)
    expected = (
        [union_line, union_line + 1] if session.sql_simplifier_enabled else [union_line]
    )
    assert _mapped_lines(ex) == expected


def test_line_less_error_while_building(session):
    """The error is raised while the union is built, by the schema query of its first branch:
    no other line than the failing join is reported."""
    lookup = session.create_dataframe([(1, "Animal")], schema=["type", "category"])
    first_line = Utils.get_current_line_number_sys() + 1
    first = session.create_dataframe([(1, 2)], schema=["ID", "V"]).join(
        lookup, on="TYPE"
    )
    second = session.create_dataframe([(3, 4)], schema=["ID", "V"])
    with pytest.raises(SnowparkSQLException) as ex:
        first.union_all(second).collect()
    _line_less_error(ex)
    assert set(_mapped_lines(ex)) <= {first_line}


def test_line_less_error_not_verified(session):
    """A child that needs queries that run before it cannot be compiled on its own: nothing
    is reported, and the lineage trace is still added."""
    lookup = session.create_dataframe([(1, "Animal")], schema=["type", "category"])
    # Large enough to be loaded into a temporary table by queries that run before it.
    large = session.create_dataframe([(i, i) for i in range(1000)], schema=["ID", "V"])
    joined = large.join(lookup, on="TYPE")
    context.configure_development_features(enable_dataframe_trace_on_error=True)
    try:
        with pytest.raises(SnowparkSQLException) as ex:
            joined.collect()
    finally:
        context.configure_development_features(enable_dataframe_trace_on_error=False)
    _line_less_error(ex)
    assert _mapped_lines(ex) == []
    assert "Trace of the most recent dataframe operations" in str(ex.value)


def test_line_less_error_describe_limit(session, monkeypatch):
    from snowflake.snowpark._internal import debug_utils

    monkeypatch.setattr(debug_utils, "_MAX_LINE_LESS_ERROR_DESCRIBES", 0)
    lookup = session.create_dataframe([(1, "Animal")], schema=["type", "category"])
    joined = session.create_dataframe([(1, 2)], schema=["ID", "V"]).join(
        lookup, on="TYPE"
    )
    with pytest.raises(SnowparkSQLException) as ex:
        joined.collect()
    _line_less_error(ex)
    assert ex.value.debug_context in (None, "")


def test_line_less_error_feature_off_issues_no_describe(session):
    context.configure_development_features(enable_trace_sql_errors_to_dataframe=False)
    lookup = session.create_dataframe([(1, "Animal")], schema=["type", "category"])
    joined = session.create_dataframe([(1, 2)], schema=["ID", "V"]).join(
        lookup, on="TYPE"
    )
    with session.query_history(include_describe=True, include_error=True) as history:
        with pytest.raises(SnowparkSQLException) as ex:
            joined.collect()
    _line_less_error(ex)
    assert "Additional Debug Information" not in str(ex.value)
    # only the failing query itself
    assert len(history.queries) == 1


def test_invalid_identifier_in_filter_on_table(session):
    table_name = Utils.random_table_name()
    session.create_dataframe([(1, 2)], schema=["a", "b"]).write.save_as_table(
        table_name, table_type="temp"
    )
    try:
        filter_line = Utils.get_current_line_number_sys() + 1
        df = session.table(table_name).filter(col("c") > 1)
        with pytest.raises(SnowparkSQLException) as ex:
            df.collect()
        assert "invalid identifier 'C'" in str(ex.value)
        assert _mapped_lines(ex) == [filter_line]
    finally:
        Utils.drop_table(session, table_name)


def test_invalid_identifier_select_of_dropped_column(session):
    df = session.create_dataframe([(1, 2)], schema=["a", "b"])
    select_line = Utils.get_current_line_number_sys() + 1
    df = df.drop("b").select("b")
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    assert "invalid identifier 'B'" in str(ex.value)
    assert _mapped_lines(ex) == [select_line]


@pytest.mark.parametrize(
    "scenario",
    [
        "chain",
        "leaf",
        "alias",
        "self_join",
        "two_references",
        "qualified",
        "quoted",
        "raw",
        "view",
        "eager",
        "off",
    ],
)
def test_missing_object_reference_after_drop(session, multiline, scenario):
    """Build successfully before dropping the source; diagnose only the failed action."""
    name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    if scenario == "quoted":
        name = f'"{name}.mixed"'
    if scenario == "qualified":
        name = f"{session.get_current_database()}.{session.get_current_schema()}.{name}"
    view_name = Utils.random_name_for_temp_object(TempObjectType.VIEW)
    session.sql(f"create temporary table {name} (A int)").collect()
    try:
        if scenario == "view":
            session.sql(
                f"create temporary view {view_name} as select * from {name}"
            ).collect()
        reference_line = Utils.get_current_line_number_sys() + 1
        table = session.table(view_name if scenario == "view" else name)
        if scenario == "raw":
            table = session.sql(f"select * from {name}")
        if scenario == "alias":
            table = table.alias("source")
        if scenario in ("self_join", "two_references"):
            right = copy.copy(table) if scenario == "self_join" else session.table(name)
            table = table.join(right, "A")
        chain = (
            table
            if scenario in ("leaf", "eager")
            else table.filter(col("A") > 0).select("A").sort("A")
        )
        if scenario != "eager":
            assert chain.collect() == []
        session.sql(f"drop table {name}").collect()
        if scenario == "off":
            context.configure_development_features(
                enable_trace_sql_errors_to_dataframe=False
            )
        with session.query_history(
            include_describe=True, include_error=True
        ) as history, mock.patch.object(
            session._conn, "_run_new_describe", wraps=session._conn._run_new_describe
        ) as describe:
            with pytest.raises(
                SnowparkSQLException,
                match="does not exist",
            ) as ex:
                if scenario == "eager":
                    chain.select("A").collect()
                else:
                    chain.collect()
        # No diagnostic describe, catalog lookup, or speculative query is allowed.
        # Failed describes are not recorded by query_history.
        eager_describe = scenario == "eager" and session.sql_simplifier_enabled
        assert describe.call_count == int(eager_describe)
        assert len(history.queries) == int(not eager_describe), history.queries
        if eager_describe:
            assert name in describe.call_args.args[1]
        else:
            assert history.queries[0].query_id == ex.value.sfqid
            assert (view_name if scenario == "view" else name) in history.queries[
                0
            ].sql_text
        if scenario in ("raw", "view", "two_references", "off"):
            assert "Missing object '" not in str(ex.value.debug_context)
        else:
            # Missing-object context keeps its own "<file>: line N" format.
            missing_lines = [
                int(line)
                for line in re.findall(
                    r"Missing object '[^']*' corresponds to Python source at "
                    + re.escape(__file__)
                    + r": lines? (\d+)",
                    str(ex.value.debug_context),
                )
            ]
            assert missing_lines == [reference_line], str(ex.value.debug_context)
    finally:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=True
        )
        session.sql(f"drop view if exists {view_name}").collect()
        session.sql(f"drop table if exists {name}").collect()


def test_missing_table_with_session_table(session):
    with pytest.raises(SnowparkSQLException) as ex:
        session.table("NON_EXISTENT_TABLE").collect()

    assert "Missing object 'NON_EXISTENT_TABLE' corresponds to Python source" in str(
        ex.value.debug_context
    )
    line_number = Utils.get_current_line_number_sys()
    assert f"line {line_number - 5}" in str(ex.value)


def test_missing_table_context_with_session_sql(session):
    with pytest.raises(SnowparkSQLException) as ex:
        session.sql("SELECT * FROM NON_EXISTENT_TABLE").collect()

    assert "Missing object '" not in str(ex.value.debug_context)


@pytest.mark.parametrize(
    "operation_name,operation_func",
    [
        (
            "select",
            lambda session: session.table("NON_EXISTENT_TABLE")
            .schema("a", "b")
            .select(col("a")),
        ),
        (
            "filter",
            lambda session: session.table("NON_EXISTENT_TABLE")
            .schema("a", "b")
            .filter(col("a") > 0),
        ),
        (
            "sort",
            lambda session: session.table("NON_EXISTENT_TABLE")
            .schema("a", "b")
            .sort(col("a")),
        ),
        (
            "group_by",
            lambda session: session.table("NON_EXISTENT_TABLE")
            .schema("a", "b")
            .group_by(col("a")),
        ),
        (
            "join",
            lambda session: session.table("NON_EXISTENT_TABLE")
            .schema("a", "b")
            .join(
                session.create_dataframe([[1, 2]], schema=["x", "y"]),
                col("a") == col("x"),
            ),
        ),
        (
            "union",
            lambda session: session.table("NON_EXISTENT_TABLE")
            .schema("a", "b")
            .union(session.table("ANOTHER_NON_EXISTENT_TABLE")),
        ),
    ],
)
def test_missing_table_with_dataframe_operations(
    session, operation_name, operation_func
):
    """Test that missing table errors are traced properly across various DataFrame operations."""

    with pytest.raises(SnowparkSQLException) as ex:
        df = operation_func(session)
        df.collect()

    assert "Missing object 'NON_EXISTENT_TABLE' corresponds to Python source" in str(
        ex.value.debug_context
    ), f"Missing object trace not found for operation: {operation_name}"


@pytest.mark.parametrize(
    "operation_name,operation_func",
    [
        # from_ is a SelectableEntity (table)
        ("table_select", lambda t, session: t.select("A")),
        ("table_select_expr", lambda t, session: t.select((col("A") + 1).alias("B"))),
        ("table_select_chain", lambda t, session: t.select("A").select("A")),
        ("table_filter", lambda t, session: t.filter(col("A") > 0)),
        ("table_sort", lambda t, session: t.sort("A")),
        (
            "table_filter_then_select",
            lambda t, session: t.filter(col("A") > 0).select("A"),
        ),
        ("table_with_column", lambda t, session: t.with_column("B", col("A") + 1)),
        ("table_drop", lambda t, session: t.drop("A")),
        # from_ is a SetStatement
        ("union_then_select", lambda t, session: t.union(t).select("A")),
        # from_ is a SelectSnowflakePlan
        (
            "join_then_select",
            lambda t, session: t.join(session.table("NON_EXISTENT_TABLE"), "A").select(
                "A"
            ),
        ),
        ("limit_then_select", lambda t, session: t.limit(1).select("A")),
        # from_ is a SelectSQL
        (
            "sql_select",
            lambda t, session: session.sql("select * from NON_EXISTENT_TABLE").select(
                "A"
            ),
        ),
        (
            "sql_filter",
            lambda t, session: session.sql("select * from NON_EXISTENT_TABLE").filter(
                col("A") > 0
            ),
        ),
    ],
)
def test_missing_table_context_when_error_is_raised_during_construction(
    session, operation_name, operation_func
):
    """The describe that fails while building the dataframe must carry the same debug
    context as an error raised at collect(), whatever the kind of the inner `from_`."""
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    with pytest.raises(SnowparkSQLException) as ex:
        operation_func(session.table("NON_EXISTENT_TABLE"), session)

    if operation_name.startswith("sql_"):
        assert "Missing object '" not in str(ex.value.debug_context)
    else:
        assert (
            "Missing object 'NON_EXISTENT_TABLE' corresponds to Python source"
            in str(ex.value.debug_context)
        ), (f"Missing object context not found for operation: {operation_name}")


def test_missing_table_context_points_to_table_line_when_error_is_raised_during_construction(
    session,
):
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    with pytest.raises(SnowparkSQLException) as ex:
        line_number = Utils.get_current_line_number_sys()
        session.table("NON_EXISTENT_TABLE").select("A")

    assert f"line {line_number + 1}" in str(ex.value.debug_context)


@pytest.mark.parametrize(
    "scenario",
    [
        "substring",
        "raw",
        "lazy",
        "reordered",
        "same_line",
        "qualified",
        "quoted",
        "off",
    ],
)
def test_existing_object_reference_is_not_the_failing_invocation(
    session, multiline, scenario
):
    name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    target = name + "_ORDERS"
    df = session.range(1)
    prior_line = None
    if scenario == "quoted":
        target = f'"{name}.mixed"'
    if scenario == "qualified":
        target = [session.get_current_database(), session.get_current_schema(), target]
    sql_name = ".".join(target) if isinstance(target, list) else target
    try:
        if scenario == "substring":
            df.write.save_as_table(name, table_type="temp")
            prior_line = Utils.get_current_line_number_sys() + 1
            session.sql(f"create temp table {sql_name}(a int)").collect()
        elif scenario in ("raw", "lazy", "reordered", "off"):
            session.connection.cursor().execute(f"create temp table {sql_name}(a int)")
            if scenario == "lazy":
                prior_line = Utils.get_current_line_number_sys() + 1
                session.sql(f"create temp table {sql_name}(a int)")
            elif scenario == "reordered":
                pending = session.sql(f"create temp table {sql_name}(a int)")
                session.sql(f"create temp table {sql_name}(a int)")
        elif scenario == "same_line":

            def write():
                df.write.save_as_table(target, table_type="temp")

            prior_line = write.__code__.co_firstlineno + 1
            write()
        else:
            prior_line = Utils.get_current_line_number_sys() + 1
            df.write.save_as_table(target, table_type="temp")

        if scenario == "off":
            context.configure_development_features(
                enable_trace_sql_errors_to_dataframe=False
            )
        with session.query_history(
            include_describe=True, include_error=True
        ) as history:
            with pytest.raises(SnowparkSQLException, match="already exists") as ex:
                if scenario == "reordered":
                    pending.collect()
                elif scenario == "same_line":
                    write()
                else:
                    df.write.save_as_table(target, table_type="temp")
        assert ex.value.sfqid
        assert any(query.query_id == ex.value.sfqid for query in history.queries)
        assert "CREATE" in ex.value.query.upper()
        result = ex.value.debug_context
        if prior_line is None:
            assert not result
        else:
            assert "has an earlier recorded reference" in result
            assert f"line {prior_line}." in result
            assert "Recorded calls may be lazy or unsuccessful." in result
    finally:
        if scenario == "off":
            context.configure_development_features(
                enable_trace_sql_errors_to_dataframe=True
            )
        with session.connection.cursor() as cursor:
            cursor.execute(f"drop table if exists {sql_name}")
            cursor.execute(f"drop table if exists {name}")


@pytest.mark.parametrize(
    "scenario",
    [
        "identifier_literal",
        "identifier_bind",
        "identifier_quoted",
        "identifier_unquoted",
        "identifier_qualified",
        "quote",
        "double_quote",
        "quote_dot",
        "quote_apostrophe",
        "quote_spaces",
        "quote_qualified",
        "quote_case_negative",
        "quote_qualifier_negative",
        "quote_ambiguous",
    ],
)
def test_existing_object_target_and_server_spelling(session, multiline, scenario):
    df = session.range(1)
    name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    target = f'"{name}""mixed"'
    prior = target
    if scenario.startswith("identifier"):
        target = "IDENTIFIER"
        if scenario == "identifier_quoted":
            target = '"IDENTIFIER"'
        elif scenario != "identifier_unquoted":
            target = f"{session.get_current_database()}.{session.get_current_schema()}.IDENTIFIER"
        prior = target
    elif scenario == "double_quote":
        target = prior = f'"{name}""""mixed"'
    elif scenario == "quote_dot":
        target = prior = f'"{name}.dot""mixed"'
    elif scenario == "quote_apostrophe":
        target = prior = f'"{name}\'apostrophe""mixed"'
    elif scenario == "quote_spaces":
        target = prior = f'" {name}""mixed "'
    elif scenario == "quote_qualified":
        target = (
            f"{session.get_current_database()}.{session.get_current_schema()}.{target}"
        )
        prior = target
    elif scenario == "quote_case_negative":
        prior = target.upper()
    elif scenario == "quote_qualifier_negative":
        prior = f"OTHER_SCHEMA.{target}"
        target = (
            f"{session.get_current_database()}.{session.get_current_schema()}.{target}"
        )
    elif scenario == "quote_ambiguous":
        target = prior = f'"{name}"".""mixed"'
    expect_hint = scenario not in (
        "identifier_literal",
        "identifier_bind",
        "quote_case_negative",
        "quote_qualifier_negative",
        "quote_ambiguous",
    )
    from snowflake.snowpark._internal.df_trace import ObjectCreationRegistry

    original_registry = session._df_trace_registry
    session._df_trace_registry = ObjectCreationRegistry()
    with session.connection.cursor() as cursor:
        try:
            cursor.execute(f"CREATE TEMP TABLE {target}(a int)")
            if scenario == "identifier_literal":
                session.sql(f"CREATE TEMP TABLE IDENTIFIER('{name}_OTHER') (a int)")
            elif scenario == "identifier_bind":
                session.sql(
                    "CREATE TEMP TABLE IDENTIFIER(?) (a int)", params=[name + "_OTHER"]
                )
            else:
                prior_line = Utils.get_current_line_number_sys() + 1
                session.sql(f"CREATE TEMP TABLE {prior}(a int)")
            with session.query_history(
                include_describe=True, include_error=True
            ) as history:
                with pytest.raises(SnowparkSQLException, match="already exists") as ex:
                    df.write.save_as_table(target, table_type="temp")
            assert ex.value.sfqid
            assert any(query.query_id == ex.value.sfqid for query in history.queries)
            assert "CREATE" in ex.value.query.upper()
            result = ex.value.debug_context
            evidence = (ex.value.sfqid, ex.value.query, str(ex.value), history.queries)
            if expect_hint:
                assert f"line {prior_line}." in result, evidence
                assert "Recorded calls may be lazy or unsuccessful." in result
            else:
                assert not result, evidence
        finally:
            session._df_trace_registry = original_registry
            cursor.execute(f"DROP TABLE IF EXISTS {target}")


def test_existing_table_with_save_as_table(session):
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    df = session.create_dataframe([{"a": 1, "b": 2}])
    reference_line = Utils.get_current_line_number_sys() + 1
    df.write.save_as_table(table_name, mode="overwrite")
    with pytest.raises(SnowparkSQLException) as ex:
        df.write.save_as_table(table_name)

    assert f"Object '{table_name}' has an earlier recorded reference" in str(
        ex.value.debug_context
    )
    assert f"line {reference_line}." in str(ex.value.debug_context)

    Utils.drop_table(session, table_name)


@pytest.mark.parametrize(
    "create_sql_template,conflicting_sql_template,object_type",
    [
        (
            "CREATE TABLE {name} (a INT, b INT)",
            "CREATE TABLE {name} (a INT, b INT)",
            "TABLE",
        ),
        (
            "CREATE OR REPLACE TABLE {name} (a INT, b INT)",
            "CREATE TABLE {name} (a INT, b INT)",
            "TABLE",
        ),
        (
            "CREATE TEMP TABLE {name} (a INT, b INT)",
            "CREATE TEMP TABLE {name} (a INT, b INT)",
            "TABLE",
        ),
        (
            "CREATE TEMPORARY TABLE {name} (a INT, b INT)",
            "CREATE TEMPORARY TABLE {name} (a INT, b INT)",
            "TABLE",
        ),
        (
            "CREATE TABLE IF NOT EXISTS {name} (a INT, b INT)",
            "CREATE TABLE {name} (a INT, b INT)",
            "TABLE",
        ),
        (
            "CREATE VIEW {name} AS SELECT 1 AS a, 2 AS b",
            "CREATE VIEW {name} AS SELECT 3 AS a, 4 AS b",
            "VIEW",
        ),
        (
            "CREATE OR REPLACE VIEW {name} AS SELECT 1 AS a, 2 AS b",
            "CREATE VIEW {name} AS SELECT 3 AS a, 4 AS b",
            "VIEW",
        ),
        (
            "CREATE TEMP VIEW {name} AS SELECT 1 AS a, 2 AS b",
            "CREATE TEMP VIEW {name} AS SELECT 3 AS a, 4 AS b",
            "VIEW",
        ),
        (
            "CREATE VIEW IF NOT EXISTS {name} AS SELECT 1 AS a, 2 AS b",
            "CREATE VIEW {name} AS SELECT 3 AS a, 4 AS b",
            "VIEW",
        ),
        # Quoted table names
        (
            'CREATE TABLE "{name}" (a INT, b INT)',
            'CREATE TABLE "{name}" (a INT, b INT)',
            "TABLE",
        ),
        # Mixed quoted/unquoted (should still match)
        (
            'CREATE TABLE "{name}" (a INT, b INT)',
            "CREATE TABLE {name} (a INT, b INT)",
            "TABLE",
        ),
    ],
)
def test_existing_object_with_session_sql_create_statements(
    session, create_sql_template, conflicting_sql_template, object_type
):
    """Test that get_existing_object_context properly identifies objects created via session.sql() with various CREATE statement patterns."""
    if object_type == "TABLE":
        object_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    else:
        object_name = Utils.random_name_for_temp_object(TempObjectType.VIEW)

    session.sql(create_sql_template.format(name=object_name)).collect()
    # Second CREATE statement should fail with "already exists" error
    with pytest.raises(SnowparkSQLException) as ex:
        session.sql(conflicting_sql_template.format(name=object_name)).collect()

    expected_message = f"Object '{object_name}' has an earlier recorded reference"
    assert expected_message in str(
        ex.value.debug_context
    ), f"Expected message '{expected_message}' not found in debug context: {ex.value.debug_context}"
    if object_type == "TABLE":
        Utils.drop_table(session, object_name)
    else:
        Utils.drop_view(session, object_name)


def test_existing_object_with_schema_qualified_names(session):
    temp_table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    db = session.get_current_database()
    sc = session.get_current_schema()
    df = session.create_dataframe([{"a": 1, "b": 2}])
    reference_line = Utils.get_current_line_number_sys() + 1
    df.write.save_as_table([db, sc, temp_table_name], mode="overwrite")
    df2 = session.create_dataframe([{"a": 3, "b": 4}])
    with pytest.raises(SnowparkSQLException) as ex:
        df2.write.save_as_table([db, sc, temp_table_name], mode="errorifexists")

    db = db.strip('"')
    sc = sc.strip('"')
    expected_message = (
        f"Object '{db}.{sc}.{temp_table_name}' has an earlier recorded reference"
    )
    assert expected_message in str(ex.value.debug_context)
    assert f"line {reference_line}." in str(ex.value.debug_context)
    Utils.drop_table(session, temp_table_name)


def test_existing_object_with_schema_qualified_names_using_session_sql(session):
    temp_table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    db = session.get_current_database()
    sc = session.get_current_schema()
    reference_line = Utils.get_current_line_number_sys() + 1
    session.sql(f"CREATE TABLE {db}.{sc}.{temp_table_name} (a INT, b INT)").collect()

    with pytest.raises(SnowparkSQLException) as ex:
        session.sql(
            f"CREATE TABLE {db}.{sc}.{temp_table_name} (a INT, b INT)"
        ).collect()

    db = db.strip('"')
    sc = sc.strip('"')
    expected_message = (
        f"Object '{db}.{sc}.{temp_table_name}' has an earlier recorded reference"
    )
    assert expected_message in str(ex.value.debug_context)
    assert f"line {reference_line}." in str(ex.value.debug_context)
    Utils.drop_table(session, temp_table_name)


def test_existing_view_with_schema_qualified_names_using_session_sql(session):
    temp_view_name = Utils.random_name_for_temp_object(TempObjectType.VIEW)
    db = session.get_current_database()
    sc = session.get_current_schema()
    reference_line = Utils.get_current_line_number_sys() + 1
    session.sql(
        f"CREATE VIEW {db}.{sc}.{temp_view_name} AS SELECT 1 AS a, 2 AS b"
    ).collect()

    with pytest.raises(SnowparkSQLException) as ex:
        session.sql(
            f"CREATE VIEW {db}.{sc}.{temp_view_name} AS SELECT 3 AS a, 4 AS b"
        ).collect()

    db = db.strip('"')
    sc = sc.strip('"')
    expected_message = (
        f"Object '{db}.{sc}.{temp_view_name}' has an earlier recorded reference"
    )
    assert expected_message in str(ex.value.debug_context)
    assert f"lines {reference_line}-{reference_line + 2}." in str(
        ex.value.debug_context
    )
    Utils.drop_view(session, temp_view_name)


def test_existing_view_with_schema_qualified_names_using_dataframe_methods(session):
    temp_view_name = Utils.random_name_for_temp_object(TempObjectType.VIEW)
    db = session.get_current_database()
    sc = session.get_current_schema()
    df = session.create_dataframe([{"a": 1, "b": 2}])
    reference_line = Utils.get_current_line_number_sys() + 1
    df.create_temp_view([db, sc, temp_view_name])
    df2 = session.create_dataframe([{"a": 3, "b": 4}])
    with pytest.raises(SnowparkSQLException) as ex:
        df2.create_temp_view([db, sc, temp_view_name])

    db = db.strip('"')
    sc = sc.strip('"')
    expected_message = (
        f"Object '{db}.{sc}.{temp_view_name}' has an earlier recorded reference"
    )
    assert expected_message in str(ex.value.debug_context)
    assert f"line {reference_line}." in str(ex.value.debug_context)
    Utils.drop_view(session, temp_view_name)


def test_existing_table_with_dataframe_write_operations(session):
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    df1 = session.create_dataframe([{"a": 1, "b": 2}])
    reference_line = Utils.get_current_line_number_sys() + 1
    df1.write.save_as_table(table_name, mode="overwrite")
    df2 = session.create_dataframe([{"a": 3, "b": 4}])
    with pytest.raises(SnowparkSQLException) as ex:
        df2.write.save_as_table(table_name, mode="errorifexists")

    assert f"Object '{table_name}' has an earlier recorded reference" in str(
        ex.value.debug_context
    )
    assert f"line {reference_line}." in str(ex.value.debug_context)
    Utils.drop_table(session, table_name)


@pytest.mark.parametrize(
    "view_method",
    [
        "create_temp_view",
        "create_or_replace_view",
        "create_or_replace_temp_view",
    ],
)
def test_existing_view_with_all_dataframe_methods(session, view_method):
    """Test that get_existing_object_context works with all DataFrame view creation methods."""
    view_name = Utils.random_name_for_temp_object(TempObjectType.VIEW)
    df1 = session.create_dataframe([{"a": 1, "b": 2}])
    df2 = session.create_dataframe([{"a": 3, "b": 4}])
    getattr(df1, view_method)(view_name)

    if view_method == "create_or_replace_view":
        with pytest.raises(SnowparkSQLException) as ex:
            session.sql(f"CREATE VIEW {view_name} AS SELECT 5 AS a, 6 AS b").collect()
    elif view_method == "create_or_replace_temp_view":
        with pytest.raises(SnowparkSQLException) as ex:
            session.sql(
                f"CREATE TEMP VIEW {view_name} AS SELECT 5 AS a, 6 AS b"
            ).collect()
    else:
        with pytest.raises(SnowparkSQLException) as ex:
            getattr(df2, view_method)(view_name)

    assert f"Object '{view_name}' has an earlier recorded reference" in str(
        ex.value.debug_context
    ), f"Expected object reference not found in debug context for {view_method}: {ex.value.debug_context}"

    Utils.drop_view(session, view_name)


def _create_temp_table_sql(column_lines):
    """A multi-line non-select statement, so session.sql() runs it as a pre-action."""
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    return f"create or replace temp table {table_name} as\nselect\n" + ",\n".join(
        column_lines
    )


# Fails at SQL line 10, after the last line of the main query that RESULT_SCANs it.
_LONG_BAD_SQL_COLUMNS = [f"{i} as c{i}" for i in range(7)] + ["no_such_col as bad"]


def _pre_action_beyond_main_query_lines(session):
    sql = _create_temp_table_sql(_LONG_BAD_SQL_COLUMNS)
    sql_line = Utils.get_current_line_number_sys() + 1
    df = session.sql(sql)
    return df.filter(col("c0") > 1), [sql_line], []


def _pre_action_within_main_query_lines(session):
    # Fails at SQL line 5, which also exists in the main query.
    sql = _create_temp_table_sql(["1 as a", "2 as b", "no_such_col as bad"])
    sql_line = Utils.get_current_line_number_sys() + 1
    df = session.sql(sql)
    return df.filter(col("a") > 1), [sql_line], []


def _second_of_two_pre_actions(session):
    sql_ok = _create_temp_table_sql(["1 as a"])
    sql_bad = _create_temp_table_sql(["1 as b", "no_such_col as bad"])
    ok_line = Utils.get_current_line_number_sys() + 1
    df_ok = session.sql(sql_ok)
    bad_line = Utils.get_current_line_number_sys() + 1
    df_bad = session.sql(sql_bad)
    df = df_ok.cross_join(df_bad)
    assert len(df._plan.queries) == 3
    return df, [bad_line], [ok_line]


def _pre_action_repeated_by_cte(session):
    sql = _create_temp_table_sql(_LONG_BAD_SQL_COLUMNS)
    sql_line = Utils.get_current_line_number_sys() + 1
    df = session.sql(sql).filter(col("c0") > 1)
    return df.union_all(df), [sql_line], []


def _main_query_after_session_sql_pre_action(session):
    df = session.sql(_create_temp_table_sql(["1 as a"]))
    filter_line = Utils.get_current_line_number_sys() + 1
    df = df.filter(col("no_such_col") > 1)
    return df, [filter_line], []


def _main_query_after_large_local_data_pre_actions(session):
    df = session.create_dataframe([[1, 2], [3, 4], [5, 6]], schema=["a", "b"])
    select_line = Utils.get_current_line_number_sys() + 1
    df = df.select(col("a"), col("no_such_col"))
    assert len(df._plan.queries) > 1
    return df, [select_line], []


def _large_query_breakdown_partition(session):
    # The invalid column is deep in the plan, so it fails in a partition query that
    # runs before the last query, and maps to the operation in the partition.
    if not session.sql_simplifier_enabled:
        # without the simplifier, with_column resolves the schema eagerly and the
        # error is raised while the DataFrame is built, before any partition runs
        pytest.skip("SQL simplifier must be enabled for this test")
    df = session.create_dataframe([[1, 2]], schema=["a", "b"])
    filter_line = Utils.get_current_line_number_sys() + 1
    df = df.filter(col("no_such_col") > 0)
    for i in range(12):
        df = df.with_column("a", col("a") + lit(i)).filter(col("a") > i)
        df = df.union_all(df.select("a", "b"))
    assert len(df._plan.execution_queries[PlanQueryType.QUERIES]) > 1
    return df, [filter_line], []


@pytest.mark.parametrize(
    "build_df, session_settings",
    [
        (_pre_action_beyond_main_query_lines, {}),
        (_pre_action_beyond_main_query_lines, {"sql_simplifier_enabled": False}),
        (_pre_action_within_main_query_lines, {}),
        (_second_of_two_pre_actions, {}),
        (_pre_action_repeated_by_cte, {"cte_optimization_enabled": True}),
        (_main_query_after_session_sql_pre_action, {}),
        (_main_query_after_large_local_data_pre_actions, {}),
        (
            _large_query_breakdown_partition,
            {
                # with CTE optimization the plan is compiled into one query instead
                "cte_optimization_enabled": False,
                "large_query_breakdown_enabled": True,
                "_large_query_breakdown_complexity_bounds": (300, 600),
            },
        ),
    ],
)
def test_sql_error_in_query_before_or_after_pre_actions(
    session, build_df, session_settings
):
    # SNOW-4412768: an error raised by a query that runs before the last query of the
    # plan maps to the DataFrame operation that produced it.
    from snowflake.snowpark._internal.analyzer import analyzer

    original_settings = {name: getattr(session, name) for name in session_settings}
    original_threshold = analyzer.ARRAY_BIND_THRESHOLD
    try:
        for name, value in session_settings.items():
            setattr(session, name, value)
        analyzer.ARRAY_BIND_THRESHOLD = 2
        df, expected_lines, unexpected_lines = build_df(session)
        with pytest.raises(SnowparkSQLException) as ex:
            df.collect()
    finally:
        analyzer.ARRAY_BIND_THRESHOLD = original_threshold
        for name, value in original_settings.items():
            setattr(session, name, value)
    debug_context = str(ex.value.debug_context)
    if expected_lines is None:
        assert (
            "\nDataFrame operation that produced the failing SQL:\n"
            not in debug_context
        )
        return
    assert "\nDataFrame operation that produced the failing SQL:\n" in debug_context
    mapped_lines = _mapped_lines(ex)
    for line in expected_lines:
        assert line in mapped_lines
    for line in unexpected_lines:
        assert line not in mapped_lines


def test_pre_action_owner_carries_session_sql_trace_node(session):
    # The effective trace nodes for a pre-action must include the session.sql() call.
    if not session.sql_simplifier_enabled:
        pytest.skip("SQL simplifier must be enabled for this test")
    from snowflake.snowpark._internal.utils import get_plan_from_pre_query_line_number

    df = session.sql(_create_temp_table_sql(["1 as a"]))
    filtered = df.filter(col("a") > 1)
    result = get_plan_from_pre_query_line_number(
        filtered._plan, filtered._plan.queries[0], 1
    )
    assert result is not None
    _, trace_nodes = result
    assert trace_nodes is not None
    assert any(node is df._trace_node for node in trace_nodes)


def test_empty_lines_in_literals_are_kept(session, multiline):
    """The sql sent with the feature on keeps the empty lines of string literals."""

    def run():
        df = session.sql("select 'a\n\nb' as s").select(
            "s", length(col("s")).alias("n")
        )
        return df.collect(), df.queries["queries"][-1]

    rows_on, sql_on = run()
    context.configure_development_features(enable_trace_sql_errors_to_dataframe=False)
    try:
        rows_off, sql_off = run()
    finally:
        context.configure_development_features(
            enable_trace_sql_errors_to_dataframe=True
        )
    assert rows_on == rows_off == [Row(S="a\n\nb", N=4)]
    if multiline:
        assert sql_on == sql_off
