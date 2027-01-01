#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import inspect
from typing import Union

import pytest

from snowflake.snowpark import Column
from snowflake.snowpark._internal.analyzer.expression import Literal, Star
from snowflake.snowpark._internal.analyzer.table_function import (
    NamedArgumentsTableFunction,
    PosArgumentsTableFunction,
)
from snowflake.snowpark._internal.select_projection_complexity_utils import (
    has_invalid_projection_merge_functions,
)
from snowflake.snowpark.functions import (
    bitmap_absolute_position,
    bitmap_and,
    bitmap_and_agg,
    bitmap_bit_position,
    bitmap_bucket_number,
    bitmap_construct_agg,
    bitmap_count,
    bitmap_or,
    bitmap_or_agg,
    bitmap_to_array,
    approx_percentile,
    approx_percentile_accumulate,
    approx_percentile_combine,
    approx_percentile_estimate,
    col,
    corr,
    covar_pop,
    covar_samp,
    get_ignore_case,
    get_path,
    lit,
    object_keys,
    sha2,
    typeof,
    to_uuid,
    try_to_uuid,
    xmlget,
    vector_avg,
    vector_cosine_similarity,
    vector_l1_distance,
    vector_max,
    vector_min,
    vector_normalize,
    vector_sum,
    vector_truncate,
    approx_top_k,
    approx_top_k_accumulate,
    approx_top_k_combine,
    approx_top_k_estimate,
    approximate_jaccard_index,
    approximate_similarity,
    datasketches_hll,
    datasketches_hll_accumulate,
    datasketches_hll_combine,
    datasketches_hll_estimate,
    hll_accumulate,
    hll_combine,
    hll_estimate,
    hll_export,
    hll_import,
    minhash,
    minhash_combine,
)
from snowflake.snowpark.table_function import _create_table_function_expression
from snowflake.snowpark.functions import (
    _python_obj_to_sql_literal,
    ai_extract,
)
from snowflake.snowpark._internal.analyzer.analyzer_utils import function_expression


@pytest.mark.parametrize(
    "func",
    [
        xmlget,
        typeof,
        get_ignore_case,
        object_keys,
        get_path,
        approx_percentile,
        approx_percentile_accumulate,
        approx_percentile_estimate,
        approx_percentile_combine,
        corr,
        covar_pop,
        covar_samp,
        vector_avg,
        vector_cosine_similarity,
        vector_l1_distance,
        vector_max,
        vector_min,
        vector_normalize,
        vector_sum,
    ],
)
def test_funcs_negative(func):
    signature = inspect.signature(func)
    params = list(signature.parameters.values())
    for i in range(
        len(params)
    ):  # Pass an integer (invalid parameter type) as the i-th parameter for every iteration.
        param_values = [1] * len(params)
        for j in range(len(params)):
            if i != j and params[j].annotation == Union[Column, str]:
                param_values[j] = lit(1)  # pass a value of type Column
        if (
            params[j].annotation == Union[Column, str]
        ):  # it should be Column or str, but given 1
            with pytest.raises(TypeError) as ex_info:
                func(*param_values)
            assert (
                f"'{func.__name__.upper()}' expected Column or str, got: {int}"
                in str(ex_info)
            )


def test_create_table_function_expression_args():
    function_expression = _create_table_function_expression(
        "func_name", lit("v1"), lit("v2")
    )
    assert isinstance(function_expression, PosArgumentsTableFunction)
    assert function_expression.func_name == "func_name"
    assert [arg.value for arg in function_expression.args] == [
        "v1",
        "v2",
    ]  # arg is Literal


def test_create_table_function_expression_named_args():
    function_expression = _create_table_function_expression(
        "func_name", arg_a=lit("v1"), arg_b=lit("v2")
    )
    assert isinstance(function_expression, NamedArgumentsTableFunction)
    assert function_expression.func_name == "func_name"
    assert [(key, arg.value) for key, arg in function_expression.args.items()] == [
        ("arg_a", "v1"),
        ("arg_b", "v2"),
    ]


def test_create_table_function_expression_named_wrong_params():
    with pytest.raises(ValueError) as ve:
        _create_table_function_expression("func_name", lit("v1"), argb=lit("v2"))
    assert (
        "A table function shouldn't have both args and named args." == ve.value.args[0]
    )


def test_create_table_function_expression_named_wrong_table_name():
    with pytest.raises(TypeError) as ve:
        _create_table_function_expression(1)
    assert (
        "'func' should be a function name in str, a list of strs that have all or a part of the fully qualified name, or a TableFunctionCall instance."
        == ve.value.args[0]
    )


def test_sha2_negative():
    num_bits = 2
    with pytest.raises(
        ValueError, match=f"num_bits {num_bits} is not in the permitted values"
    ):
        sha2(col("a"), num_bits)


def test_functions_alias():
    import snowflake.snowpark.functions as functions

    assert functions.substr == functions.substring
    assert functions.count_distinct == functions.countDistinct
    assert functions.collect_set == functions.array_unique_agg
    assert functions.to_char == functions.to_varchar
    assert functions.function == functions.builtin
    assert functions.call_function == functions.call_builtin
    assert functions.expr == functions.sql_expr
    assert functions.monotonically_increasing_id == functions.seq8
    assert functions.from_unixtime == functions.to_timestamp


def test_sql_expr_is_constant():
    from snowflake.snowpark._internal.analyzer.expression import (
        COLUMN_DEPENDENCY_ALL,
        COLUMN_DEPENDENCY_EMPTY,
        UnresolvedAttribute,
    )
    from snowflake.snowpark.functions import sql_expr

    col_expr = sql_expr("a + 1", _emit_ast=False)
    assert isinstance(col_expr._expression, UnresolvedAttribute)
    assert not col_expr._expression.is_constant
    assert col_expr._expression.dependent_column_names() == COLUMN_DEPENDENCY_ALL

    const_expr = sql_expr("{'k': 1}", _emit_ast=False, is_constant=True)
    assert isinstance(const_expr._expression, UnresolvedAttribute)
    assert const_expr._expression.is_constant
    assert const_expr._expression.dependent_column_names() == COLUMN_DEPENDENCY_EMPTY


def _ast_pos_and_named(col):
    """Return (pos_arg_kinds, named_arg_names) from a Column's ApplyExpr AST."""
    assert col._ast is not None, "Expected AST to be emitted; pass _emit_ast=True"
    ae = col._ast.apply_expr
    pos = [a.WhichOneof("variant") for a in ae.pos_args]
    named = [e._1 for e in ae.named_args]
    return pos, named


def _ast_function_name(col):
    """Return the name of the built-in function in a Column's ApplyExpr AST."""
    return col._ast.apply_expr.fn.builtin_fn.name.name.name_flat.name


def test_ai_functions_ast_optional_args_use_named_args():
    """Optional AI args skipped in the middle must be encoded as named_args.

    Encoding them as trailing positionals would bind to the wrong parameter on
    AST replay (e.g. return_error_details landing in file / categories / config).
    """
    from snowflake.snowpark.functions import (
        ai_classify,
        ai_count_tokens,
        ai_extract,
        ai_filter,
        ai_multi_embed,
        ai_parse_document,
        ai_redact,
        ai_sentiment,
        ai_summarize,
        ai_transcribe,
        to_file,
    )

    # CI unit-test runs disable AST globally; force emission for this test.
    emit = True

    pos, named = _ast_pos_and_named(
        ai_filter("is it true?", return_error_details=True, _emit_ast=emit)
    )
    assert pos == ["string_val"]
    assert named == ["return_error_details"]

    pos, named = _ast_pos_and_named(
        ai_classify(
            "x",
            ["a", "b"],
            return_error_details=True,
            task_description="desc",
            _emit_ast=emit,
        )
    )
    assert pos == ["string_val", "list_val"]
    assert named == ["return_error_details", "task_description"]

    f = to_file("@s/f.pdf", _emit_ast=emit)
    pos, named = _ast_pos_and_named(
        ai_parse_document(f, return_error_details=True, mode="LAYOUT", _emit_ast=emit)
    )
    assert len(pos) == 1
    assert named == ["mode", "return_error_details"]

    pos, named = _ast_pos_and_named(
        ai_transcribe(
            f,
            return_error_details=True,
            timestamp_granularity="word",
            _emit_ast=emit,
        )
    )
    assert len(pos) == 1
    assert named == ["return_error_details", "timestamp_granularity"]

    pos, named = _ast_pos_and_named(
        ai_count_tokens("ai_complete", "hello", model="llama3.1-70b", _emit_ast=emit)
    )
    assert pos == ["string_val", "string_val"]
    assert named == ["model"]

    # Cover options + return_error_details AST/SQL branches for ai_count_tokens
    pos, named = _ast_pos_and_named(
        ai_count_tokens(
            "ai_complete",
            "hello",
            model="llama3.1-70b",
            options={"temperature": 0.0},
            return_error_details=True,
            _emit_ast=emit,
        )
    )
    assert pos == ["string_val", "string_val"]
    assert named == ["model", "options", "return_error_details"]

    pos, named = _ast_pos_and_named(
        ai_extract("text", {"a": "q"}, config={"scale_factor": 2.0}, _emit_ast=emit)
    )
    assert pos == ["string_val", "seq_map_val"]
    assert named == ["config"]

    # Cover scores AST branch (positional after response_format)
    pos, named = _ast_pos_and_named(
        ai_extract("text", {"a": "q"}, scores=True, _emit_ast=emit)
    )
    assert pos == ["string_val", "seq_map_val", "bool_val"]
    assert named == []

    pos, named = _ast_pos_and_named(
        ai_summarize("text", return_error_details=True, _emit_ast=emit)
    )
    assert pos == ["string_val"]
    assert named == ["return_error_details"]

    pos, named = _ast_pos_and_named(
        ai_sentiment("text", return_error_details=True, _emit_ast=emit)
    )
    assert pos == ["string_val"]
    assert named == ["return_error_details"]

    # Cover categories AST branch for ai_sentiment
    pos, named = _ast_pos_and_named(
        ai_sentiment(
            "text",
            categories=["quality", "price"],
            return_error_details=True,
            _emit_ast=emit,
        )
    )
    assert pos == ["string_val", "list_val"]
    assert named == ["return_error_details"]

    pos, named = _ast_pos_and_named(ai_redact("text", mode="detect", _emit_ast=emit))
    assert pos == ["string_val"]
    assert named == ["mode"]

    # Cover categories + return_error_details AST branches for ai_redact
    pos, named = _ast_pos_and_named(
        ai_redact(
            "text",
            categories=["NAME", "EMAIL"],
            return_error_details=True,
            mode="detect",
            _emit_ast=emit,
        )
    )
    assert pos == ["string_val", "list_val"]
    assert named == ["mode", "return_error_details"]

    pos, named = _ast_pos_and_named(
        ai_multi_embed(
            "twelvelabs-marengo-embed-3-0",
            "hello",
            start_sec=1.0,
            _emit_ast=emit,
        )
    )
    assert pos == ["string_val", "string_val"]
    assert named == ["start_sec"]


def _render_ai_extract_sql(response_format):
    """Render the full generated SQL fragment for an ``ai_extract`` call.

    Reproduces what ``Analyzer`` emits into the SELECT projection: each child
    expression's raw SQL is concatenated by ``function_expression``. This lets
    us assert at the unit level that ``response_format`` string content is
    escaped and kept inside the SQL string literal so the generated SQL is valid.
    """
    column = ai_extract("INPUT_TEXT", response_format, _emit_ast=False)
    expr = column._expression
    children = [
        child.name if hasattr(child, "name") else "<input>" for child in expr.children
    ]
    return function_expression(expr.name, children, False)


# ---------------------------------------------------------------------------
# Special-character escaping tests for the AI function object/array literals.
# ---------------------------------------------------------------------------


def test_python_obj_to_sql_literal_escapes_single_quotes():
    # An apostrophe in a question must be doubled so it stays inside the literal.
    out = _python_obj_to_sql_literal({"name": "What is the employee's last name?"})
    assert out == "{'name': 'What is the employee''s last name?'}"
    # Every single quote is paired: the literal stays balanced.
    assert out.count("'") % 2 == 0


def test_python_obj_to_sql_literal_escapes_backslash():
    # Snowflake treats backslash as an escape char inside string literals, so it
    # must be doubled to stay inside the literal.
    out = _python_obj_to_sql_literal({"a": "b\\c"})
    assert out == "{'a': 'b\\\\c'}"
    # A trailing backslash must not escape the closing quote.
    out2 = _python_obj_to_sql_literal(["ends_with_backslash\\"])
    assert out2 == "['ends_with_backslash\\\\']"


def test_python_obj_to_sql_literal_scalar_types():
    assert _python_obj_to_sql_literal(None) == "null"
    assert _python_obj_to_sql_literal(True) == "true"
    assert _python_obj_to_sql_literal(False) == "false"
    assert _python_obj_to_sql_literal(100) == "100"
    assert _python_obj_to_sql_literal(0.7) == "0.7"
    # bool must not be serialized as an int
    assert _python_obj_to_sql_literal({"flag": True}) == "{'flag': true}"


def test_python_obj_to_sql_literal_nested_structures():
    assert (
        _python_obj_to_sql_literal([["name", "q1"], ["addr", "q2"]])
        == "[['name', 'q1'], ['addr', 'q2']]"
    )
    assert (
        _python_obj_to_sql_literal({"temperature": 0.7, "max_tokens": 100})
        == "{'temperature': 0.7, 'max_tokens': 100}"
    )


def test_python_obj_to_sql_literal_rejects_unsupported_type():
    with pytest.raises(TypeError):
        _python_obj_to_sql_literal({"k": object()})


def test_python_obj_to_sql_literal_non_finite_floats_match_json():
    # Non-finite floats are serialized the same way json.dumps does -- NaN /
    # Infinity / -Infinity -- and left for Snowflake to reject server-side,
    # rather than raising client-side. NaN hits the `value != value` clause;
    # the infinities hit the two others.
    assert _python_obj_to_sql_literal(float("nan")) == "NaN"
    assert _python_obj_to_sql_literal(float("inf")) == "Infinity"
    assert _python_obj_to_sql_literal(float("-inf")) == "-Infinity"
    # ...including when nested in a dict/list.
    assert (
        _python_obj_to_sql_literal({"temperature": float("inf")})
        == "{'temperature': Infinity}"
    )
    assert _python_obj_to_sql_literal([1.0, float("nan")]) == "[1.0, NaN]"


def test_ai_extract_apostrophe_question_valid_sql():
    sql = _render_ai_extract_sql({"name": "What is the employee's last name?"})
    # The whole call is a single ai_extract(...) with exactly one closing paren.
    assert sql.startswith("ai_extract(")
    assert sql.endswith(")")
    assert sql == (
        "ai_extract(<input>, {'name': 'What is the employee''s last name?'})"
    )
    # The literal portion is balanced: every single quote is paired.
    assert sql.count("'") % 2 == 0


def test_ai_extract_dict_value_special_characters_escaped():
    # A question value with apostrophes, parentheses, commas, a trailing "--"
    # and a double quote -- all must be escaped and kept inside one literal.
    response_format = {"q": "what's the user's name? (v2) -- note \"x\""}
    sql = _render_ai_extract_sql(response_format)
    assert sql == (
        "ai_extract(<input>, {'q': 'what''s the user''s name? (v2) -- note \"x\"'})"
    )
    # Each apostrophe in the value is doubled inside the literal.
    assert "what''s the user''s name?" in sql
    # Exactly one ai_extract(...) call, balanced single quotes, one output value.
    assert sql.startswith("ai_extract(")
    assert sql.endswith(")")
    assert sql.count("'") % 2 == 0


def test_ai_extract_list_value_special_characters_escaped():
    # A list value containing single quotes, a backslash, parentheses, a comma
    # and a trailing "--" -- all escaped and kept inside one string literal.
    response_format = ["a'b\\c) , (d --"]
    sql = _render_ai_extract_sql(response_format)
    assert sql == "ai_extract(<input>, ['a''b\\\\c) , (d --'])"
    # The call begins with exactly one ai_extract( and ends with one paren.
    assert sql.startswith("ai_extract(")
    assert sql.endswith(")")
    # Single quotes are doubled and the backslash is doubled inside the literal.
    assert "a''b\\\\c" in sql
    assert sql.count("'") % 2 == 0


def _render_ai_extract_sql_with_opts(response_format, scores=None, config=None):
    """Like _render_ai_extract_sql but also accepts scores/config."""
    column = ai_extract(
        "INPUT_TEXT", response_format, scores=scores, config=config, _emit_ast=False
    )
    expr = column._expression
    children = [
        child.name if hasattr(child, "name") else "<input>" for child in expr.children
    ]
    return function_expression(expr.name, children, False)


def test_ai_extract_scores_named_arg_sql():
    # scores=True must appear as a trailing named arg; input and response_format
    # stay positional so server-side FILE vs. TEXT overload resolution works.
    sql = _render_ai_extract_sql_with_opts({"city": "What city?"}, scores=True)
    assert sql.startswith("ai_extract(<input>, ")
    assert "scores => true" in sql
    # input (positional) comes before scores (named)
    assert sql.index("<input>") < sql.index("scores =>")


def test_ai_extract_config_named_arg_sql():
    # config must appear as a trailing named arg; input and response_format
    # stay positional so server-side FILE vs. TEXT overload resolution works.
    sql = _render_ai_extract_sql_with_opts(
        {"city": "What city?"}, config={"scale_factor": 2.0}
    )
    assert sql.startswith("ai_extract(<input>, ")
    assert "config => " in sql
    assert "scale_factor" in sql
    # input (positional) comes before config (named)
    assert sql.index("<input>") < sql.index("config =>")


def test_ai_extract_scores_and_config_named_arg_sql():
    # When both scores and config are provided, both appear as trailing named args.
    sql = _render_ai_extract_sql_with_opts(
        {"city": "What city?"}, scores=True, config={"scale_factor": 1.5}
    )
    assert sql.startswith("ai_extract(<input>, ")
    assert "scores => true" in sql
    assert "config => " in sql
    assert "scale_factor" in sql
    assert sql.index("<input>") < sql.index("scores =>")
    assert sql.index("<input>") < sql.index("config =>")


@pytest.mark.parametrize(
    "func, args, expected_name",
    [
        (vector_cosine_similarity, ("a", "b"), "vector_cosine_similarity"),
        (vector_l1_distance, ("a", "b"), "vector_l1_distance"),
        (vector_normalize, ("a",), "vector_normalize"),
        (vector_truncate, ("a", 2), "vector_truncate"),
        (vector_truncate, ("a", "d"), "vector_truncate"),
        (vector_avg, ("a",), "vector_avg"),
        (vector_sum, ("a",), "vector_sum"),
        (vector_min, ("a",), "vector_min"),
        (vector_max, ("a",), "vector_max"),
    ],
)
def test_vector_functions_expression(func, args, expected_name):
    expr = func(*args)._expression
    assert expr.name == expected_name
    assert len(expr.children) == len(args)


def test_ipaddress_functions_sql_generation():
    from snowflake.snowpark.functions import (
        ipaddress_trunc,
        parse_ip,
        search_ip,
        to_ipaddress,
        try_to_ipaddress,
    )

    for fn, name in (
        (to_ipaddress, "to_ipaddress"),
        (try_to_ipaddress, "try_to_ipaddress"),
    ):
        e = fn("a")._expression
        assert e.name == name and len(e.children) == 1
    assert len(ipaddress_trunc("a", 24)._expression.children) == 2
    assert len(parse_ip("a", "inet")._expression.children) == 2
    assert len(parse_ip("a", "inet", True)._expression.children) == 3
    assert len(search_ip("a", "1.2.3.4")._expression.children) == 2
    assert len(search_ip(["a", "b"], "1.2.3.4")._expression.children) == 2


def test_search_ip_wildcard_and_empty_sql():
    from snowflake.snowpark.functions import search_ip

    for star in ("*", col("*"), ["*"], (col("*"),)):
        assert (
            _analyze_sql(search_ip(star, "1.2.3.4")) == """search_ip((*), '1.2.3.4')"""
        )
    df_star = Column(Star([col("a")._expression, col("b")._expression]))
    assert (
        _analyze_sql(search_ip(df_star, "1.2.3.4"))
        == """search_ip(("A","B"), '1.2.3.4')"""
    )
    for empty in ([], ()):
        with pytest.raises(ValueError, match="at least one column"):
            search_ip(empty, "1.2.3.4")


def test_ipaddress_functions_ast_records_arguments_as_passed():
    from snowflake.snowpark.functions import parse_ip, search_ip

    # Other unit tests disable AST globally; force emission for this test.
    column = parse_ip("a", "inet", True, _emit_ast=True)
    assert _ast_pos_and_named(column) == (["string_val", "string_val", "bool_val"], [])
    assert column._ast.apply_expr.pos_args[2].bool_val.v is True

    column = search_ip(["a", "b"], "1.2.3.4", _emit_ast=True)
    assert _ast_pos_and_named(column) == (["list_val", "string_val"], [])
    searched = column._ast.apply_expr.pos_args[0].list_val.vs
    assert [v.string_val.v for v in searched] == ["a", "b"]


def test_ipaddress_functions_do_not_block_projection_merge():
    from snowflake.snowpark._internal.select_projection_complexity_utils import (
        has_invalid_projection_merge_functions,
    )
    from snowflake.snowpark.functions import (
        ipaddress_trunc,
        parse_ip,
        search_ip,
        to_ipaddress,
    )

    for c in (
        to_ipaddress("a"),
        ipaddress_trunc(to_ipaddress("a"), 24),
        parse_ip("a", "inet", True),
        search_ip("a", "1.2.3.4"),
        search_ip(["a", "b"], "1.2.3.4"),
    ):
        assert not has_invalid_projection_merge_functions([c._expression])


def test_vector_truncate_negative():
    with pytest.raises(TypeError, match="'VECTOR_TRUNCATE' expected Column or str"):
        vector_truncate(1, 2)


def test_to_file_try_to_file_fl_filter_pages_sql_generation():
    from snowflake.snowpark.functions import fl_filter_pages, to_file, try_to_file

    for fn, name in ((to_file, "to_file"), (try_to_file, "try_to_file")):
        e = fn("@s/f.pdf")._expression
        assert e.name == name and len(e.children) == 1
        e = fn("@s", "f.pdf")._expression
        assert e.name == name and len(e.children) == 2
        e = fn({"STAGE": "s"})._expression
        assert e.name == name and len(e.children) == 1

    e = fl_filter_pages("f", "p")._expression
    assert e.name == "fl_filter_pages" and len(e.children) == 2
    e = fl_filter_pages("f", [{"start": 0, "end": 3}])._expression
    assert e.name == "fl_filter_pages" and len(e.children) == 2
    with pytest.raises(TypeError):
        fl_filter_pages(1, "p")
    with pytest.raises(TypeError):
        fl_filter_pages("f", 1)


@pytest.mark.parametrize(
    "func, args, expected_name, expected_children",
    [
        (approx_top_k, ("a",), "approx_top_k", ['"A"']),
        (approx_top_k, ("a", 3), "approx_top_k", ['"A"', 3]),
        (approx_top_k, ("a", 3, 100), "approx_top_k", ['"A"', 3, 100]),
        # 0 is passed on for the server to reject, not treated as omitted
        (approx_top_k, ("a", 0), "approx_top_k", ['"A"', 0]),
        (approx_top_k, ("a", 0, 0), "approx_top_k", ['"A"', 0, 0]),
        (approx_top_k_accumulate, ("a", 100), "approx_top_k_accumulate", ['"A"', 100]),
        (approx_top_k_combine, ("a",), "approx_top_k_combine", ['"A"']),
        (approx_top_k_combine, ("a", 50), "approx_top_k_combine", ['"A"', 50]),
        (approx_top_k_combine, ("a", 0), "approx_top_k_combine", ['"A"', 0]),
        (approx_top_k_estimate, ("a",), "approx_top_k_estimate", ['"A"']),
        (approx_top_k_estimate, ("a", 3), "approx_top_k_estimate", ['"A"', 3]),
        (approx_top_k_estimate, ("a", 0), "approx_top_k_estimate", ['"A"', 0]),
        (hll_accumulate, ("a",), "hll_accumulate", ['"A"']),
        (hll_accumulate, ("a", "b"), "hll_accumulate", ['"A"', '"B"']),
        (hll_combine, ("a",), "hll_combine", ['"A"']),
        (hll_estimate, ("a",), "hll_estimate", ['"A"']),
        (hll_export, ("a",), "hll_export", ['"A"']),
        (hll_import, ("a",), "hll_import", ['"A"']),
        (datasketches_hll, ("a",), "datasketches_hll", ['"A"']),
        (datasketches_hll, ("a", 10), "datasketches_hll", ['"A"', 10]),
        (datasketches_hll, ("a", 0), "datasketches_hll", ['"A"', 0]),
        (
            datasketches_hll_accumulate,
            ("a", 10),
            "datasketches_hll_accumulate",
            ['"A"', 10],
        ),
        (datasketches_hll_combine, ("a",), "datasketches_hll_combine", ['"A"']),
        (datasketches_hll_combine, ("a", 10), "datasketches_hll_combine", ['"A"', 10]),
        (datasketches_hll_estimate, ("a",), "datasketches_hll_estimate", ['"A"']),
        (minhash, (5, "a", "b"), "minhash", [5, '"A"', '"B"']),
        (minhash_combine, ("a",), "minhash_combine", ['"A"']),
        (approximate_similarity, ("a",), "approximate_similarity", ['"A"']),
        (approximate_jaccard_index, ("a",), "approximate_similarity", ['"A"']),
    ],
)
def test_sketch_functions_expression(func, args, expected_name, expected_children):
    expr = func(*args)._expression
    assert expr.name == expected_name
    children = [c.value if isinstance(c, Literal) else c.name for c in expr.children]
    assert children == expected_children


@pytest.mark.parametrize(
    "func, args, expected_ints",
    [
        (approx_top_k, {}, []),
        (approx_top_k, {"counters": 100, "k": 3}, [3, 100]),
        (approx_top_k_accumulate, {"counters": 100}, [100]),
        (approx_top_k_combine, {"counters": 50}, [50]),
        (approx_top_k_estimate, {"k": 3}, [3]),
        (datasketches_hll, {}, []),
        (datasketches_hll, {"max_log_k": 10}, [10]),
        (datasketches_hll_accumulate, {"max_log_k": 10}, [10]),
        (datasketches_hll_combine, {"max_log_k": 10}, [10]),
    ],
)
def test_sketch_functions_ast(func, args, expected_ints):
    """The function name is recorded, and the integer arguments are recorded as passed,
    not as literal columns."""
    # Other tests disable AST globally; force emission, also for the column argument.
    column = func(col("a", _emit_ast=True), **args, _emit_ast=True)
    pos, named = _ast_pos_and_named(column)
    assert _ast_function_name(column) == func.__name__
    assert pos == ["apply_expr"] + ["int64_val"] * len(expected_ints)
    assert named == []
    int_args = column._ast.apply_expr.pos_args[1:]
    assert [a.int64_val.v for a in int_args] == expected_ints


def test_minhash_ast():
    # Other tests disable AST globally; force emission, also for the column arguments.
    column = minhash(
        5, col("a", _emit_ast=True), col("b", _emit_ast=True), _emit_ast=True
    )
    pos, named = _ast_pos_and_named(column)
    assert _ast_function_name(column) == "minhash"
    assert pos == ["int64_val", "apply_expr", "apply_expr"]
    assert named == []
    assert column._ast.apply_expr.pos_args[0].int64_val.v == 5


def test_sketch_functions_projection_merge():
    # The scalar functions don't block merging nested projections; the aggregates do.
    for column in (
        approx_top_k_estimate("a", 3),
        datasketches_hll_estimate("a"),
        hll_estimate("a"),
        hll_export("a"),
        hll_import("a"),
    ):
        assert not has_invalid_projection_merge_functions([column._expression])
    for column in (
        approx_top_k("a"),
        approx_top_k_accumulate("a", 10),
        approx_top_k_combine("a"),
        approximate_similarity("a"),
        datasketches_hll("a"),
        datasketches_hll_accumulate("a"),
        datasketches_hll_combine("a"),
        hll_accumulate("a"),
        hll_combine("a"),
        minhash(5, "a"),
        minhash_combine("a"),
    ):
        assert has_invalid_projection_merge_functions([column._expression])


def test_sketch_functions_negative():
    with pytest.raises(ValueError, match="`k` must be specified"):
        approx_top_k("a", counters=10)
    with pytest.raises(TypeError, match="'HLL_ESTIMATE' expected Column or str"):
        hll_estimate(1)
    with pytest.raises(TypeError, match="'MINHASH' expected Column or str"):
        minhash(5, 1)


@pytest.mark.parametrize("func", [to_uuid, try_to_uuid])
def test_uuid_functions_expression(func):
    expr = func("a")._expression
    assert expr.name == func.__name__
    assert len(expr.children) == 1
    with pytest.raises(TypeError, match="expected Column or str"):
        func(1)


def _analyze_sql(column: Column) -> str:
    from unittest import mock

    from snowflake.snowpark import Session
    from snowflake.snowpark._internal.analyzer.analyzer import Analyzer

    fake_session = mock.create_autospec(Session)
    fake_session.sql_simplifier_enabled = True
    fake_session._join_alias_fix = False
    fake_session._cte_optimization_enabled = False
    fake_session._query_compilation_stage_enabled = False
    fake_session._conn = mock.MagicMock()
    fake_session._analyzer = Analyzer(fake_session)
    return fake_session._analyzer.analyze(column._expression, {})


def test_ilike_sql():
    assert _analyze_sql(col("a").ilike("x%")) == """ilike("A", 'x%')"""
    assert _analyze_sql(col("a").ilike(col("b"), escape="!")) == (
        """ilike("A", "B", '!')"""
    )
    assert _analyze_sql(~col("a").ilike("x%")).replace(" ", "") == (
        """NOTilike("A",'x%')"""
    )


@pytest.mark.parametrize(
    "func, args",
    [
        (bitmap_count, ("a",)),
        (bitmap_and, ("a", "b")),
        (bitmap_or, ("a", "b")),
        (bitmap_and_agg, ("a",)),
        (bitmap_or_agg, ("a",)),
        (bitmap_to_array, ("a",)),
    ],
)
def test_bitmap_functions_expression(func, args):
    expr = func(*args)._expression
    assert expr.name == func.__name__
    assert len(expr.children) == len(args)


def test_bitmap_to_array_bucket_number_sql():
    assert _analyze_sql(bitmap_to_array("a")) == """bitmap_to_array("A")"""
    assert _analyze_sql(bitmap_to_array("a", 2)) == """bitmap_to_array("A", 2)"""
    # 0 is a valid bucket, not a missing argument
    assert _analyze_sql(bitmap_to_array("a", 0)) == """bitmap_to_array("A", 0)"""
    assert _analyze_sql(bitmap_to_array("a", "b")) == """bitmap_to_array("A", "B")"""
    assert (
        _analyze_sql(bitmap_to_array("a", col("b"))) == """bitmap_to_array("A", "B")"""
    )
    with pytest.raises(TypeError, match="expected Column, int or str"):
        bitmap_to_array("a", 1.5)


def test_bitmap_absolute_position_sql():
    assert (
        _analyze_sql(bitmap_absolute_position("a", "b"))
        == """bitmap_absolute_position("A", "B")"""
    )
    assert (
        _analyze_sql(bitmap_absolute_position(col("a"), col("b")))
        == """bitmap_absolute_position("A", "B")"""
    )
    assert (
        _analyze_sql(bitmap_absolute_position(2, 0))
        == """bitmap_absolute_position(2, 0)"""
    )
    for args in [(1.5, "b"), ("a", 1.5), (None, "b"), ("a", None)]:
        with pytest.raises(TypeError, match="expected Column, int or str"):
            bitmap_absolute_position(*args)


def test_bitmap_functions_projection_merge():
    # Scalar bitmap functions don't block merging nested projections; aggregates do
    for column in [
        bitmap_absolute_position("a", "b"),
        bitmap_and("a", "b"),
        bitmap_bit_position("a"),
        bitmap_bucket_number("a"),
        bitmap_count("a"),
        bitmap_or("a", "b"),
        bitmap_to_array("a", 2),
    ]:
        assert not has_invalid_projection_merge_functions([column._expression])
    for func in (bitmap_construct_agg, bitmap_and_agg, bitmap_or_agg):
        assert has_invalid_projection_merge_functions([func("a")._expression])


def test_bitmap_functions_ast_records_arguments_as_passed():
    def pos_args(column):
        kinds, named = _ast_pos_and_named(column)
        assert named == []
        # string_val and int64_val hold the value in `v`; a Column is an apply_expr
        return [
            (kind, getattr(getattr(arg, kind), "v", None))
            for kind, arg in zip(kinds, column._ast.apply_expr.pos_args)
        ]

    # Other unit tests disable AST globally, so force it here, including for col()
    a_str = ("string_val", "a")
    # (argument as passed, how it's recorded)
    cases = [
        (2, ("int64_val", 2)),
        (0, ("int64_val", 0)),
        ("b", ("string_val", "b")),
        (col("b", _emit_ast=True), ("apply_expr", None)),
    ]

    assert pos_args(bitmap_to_array("a", _emit_ast=True)) == [a_str]
    for arg, recorded in cases:
        assert pos_args(bitmap_to_array("a", arg, _emit_ast=True)) == [a_str, recorded]
        assert pos_args(bitmap_absolute_position("a", arg, _emit_ast=True)) == [
            a_str,
            recorded,
        ]
        assert pos_args(bitmap_absolute_position(arg, "a", _emit_ast=True)) == [
            recorded,
            a_str,
        ]


def test_like_any_all_sql():
    assert (
        _analyze_sql(col("a").like_any("x%", "%y")) == """"A" LIKE ANY ('x%', '%y')"""
    )
    assert _analyze_sql(col("a").like_all("x%", col("b"))) == (
        """"A" LIKE ALL ('x%', "B")"""
    )
    assert _analyze_sql(col("a").ilike_any(["x%"], escape="!")) == (
        """"A" ILIKE ANY ('x%') ESCAPE '!'"""
    )
    with pytest.raises(ValueError, match="requires at least one pattern"):
        col("a").like_any()
    with pytest.raises(TypeError, match="expected str for escape"):
        col("a").like_any("x%", escape=col("e"))
    with pytest.raises(TypeError, match="expected str for escape"):
        col("a").ilike("x%", escape=col("e"))


def test_search_sql():
    from snowflake.snowpark.functions import search

    assert _analyze_sql(search("a", "x y")) == """search("A", 'x y')"""
    assert _analyze_sql(search(["a", "b"], "x", "NO_OP_ANALYZER", "AND")) == (
        """search(("A", "B"), 'x', ANALYZER => 'NO_OP_ANALYZER', SEARCH_MODE => 'AND')"""
    )
    assert _analyze_sql(search("*", "x", search_mode="PHRASE")) == (
        """search((*), 'x', SEARCH_MODE => 'PHRASE')"""
    )
    star = Column(Star([col("a")._expression, col("b")._expression]))
    assert _analyze_sql(search(star, "x")) == """search(("A","B"), 'x')"""
    with pytest.raises(ValueError, match="at least one column"):
        search([], "x")


def test_format_string_template_sql():
    from snowflake.snowpark.functions import format_string_template

    assert _analyze_sql(format_string_template("{} is {:.2f}", col("a"), 3.14)) == (
        """format_string_template('{} is {:.2f}', "A", 3.14)"""
    )


def test_strtok_split_to_table_call():
    from snowflake.snowpark.functions import strtok_split_to_table

    tf = strtok_split_to_table("a", lit(","))
    assert tf.name == "strtok_split_to_table"
    assert len(tf.arguments) == 2
    assert len(strtok_split_to_table("a").arguments) == 1


def test_stage_path_and_url_functions_sql_generation():
    from snowflake.snowpark.functions import (
        build_scoped_file_url,
        build_stage_file_url,
        get_absolute_path,
        get_presigned_url,
        get_relative_path,
        get_stage_location,
    )

    for fn, name in (
        (build_stage_file_url, "build_stage_file_url"),
        (build_scoped_file_url, "build_scoped_file_url"),
        (get_presigned_url, "get_presigned_url"),
        (get_relative_path, "get_relative_path"),
        (get_absolute_path, "get_absolute_path"),
    ):
        e = fn("@s", "f")._expression
        assert e.name == name and len(e.children) == 2
        e = fn("@s", col("p"))._expression
        assert e.name == name and len(e.children) == 2

    assert len(build_scoped_file_url("@s", "f", True)._expression.children) == 3
    assert len(build_scoped_file_url("@s", "f", False)._expression.children) == 3
    assert len(get_presigned_url("@s", "f", 60)._expression.children) == 3
    e = get_stage_location("@s")._expression
    assert e.name == "get_stage_location" and len(e.children) == 1
