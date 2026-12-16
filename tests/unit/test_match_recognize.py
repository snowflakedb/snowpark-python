#!/usr/bin/env python3
#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import re

import pytest

import snowflake.snowpark.functions as F
from snowflake.snowpark import Session
from snowflake.snowpark._internal.match_recognize_utils import parse_pattern
from snowflake.snowpark._internal.utils import AstFlagSource, set_ast_state
from snowflake.snowpark.functions import (
    classifier,
    col,
    first,
    lag,
    last,
    match_number,
    match_sequence_number,
    prev,
    symbol,
)

DEFINE = {"UP": col("price") > lag("price")}


@pytest.fixture
def df(mock_server_connection):
    session = Session(mock_server_connection)
    return session.create_dataframe([[1, 10]], schema=["day", "price"])


def mr_sql(df, **kwargs):
    kwargs.setdefault("pattern", "UP+")
    kwargs.setdefault("define", DEFINE)
    kwargs.setdefault("measures", {"m": match_number()})
    result = df.match_recognize(**kwargs)
    # The clauses after MATCH_RECOGNIZE are one per line.
    sql = result._select_statement.sql_query
    return re.sub(r"\s+", " ", sql[sql.index("MATCH_RECOGNIZE") :]).strip()


@pytest.mark.parametrize(
    "pattern",
    [
        "A",
        "A B+ C+",
        "A+ B* C? D{2} E{2,} F{,3} G{1,3}",
        "A+? B*? C?? D{2,3}?",
        "^ A $",
        "(A | B)+ C",
        "A (B C)* D",
        "{- A -} B",
        "PERMUTE(A, B, C) D",
        "permute ( A , B )",
        "  A   B  ",
        "A{ 2 , 3 }",
    ],
)
def test_pattern_accepted(pattern):
    sql, symbols, _ = parse_pattern(pattern)
    assert sql == pattern.strip()
    assert symbols


@pytest.mark.parametrize(
    "pattern",
    [
        "",
        "   ",
        "A) DEFINE A AS 1=1 --",
        "A) DEFINE A AS 1=1) UNION SELECT 1 --",
        "A; DROP TABLE t",
        "A -- comment",
        "A /* c */",
        "'A'",
        '"A"',
        "A.B",
        "A + +",
        "A++",
        "+A",
        "A | | B",
        "| A",
        "A |",
        "(A",
        "A)",
        "()",
        "(A |)",
        "A,B",
        "PERMUTE(A B)",
        "PERMUTE(A,)",
        "{- A",
        "A -}",
        "{- A )",
        "A{}",
        "A{,}",
        "A{a}",
        "A{1,2,3}",
        "A{-1}",
        "1A",
        "Aé",
        None,
        5,
    ],
)
def test_pattern_rejected(pattern):
    with pytest.raises(ValueError, match="pattern"):
        parse_pattern(pattern)


def test_pattern_symbols_and_exclusion():
    _, symbols, has_exclusion = parse_pattern("a {- b -} PERMUTE(c, d)")
    assert symbols == {"A", "B", "C", "D"}
    assert has_exclusion


def test_generated_sql_full(df):
    sql = mr_sql(
        df,
        pattern="A B+ C+",
        define={"B": col("price") < lag("price"), "c": col("price") > lag("price")},
        partition_by=["ticker"],
        order_by=[col("day").desc(), "price"],
        measures={
            "start": first(symbol("a")["price"]),
            "Low": last(symbol("B")["price"]),
            "m": match_number(),
            "s": match_sequence_number(),
            "cls": classifier(),
            "pv": prev("price", 2),
            "nx": F.next("price"),
            "fin": last("price").final(),
            "run": last("price").running(),
        },
        rows_per_match="all",
        after_match_skip=("to_last", "b"),
    )
    assert sql == (
        'MATCH_RECOGNIZE( PARTITION BY "TICKER" ORDER BY "DAY" DESC NULLS LAST, "PRICE" ASC NULLS FIRST '
        'MEASURES FIRST(A."PRICE") AS "START", LAST(B."PRICE") AS "LOW", MATCH_NUMBER() AS "M", '
        'MATCH_SEQUENCE_NUMBER() AS "S", CLASSIFIER() AS "CLS", PREV("PRICE", 2) AS "PV", '
        'NEXT("PRICE", 1) AS "NX", FINAL LAST("PRICE") AS "FIN", RUNNING LAST("PRICE") AS "RUN" '
        "ALL ROWS PER MATCH AFTER MATCH SKIP TO LAST B PATTERN (A B+ C+) "
        'DEFINE B AS ("PRICE" < LAG("PRICE", 1, NULL)), C AS ("PRICE" > LAG("PRICE", 1, NULL)) )'
    )


def test_generated_sql_minimal(df):
    sql = mr_sql(df, measures=None, partition_by="p")
    assert sql == (
        'MATCH_RECOGNIZE( PARTITION BY "P" ONE ROW PER MATCH AFTER MATCH SKIP PAST LAST ROW '
        'PATTERN (UP+) DEFINE UP AS ("PRICE" > LAG("PRICE", 1, NULL)) )'
    )


@pytest.mark.parametrize(
    "mode, expected",
    [
        ("one", "ONE ROW PER MATCH"),
        ("ONE", "ONE ROW PER MATCH"),
        ("all", "ALL ROWS PER MATCH"),
        ("all_omit_empty", "ALL ROWS PER MATCH OMIT EMPTY MATCHES"),
        ("all_with_unmatched", "ALL ROWS PER MATCH WITH UNMATCHED ROWS"),
    ],
)
def test_rows_per_match(df, mode, expected):
    assert f'MEASURES MATCH_NUMBER() AS "M" {expected} AFTER' in mr_sql(
        df, rows_per_match=mode
    )


@pytest.mark.parametrize(
    "skip, expected",
    [
        ("past_last_row", "PAST LAST ROW"),
        ("TO_NEXT_ROW", "TO NEXT ROW"),
        (("to_first", "up"), "TO FIRST UP"),
        (("TO_LAST", "UP"), "TO LAST UP"),
        (["to_first", "Up"], "TO FIRST UP"),
    ],
)
def test_after_match_skip(df, skip, expected):
    assert f"AFTER MATCH SKIP {expected} PATTERN" in mr_sql(df, after_match_skip=skip)


def test_measure_alias_quoting(df):
    assert 'AS "MIXEDCASE"' in mr_sql(df, measures={"MixedCase": match_number()})
    assert 'AS "MixedCase"' in mr_sql(df, measures={'"MixedCase"': match_number()})


def test_simplifier_off(mock_server_connection):
    session = Session(mock_server_connection)
    session._sql_simplifier_enabled = False
    df = session.create_dataframe([[1, 10]], schema=["day", "price"])
    result = df.match_recognize(
        pattern="UP+", define=DEFINE, measures={"m": match_number()}
    )
    sql = result._plan.queries[-1].sql
    assert "MATCH_RECOGNIZE" in sql
    assert "PATTERN (UP+)" in sql


@pytest.mark.parametrize(
    "kwargs, match",
    [
        ({"pattern": ""}, "non-empty"),
        ({"pattern": "UP) DEFINE UP AS 1=1 --"}, "Invalid match_recognize pattern"),
        ({"define": {}}, "non-empty dict"),
        ({"define": None}, "non-empty dict"),
        ({"define": {"UP": "price > 1"}}, "must be a Column"),
        ({"define": {"DOWN": col("price") > 1}}, "does not appear in the pattern"),
        ({"define": {"U P": col("price") > 1}}, "not a valid identifier"),
        ({"define": {"UP": col("a") > 1, "up": col("b") > 1}}, "differ only by case"),
        ({"measures": {"": match_number()}}, "non-empty str"),
        ({"measures": {"m": "x"}}, "must be a Column"),
        ({"measures": ["m"]}, "dict"),
        ({"rows_per_match": "some"}, "rows_per_match must be one of"),
        ({"rows_per_match": 1}, "rows_per_match must be one of"),
        ({"measures": None}, "requires partition_by or measures"),
        (
            {"pattern": "{- UP -} UP", "rows_per_match": "all_with_unmatched"},
            "cannot be used with",
        ),
        ({"after_match_skip": "next"}, "after_match_skip must be one of"),
        ({"after_match_skip": ("to_first",)}, "after_match_skip must be one of"),
        ({"after_match_skip": ("to_middle", "UP")}, "after_match_skip must be one of"),
        ({"after_match_skip": ("to_first", "DOWN")}, "does not appear in the pattern"),
        ({"after_match_skip": ("to_first", "U P")}, "not a valid identifier"),
    ],
)
def test_validation_errors(df, kwargs, match):
    with pytest.raises(ValueError, match=match):
        mr_sql(df, **kwargs)


def test_pattern_type_error(df):
    with pytest.raises(TypeError, match="pattern must be a str"):
        mr_sql(df, pattern=1)


def test_partition_by_type_error(df):
    with pytest.raises(TypeError):
        mr_sql(df, partition_by=1)


def test_keyword_only(df):
    with pytest.raises(TypeError):
        df.match_recognize("UP+", DEFINE)


def test_symbol_and_helper_validation():
    with pytest.raises(ValueError, match="not a valid identifier"):
        symbol("A B")
    with pytest.raises(ValueError, match="not a valid identifier"):
        symbol("A; DROP")
    with pytest.raises(TypeError):
        symbol("A")[1]
    assert symbol("a").col("x")._expression.sql == 'A."X"'
    assert symbol("a")["x y"]._expression.sql == 'A."x y"'
    for bad in (-1, 1.5, True, "1"):
        with pytest.raises(ValueError, match="non-negative integer"):
            prev("price", bad)
    with pytest.raises(TypeError):
        prev(1)
    assert first("price")._expression.sql == 'FIRST("PRICE")'
    with pytest.raises(TypeError):
        first("price", 1)
    with pytest.raises(TypeError):
        last("price", offset=1)


@pytest.mark.parametrize(
    "make_column, name",
    [
        (lambda: first("price"), "FIRST"),
        (lambda: last("price"), "LAST"),
        (lambda: prev("price"), "PREV"),
        (lambda: F.next("price"), "NEXT"),
        (lambda: match_number(), "MATCH_NUMBER"),
        (lambda: match_sequence_number(), "MATCH_SEQUENCE_NUMBER"),
        (lambda: classifier(), "CLASSIFIER"),
        (lambda: symbol("A")["price"], "MatchRecognizeSymbolColumn"),
        (lambda: col("price").running(), "MatchRecognizeSemantics"),
        (lambda: col("price").final(), "MatchRecognizeSemantics"),
    ],
)
def test_helpers_raise_outside_match_recognize(df, make_column, name):
    with pytest.raises(ValueError, match=f"{name}.*match_recognize"):
        df.select(make_column())._select_statement.sql_query


def test_not_supported_with_ast_enabled(mock_server_connection):
    session = Session(mock_server_connection)
    df = session.create_dataframe([[1, 10]], schema=["day", "price"])
    kwargs = {"pattern": "UP+", "define": DEFINE, "measures": {"m": match_number()}}
    set_ast_state(AstFlagSource.TEST, True)
    try:
        with pytest.raises(NotImplementedError, match="AST"):
            df.match_recognize(**kwargs)
    finally:
        set_ast_state(AstFlagSource.TEST, False)
    assert df.match_recognize(**kwargs) is not None
