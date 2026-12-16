#!/usr/bin/env python3
#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import pytest

import snowflake.snowpark.functions as F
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

# P1 has two V shapes: days 1-5 (10 8 6 9 12) and days 6-8 (7 5 8). P2 never matches.
PRICES = [10, 8, 6, 9, 12, 7, 5, 8]
ROWS = [("P1", d, p) for d, p in zip(range(1, 9), PRICES)] + [
    ("P2", 1, 3),
    ("P2", 2, 4),
    ("P2", 3, 5),
]
V_SHAPE = {
    "pattern": "S DOWN+ UP+",
    "define": {"DOWN": col("price") < lag("price"), "UP": col("price") > lag("price")},
    "partition_by": "ticker",
    "order_by": "day",
}
V_MEASURES = {
    "start_p": first(symbol("S")["price"]),
    "bottom": last(symbol("DOWN")["price"]),
    "end_p": last(symbol("UP")["price"]),
}

pytestmark = [
    pytest.mark.skipif(
        "config.getoption('local_testing_mode', default=False)",
        reason="MATCH_RECOGNIZE is not supported in Local Testing",
    ),
    pytest.mark.skipif(
        "config.getoption('enable_ast', default=False)",
        reason="DataFrame.match_recognize doesn't support AST yet",
    ),
]


@pytest.fixture(scope="module")
def prices(session):
    return session.create_dataframe(ROWS, schema=["ticker", "day", "price"])


@pytest.fixture(params=[True, False], ids=["simplifier_on", "simplifier_off"])
def simplifier(request, session):
    original = session.sql_simplifier_enabled
    session.sql_simplifier_enabled = request.param
    try:
        yield request.param
    finally:
        session.sql_simplifier_enabled = original


def rows(df):
    return [tuple(r) for r in df.collect()]


def test_v_shape_one_row_per_match(prices, simplifier):
    df = prices.match_recognize(**V_SHAPE, measures={"m": match_number(), **V_MEASURES})
    assert df.columns == ["TICKER", "M", "START_P", "BOTTOM", "END_P"]
    assert sorted(rows(df)) == [("P1", 1, 10, 6, 12), ("P1", 2, 7, 5, 8)]
    # The result is a regular DataFrame
    assert rows(df.filter(col("m") == 2).select("ticker", "end_p")) == [("P1", 8)]
    assert df.count() == 2


def test_default_rows_per_match_and_skip_are_one_and_past_last_row(prices):
    df = prices.match_recognize(**V_SHAPE, measures={"m": match_number()})
    assert "ONE ROW PER MATCH" in df.queries["queries"][-1]
    assert "AFTER MATCH SKIP PAST LAST ROW" in df.queries["queries"][-1]
    assert sorted(rows(df)) == [("P1", 1), ("P1", 2)]


def test_one_row_per_match_without_measures(prices):
    df = prices.match_recognize(**V_SHAPE)
    assert df.columns == ["TICKER"]
    assert rows(df) == [("P1",), ("P1",)]


MEASURES_ALL = {
    "m": match_number(),
    "c": classifier(),
    "q": match_sequence_number(),
}
MATCHED_ROWS = [
    ("P1", 1, 10, 1, "S", 1),
    ("P1", 2, 8, 1, "DOWN", 2),
    ("P1", 3, 6, 1, "DOWN", 3),
    ("P1", 4, 9, 1, "UP", 4),
    ("P1", 5, 12, 1, "UP", 5),
    ("P1", 6, 7, 2, "S", 1),
    ("P1", 7, 5, 2, "DOWN", 2),
    ("P1", 8, 8, 2, "UP", 3),
]


@pytest.mark.parametrize(
    "mode, expected",
    [
        ("all", MATCHED_ROWS),
        ("all_omit_empty", MATCHED_ROWS),
        (
            "all_with_unmatched",
            MATCHED_ROWS
            + [("P2", d, p, None, None, None) for d, p in [(1, 3), (2, 4), (3, 5)]],
        ),
    ],
)
def test_rows_per_match_all_modes(prices, simplifier, mode, expected):
    df = prices.match_recognize(**V_SHAPE, measures=MEASURES_ALL, rows_per_match=mode)
    assert df.columns == ["TICKER", "DAY", "PRICE", "M", "C", "Q"]
    assert rows(df.sort("ticker", "day")) == expected


def test_rows_per_match_empty_matches(prices, simplifier):
    p1 = prices.filter(col("ticker") == "P1")
    kwargs = {
        "pattern": "DOWN*",
        "define": {"DOWN": col("price") < lag("price")},
        "order_by": "day",
        "measures": {"m": match_number(), "c": classifier()},
    }
    # "all" is SHOW EMPTY MATCHES: each row that is not part of a DOWN run is an empty match
    shown = rows(p1.match_recognize(**kwargs, rows_per_match="all").sort("day"))
    assert shown == [
        ("P1", 1, 10, 1, None),
        ("P1", 2, 8, 2, "DOWN"),
        ("P1", 3, 6, 2, "DOWN"),
        ("P1", 4, 9, 3, None),
        ("P1", 5, 12, 4, None),
        ("P1", 6, 7, 5, "DOWN"),
        ("P1", 7, 5, 5, "DOWN"),
        ("P1", 8, 8, 6, None),
    ]
    omitted = rows(
        p1.match_recognize(**kwargs, rows_per_match="all_omit_empty").sort("day")
    )
    assert omitted == [r for r in shown if r[4] is not None]


def test_after_match_skip_options(prices, simplifier):
    def matches(skip):
        df = prices.match_recognize(
            **V_SHAPE, measures=V_MEASURES, after_match_skip=skip
        )
        return sorted(rows(df))

    # Matches start at days 1 (10..12), 2 (8..12), 5 (12..8) and 6 (7..8)
    all_matches = [
        ("P1", 7, 5, 8),
        ("P1", 8, 6, 12),
        ("P1", 10, 6, 12),
        ("P1", 12, 5, 8),
    ]
    assert matches("past_last_row") == [("P1", 7, 5, 8), ("P1", 10, 6, 12)]
    assert matches("PAST_LAST_ROW") == matches("past_last_row")
    assert matches("to_next_row") == all_matches
    # After the first match (days 1-5), resume at its last DOWN row (day 3), first UP row
    # (day 4) or last UP row (day 5): the next match starts at day 5.
    assert matches(("to_last", "DOWN")) == [("P1", 10, 6, 12), ("P1", 12, 5, 8)]
    assert matches(("to_first", "UP")) == [("P1", 10, 6, 12), ("P1", 12, 5, 8)]
    assert matches(("to_last", "up")) == [("P1", 10, 6, 12), ("P1", 12, 5, 8)]
    # Resuming at the first DOWN row (day 2) finds the overlapping matches
    assert matches(("to_first", "DOWN")) == all_matches


def test_running_and_final_semantics(prices, simplifier):
    df = prices.match_recognize(
        **V_SHAPE,
        measures={
            "running_last": last("price").running(),
            "final_last": last("price").final(),
            "final_first": first("price").final(),
        },
        rows_per_match="all",
    )
    assert rows(df.sort("day")) == [
        ("P1", 1, 10, 10, 12, 10),
        ("P1", 2, 8, 8, 12, 10),
        ("P1", 3, 6, 6, 12, 10),
        ("P1", 4, 9, 9, 12, 10),
        ("P1", 5, 12, 12, 12, 10),
        ("P1", 6, 7, 7, 8, 7),
        ("P1", 7, 5, 5, 8, 7),
        ("P1", 8, 8, 8, 8, 7),
    ]


def test_final_with_one_row_per_match(prices):
    df = prices.match_recognize(
        **V_SHAPE, measures={"fl": last(symbol("UP")["price"]).final()}
    )
    assert sorted(rows(df)) == [("P1", 8), ("P1", 12)]


def test_prev_and_next(session, simplifier):
    df = session.create_dataframe([(1, 10), (2, 12), (3, 15)], schema=["id", "price"])
    result = df.match_recognize(
        pattern="A+",
        define={"A": col("price") > 0},
        order_by="id",
        measures={"p": prev("price"), "p2": prev("price", 2), "n": F.next("price")},
        rows_per_match="all",
    )
    assert rows(result.sort("id")) == [
        (1, 10, None, None, 12),
        (2, 12, 10, None, 15),
        (3, 15, 12, 10, None),
    ]


def test_symbol_qualified_measures(session, simplifier):
    df = session.create_dataframe([(1, 10), (2, 12), (3, 9)], schema=["id", "price"])
    result = df.match_recognize(
        pattern="A B",
        order_by="id",
        measures={"a": symbol("a")["price"], "b": symbol("B").col("price")},
        define={"A": col("price") < 11, "b": col("price") > 11},
    )
    assert rows(result) == [(10, 12)]


def test_order_by_direction_is_honored(prices):
    df = prices.match_recognize(
        pattern="A+",
        define={"A": col("price") > 0},
        partition_by="ticker",
        order_by=col("day").desc(),
        measures={"f": first("price"), "l": last("price")},
    )
    # First and last row of each partition in descending day order
    assert sorted(rows(df)) == [("P1", 8, 10), ("P2", 5, 3)]


def test_define_condition_with_navigation_and_logic(session, simplifier):
    df = session.create_dataframe(
        [(1, 10), (2, 11), (3, 12), (4, 5), (5, 6)], schema=["id", "price"]
    )
    result = df.match_recognize(
        pattern="RISE{2} FALL",
        order_by="id",
        define={
            "RISE": col("price") > lag("price"),
            "FALL": (col("price") < lag("price")) & (col("price") < 6),
        },
        measures={"n": match_number(), "last_id": last("id")},
    )
    assert rows(result) == [(1, 4)]


def test_measure_alias_quoting(prices):
    df = prices.match_recognize(
        **V_SHAPE,
        measures={
            "Mixed Case": match_number(),
            "lower": match_number(),
            '"Exact"': match_number(),
        },
    )
    assert df.columns == ["TICKER", '"Mixed Case"', "LOWER", '"Exact"']
    assert sorted(rows(df)) == [("P1", 1, 1, 1), ("P1", 2, 2, 2)]


def test_dataframe_alias_and_chained_operations(prices, simplifier):
    df = prices.match_recognize(**V_SHAPE, measures={"m": match_number(), **V_MEASURES})
    result = df.filter(col("start_p") > 8).with_column(
        "range", col("end_p") - col("bottom")
    )
    assert rows(result.select("ticker", "m", "range")) == [("P1", 1, 6)]
    # The matched DataFrame can itself be the input of another match_recognize
    again = df.match_recognize(
        pattern="X",
        define={"X": col("m") > 0},
        order_by="m",
        measures={"n": match_number()},
        rows_per_match="all",
    )
    assert again.count() == 2


def test_server_errors_are_surfaced(prices):
    from snowflake.snowpark.exceptions import SnowparkSQLException

    df = prices.match_recognize(
        **V_SHAPE, measures=V_MEASURES, after_match_skip=("to_first", "S")
    )
    with pytest.raises(SnowparkSQLException, match="infinite loop"):
        df.collect()


def test_helpers_outside_match_recognize_raise(prices):
    with pytest.raises(ValueError, match="match_recognize"):
        prices.select(first("price")).collect()
    with pytest.raises(ValueError, match="match_recognize"):
        prices.select(match_number()).collect()
    with pytest.raises(ValueError, match="match_recognize"):
        prices.filter(symbol("A")["price"] > 1).collect()
    with pytest.raises(ValueError, match="match_recognize"):
        prices.select(col("price").final()).collect()
