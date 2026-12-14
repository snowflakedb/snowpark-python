#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import datetime
import math
import unittest.mock
from typing import Iterable

import pytest

from snowflake.snowpark import DataFrame, Row
from snowflake.snowpark.functions import (
    abs,
    ai_complete,
    array_agg,
    array_construct,
    asc,
    call_function,
    col,
    concat,
    concat_ws,
    contains,
    count,
    current_date,
    current_time,
    current_timestamp,
    datediff,
    dense_rank,
    desc,
    get,
    is_null,
    lag,
    lead,
    lit,
    max,
    min,
    rank,
    row_number,
    sum,
    to_char,
    to_date,
)
from snowflake.snowpark.mock._functions import MockedFunctionRegistry, patch
from snowflake.snowpark.mock._snowflake_data_type import ColumnEmulator, ColumnType
from snowflake.snowpark.mock.exceptions import SnowparkLocalTestingException
from snowflake.snowpark.types import (
    ArrayType,
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
    VariantType,
)
from snowflake.snowpark.window import Window

from tests.utils import Utils


@pytest.mark.parametrize(
    "unit,start,end,expected",
    [
        ("year", "2023-12-31", "2024-01-01", 1),
        ("month", "2024-03-01", "2024-01-31", -2),
        ("week", "2024-01-07T23:59:00", "2024-01-08T00:00:00", 1),
        ("day", "2024-01-01T23:00:00", "2024-01-02T01:00:00", 1),
        ("hour", "2024-01-01T01:59:59", "2024-01-01T02:00:00", 1),
        ("minute", "2024-01-01T01:00:59", "2024-01-01T02:00:00", 60),
        ("minute", "2024-01-01T01:00:59", "2024-01-01T01:00:01", 0),
        ("second", "2024-01-01T00:00:00.999999", "2024-01-01T00:00:01", 1),
        ("millisecond", "2024-01-01T00:00:00.000999", "2024-01-01T00:00:00.001", 1),
    ],
)
def test_datediff_counts_boundaries(session, unit, start, end, expected):
    parse = (
        datetime.date.fromisoformat
        if unit in {"year", "month"}
        else datetime.datetime.fromisoformat
    )
    df = session.create_dataframe([(parse(start), parse(end))], schema=["a", "b"])
    assert df.select(datediff(unit, "a", "b")).collect() == [Row(expected)]


def test_col(session):
    origin_df: DataFrame = session.create_dataframe(
        [
            [1, "a", True],
            [6, "c", False],
            [None, None, None],
        ],
        schema=["m", "n", "o"],
    )
    assert origin_df.select(col("m")).collect() == [Row(1), Row(6), Row(None)]
    assert origin_df.select(col("n")).collect() == [Row("a"), Row("c"), Row(None)]
    assert origin_df.select(col("o")).collect() == [Row(True), Row(False), Row(None)]


def test_max(session):
    origin_df: DataFrame = session.create_dataframe(
        [
            ["a", "ddd", 11.0, None, None, True, math.nan],
            ["a", "ddd", 22.0, None, None, True, math.nan],
            ["b", None, 99.0, None, math.nan, False, math.nan],
            ["b", "g", None, None, math.nan, None, math.nan],
        ],
        schema=["m", "n", "o", "p", "q", "r", "s"],
    )
    # JIRA for same name alias support: https://snowflakecomputing.atlassian.net/browse/SNOW-845619
    assert origin_df.select(max("m").as_("a")).collect() == [Row("b")]
    assert origin_df.select(max("n").as_("b")).collect() == [Row("g")]
    assert origin_df.select(max("o").as_("c")).collect() == [Row(99.0)]
    assert origin_df.select(max("p").as_("d")).collect() == [Row(None)]
    assert math.isnan(origin_df.select(max("q").as_("e")).collect()[0][0])
    assert origin_df.select(max("r").as_("f")).collect() == [Row(True)]
    assert math.isnan(origin_df.select(max("s").as_("g")).collect()[0][0])


def test_min(session):
    origin_df: DataFrame = session.create_dataframe(
        [
            ["a", "ddd", 11.0, None, None, True, math.nan],
            ["a", "ddd", 22.0, None, None, True, math.nan],
            ["b", None, 99.0, None, math.nan, False, math.nan],
            ["b", "g", None, None, math.nan, None, math.nan],
        ],
        schema=["m", "n", "o", "p", "q", "r", "s"],
    )

    # JIRA for same name alias support: https://snowflakecomputing.atlassian.net/browse/SNOW-845619
    assert origin_df.select(min("m").as_("a")).collect() == [Row("a")]
    assert origin_df.select(min("n").as_("b")).collect() == [Row("ddd")]
    assert origin_df.select(min("o").as_("c")).collect() == [Row(11.0)]
    assert origin_df.select(min("p").as_("d")).collect() == [Row(None)]
    assert math.isnan(origin_df.select(min("q").as_("e")).collect()[0][0])
    assert origin_df.select(min("r").as_("f")).collect() == [Row(False)]
    assert math.isnan(origin_df.select(min("s").as_("g")).collect()[0][0])


def test_to_date(session):
    origin_df: DataFrame = session.create_dataframe(
        ["2013-05-17", "31536000000000"],
        schema=["m"],
    )

    assert origin_df.select(to_date("m")).collect() == [
        Row(datetime.date(2013, 5, 17)),
        Row(datetime.date(1971, 1, 1)),
    ]


def test_contains(session):
    origin_df: DataFrame = session.create_dataframe(
        [
            ["1", "2"],
            ["3", "4"],
            ["5", "5"],
        ],
        schema=["m", "n"],
    )

    assert origin_df.select(contains(col("m"), col("n"))).collect() == [
        Row(False),
        Row(False),
        Row(True),
    ]

    origin_df: DataFrame = session.create_dataframe(
        [
            ["abcd", "bc"],
            ["defgg", "gg"],
            ["xx", "zz"],
        ],
        schema=["m", "n"],
    )

    assert origin_df.select(contains(col("m"), col("n"))).collect() == [
        Row(True),
        Row(True),
        Row(False),
    ]

    assert origin_df.select(contains(col("m"), lit("xx"))).collect() == [
        Row(False),
        Row(False),
        Row(True),
    ]


def test_abs(session):
    origin_df: DataFrame = session.create_dataframe(
        [
            [1, -4],
            [-1, -5],
            [2, -6],
        ],
        schema=["m", "n"],
    )
    assert origin_df.select(abs(col("m"))).collect() == [Row(1), Row(1), Row(2)]


def test_asc_and_desc(session):
    origin_df: DataFrame = session.create_dataframe(
        [
            [1],
            [8],
            [6],
            [3],
            [100],
            [400],
        ],
        schema=["v"],
    )
    expected = [Row(1), Row(3), Row(6), Row(8), Row(100), Row(400)]
    assert origin_df.sort(asc(col("v"))).collect() == expected
    expected.reverse()
    assert origin_df.sort(desc(col("v"))).collect() == expected


def test_count(session):
    origin_df: DataFrame = session.create_dataframe(
        [
            [1],
            [8],
            [6],
            [3],
            [100],
            [400],
        ],
        schema=["v"],
    )
    assert origin_df.select(count("v")).collect() == [Row(6)]


def test_is_null(session):
    origin_df: DataFrame = session.create_dataframe(
        [
            [float("nan"), 2, "abc"],
            [3.0, 4, "def"],
            [6.0, 5, "ghi"],
            [8.0, 7, None],
            [float("nan"), 200, None],
        ],
        schema=["a", "b", "c"],
    )
    assert origin_df.select(is_null("a"), is_null("b"), is_null("c")).collect() == [
        Row(False, False, False),
        Row(False, False, False),
        Row(False, False, False),
        Row(False, False, True),
        Row(False, False, True),
    ]


def test_take_first(session):
    origin_df: DataFrame = session.create_dataframe(
        [
            [float("nan"), 2, "abc"],
            [3.0, 4, "def"],
            [6.0, 5, "ghi"],
            [8.0, 7, None],
            [float("nan"), 200, None],
        ],
        schema=["a", "b", "c"],
    )
    assert (
        math.isnan(origin_df.select("a").first()[0])
        and len(origin_df.select("a").first()) == 1
    )
    assert origin_df.select("a", "c").order_by("c", ascending=False).first(2) == [
        Row(6.0, "ghi"),
        Row(3.0, "def"),
    ]

    res = origin_df.select("a", "b", "c").take(10)
    assert len(res) == 5
    assert math.isnan(res[0][0]) and res[0][1] == 2 and res[0][2] == "abc"
    assert res[1:4] == [
        Row(3.0, 4, "def"),
        Row(6.0, 5, "ghi"),
        Row(8.0, 7, None),
    ]
    assert math.isnan(res[4][0]) and res[4][1] == 200 and res[4][2] is None

    res = origin_df.select("a", "b", "c").take(-1)
    assert len(res) == 5
    assert math.isnan(res[0][0]) and res[0][1] == 2 and res[0][2] == "abc"
    assert res[1:4] == [
        Row(3.0, 4, "def"),
        Row(6.0, 5, "ghi"),
        Row(8.0, 7, None),
    ]
    assert math.isnan(res[4][0]) and res[4][1] == 200 and res[4][2] is None


def test_show(session):
    origin_df: DataFrame = session.create_dataframe(
        [
            [float("nan"), 2, "abc"],
            [3.0, 4, "def"],
            [6.0, 5, "ghi"],
            [8.0, 7, None],
            [float("nan"), 200, None],
        ],
        schema=["a", "b", "c"],
    )

    origin_df.show()
    assert (
        origin_df._show_string(_emit_ast=False)
        == """
--------------------
|"A"  |"B"  |"C"   |
--------------------
|nan  |2    |abc   |
|3.0  |4    |def   |
|6.0  |5    |ghi   |
|8.0  |7    |NULL  |
|nan  |200  |NULL  |
--------------------\n""".lstrip()
    )

    assert (
        origin_df._show_string(2, 2, _emit_ast=False)
        == """
----------------
|"A...|"B...|"C...|
----------------
|na...|2   |ab...|
|3....|4   |de...|
----------------\n""".lstrip()
    )


def test_to_char_is_row_index_agnostic(session):
    df = session.create_dataframe([[1, 2], [3, 4], [5, 6]], schema=["a", "b"])
    assert df.filter(col("a") > 3).select(to_char(col("a")), col("b")).collect() == [
        Row("5", 6)
    ]


@pytest.mark.skipif(
    "not config.getoption('local_testing_mode', default=True)",
    reason="Only test local testing code in local testing mode.",
)
def test_function_register_unregister(session):
    registry = MockedFunctionRegistry()

    def _abs(x):
        return math.abs(x)

    # Try register/unregister using actual function
    assert registry.get_function("abs") is None
    mocked = registry.register(abs, _abs)
    assert registry.get_function("abs") == mocked
    registry.unregister(abs)
    assert registry.get_function("abs") is None

    # Try register/unregister using function name
    assert registry.get_function("abs") is None
    mocked = registry.register("abs", _abs)
    assert registry.get_function("abs") == mocked
    registry.unregister("abs")
    assert registry.get_function("abs") is None


def test_current_time(session):
    df = session.create_dataframe([1], schema=["a"])
    now_datetime = datetime.datetime(2024, 8, 13, 10, 1, 50)
    with unittest.mock.patch("snowflake.snowpark.mock._functions.datetime") as dt:
        dt.datetime.now.return_value = now_datetime
        assert df.select(
            current_timestamp(), current_date(), current_time()
        ).collect() == [Row(now_datetime, now_datetime.date(), now_datetime.time())]


def test_patch_unsupported_function(session):
    df = session.create_dataframe([[3, 1], [3, 2], [4, 3]], schema=["a", "b"])
    with pytest.raises(NotImplementedError):
        df.select(
            call_function("my_function", df["a"], df["b"]).alias("greatest")
        ).collect()

    @patch("my_mocked_function")
    def mock_my_mocked_function(
        *columns: Iterable[ColumnEmulator],
    ) -> ColumnEmulator:
        return ColumnEmulator(
            [1] * len(columns[0]), sf_type=ColumnType(IntegerType(), False)
        )

    assert df.select(
        call_function("my_mocked_function", df["a"], df["b"]).alias("greatest")
    ).collect() == [Row(1), Row(1), Row(1)]

    @patch("my_mocked_function_2")
    def mock_wrong_patch(columns: Iterable[ColumnEmulator]) -> ColumnEmulator:
        return ColumnEmulator(
            [1] * len(columns[0]), sf_type=ColumnType(IntegerType(), False)
        )

    with pytest.raises(SnowparkLocalTestingException) as exc:
        df.select(
            call_function("my_mocked_function_2", df["a"], df["b"]).alias("greatest")
        ).collect()
    assert "Please ensure the implementation follows specifications" in str(exc.value)


def test_row_number(session):
    df = session.create_dataframe(
        [
            (1, datetime.datetime(2020, 1, 1, 1, 1, 1)),
            (1, datetime.datetime(2020, 1, 1, 1, 1, 2)),
            (2, datetime.datetime(2020, 1, 1, 1, 1, 3)),
            (2, datetime.datetime(2020, 1, 1, 1, 1, 4)),
            (3, datetime.datetime(2020, 1, 1, 1, 1, 5)),
            (3, datetime.datetime(2020, 1, 1, 1, 1, 6)),
            (3, datetime.datetime(2020, 1, 1, 1, 1, 7)),
            (3, datetime.datetime(2020, 1, 1, 1, 1, 8)),
        ],
        schema=["a", "b"],
    )

    window = Window.partitionBy("a").order_by("b")
    Utils.check_answer(
        df.withColumn("c", row_number().over(window)),
        [
            Row(1, datetime.datetime(2020, 1, 1, 1, 1, 1), 1),
            Row(1, datetime.datetime(2020, 1, 1, 1, 1, 2), 2),
            Row(2, datetime.datetime(2020, 1, 1, 1, 1, 3), 1),
            Row(2, datetime.datetime(2020, 1, 1, 1, 1, 4), 2),
            Row(3, datetime.datetime(2020, 1, 1, 1, 1, 5), 1),
            Row(3, datetime.datetime(2020, 1, 1, 1, 1, 6), 2),
            Row(3, datetime.datetime(2020, 1, 1, 1, 1, 7), 3),
            Row(3, datetime.datetime(2020, 1, 1, 1, 1, 8), 4),
        ],
    )


def test_rank(session):
    df_to_test = session.create_dataframe(
        [
            ("A", 1, 2),
            ("A", 1, 2),
            ("A", 2, 4),
            ("A", 3, 4),
            ("B", 3, 1),
            ("B", 2, 2),
            ("B", 3, 3),
            ("B", 1, 4),
            ("B", 4, 5),
        ],
        ["cat", "val", "val2"],
    )

    # Test ascending single column
    window_spec_asc = Window.partition_by(col("cat")).order_by(col("val").asc())
    df_ranked_asc = df_to_test.with_column("rank", rank().over(window_spec_asc))
    Utils.check_answer(
        df_ranked_asc,
        [
            Row("A", 1, 2, 1),
            Row("A", 1, 2, 1),
            Row("A", 2, 4, 3),
            Row("A", 3, 4, 4),
            Row("B", 1, 4, 1),
            Row("B", 2, 2, 2),
            Row("B", 3, 1, 3),
            Row("B", 3, 3, 3),
            Row("B", 4, 5, 5),
        ],
    )

    # Test descending single column
    window_spec_desc = Window.partition_by(col("cat")).order_by(col("val").desc())
    df_ranked_desc = df_to_test.with_column("rank", rank().over(window_spec_desc))
    Utils.check_answer(
        df_ranked_desc,
        [
            Row("A", 3, 4, 1),
            Row("A", 2, 4, 2),
            Row("A", 1, 2, 3),
            Row("A", 1, 2, 3),
            Row("B", 4, 5, 1),
            Row("B", 3, 1, 2),
            Row("B", 3, 3, 2),
            Row("B", 2, 2, 4),
            Row("B", 1, 4, 5),
        ],
    )

    # Test ascending double column
    window_spec_asc = Window.partition_by(col("cat")).order_by(
        col("val").asc(), col("val2").asc()
    )
    df_ranked_asc = df_to_test.with_column("rank", rank().over(window_spec_asc))
    Utils.check_answer(
        df_ranked_asc,
        [
            Row("A", 1, 2, 1),
            Row("A", 1, 2, 1),
            Row("A", 2, 4, 3),
            Row("A", 3, 4, 4),
            Row("B", 1, 4, 1),
            Row("B", 2, 2, 2),
            Row("B", 3, 1, 3),
            Row("B", 3, 3, 4),
            Row("B", 4, 5, 5),
        ],
    )

    # Test descending double column
    window_spec_desc = Window.partition_by(col("cat")).order_by(
        col("val").desc(), col("val2").desc()
    )
    df_ranked_desc = df_to_test.with_column("rank", rank().over(window_spec_desc))
    Utils.check_answer(
        df_ranked_desc,
        [
            Row("A", 3, 4, 1),
            Row("A", 2, 4, 2),
            Row("A", 1, 2, 3),
            Row("A", 1, 2, 3),
            Row("B", 4, 5, 1),
            Row("B", 3, 3, 2),
            Row("B", 3, 1, 3),
            Row("B", 2, 2, 4),
            Row("B", 1, 4, 5),
        ],
    )

    # Test asc and desc
    window_spec_asc_desc = Window.partition_by(col("cat")).order_by(
        col("val").asc(), col("val2").desc()
    )
    df_ranked_asc_desc = df_to_test.with_column(
        "rank", rank().over(window_spec_asc_desc)
    )
    Utils.check_answer(
        df_ranked_asc_desc,
        [
            Row("A", 1, 2, 1),
            Row("A", 1, 2, 1),
            Row("A", 2, 4, 3),
            Row("A", 3, 4, 4),
            Row("B", 1, 4, 1),
            Row("B", 2, 2, 2),
            Row("B", 3, 3, 3),
            Row("B", 3, 1, 4),
            Row("B", 4, 5, 5),
        ],
    )


def test_dense_rank(session):
    df = session.create_dataframe(
        [
            ("A", 1),
            ("A", 1),
            ("A", 2),
            ("A", 3),
            ("B", 2),
            ("B", 3),
        ],
        ["cat", "val"],
    )
    window_spec = Window.partition_by(col("cat")).order_by(col("val").asc())
    result = df.with_column("dense_rank", dense_rank().over(window_spec))
    Utils.check_answer(
        result,
        [
            Row("A", 1, 1),
            Row("A", 1, 1),
            Row("A", 2, 2),
            Row("A", 3, 3),
            Row("B", 2, 1),
            Row("B", 3, 2),
        ],
    )


def test_dense_rank_null_partition(session):
    """dense_rank() should handle NULL partition values (SNOW-3244422)."""
    df = session.create_dataframe(
        [
            ("A", 1),
            ("A", 2),
            (None, 3),
            (None, 1),
            ("B", 5),
        ],
        ["cat", "val"],
    )
    window_spec = Window.partition_by(col("cat")).order_by(col("val").asc())
    result = df.with_column("dense_rank", dense_rank().over(window_spec))
    Utils.check_answer(
        result,
        [
            Row("A", 1, 1),
            Row("A", 2, 2),
            Row("B", 5, 1),
            Row(None, 1, 1),
            Row(None, 3, 2),
        ],
    )


def test_rank_null_partition(session):
    """rank() should handle NULL partition values."""
    df = session.create_dataframe(
        [
            ("A", 1),
            ("A", 1),
            (None, 2),
            (None, 3),
            (None, 3),
        ],
        ["cat", "val"],
    )
    window_spec = Window.partition_by(col("cat")).order_by(col("val").asc())
    result = df.with_column("rank", rank().over(window_spec))
    Utils.check_answer(
        result,
        [
            Row("A", 1, 1),
            Row("A", 1, 1),
            Row(None, 2, 1),
            Row(None, 3, 2),
            Row(None, 3, 2),
        ],
    )


def test_row_number_null_partition(session):
    """row_number() should handle NULL partition values."""
    df = session.create_dataframe(
        [
            ("A", 1),
            ("A", 2),
            (None, 3),
            (None, 1),
        ],
        ["cat", "val"],
    )
    window_spec = Window.partition_by(col("cat")).order_by(col("val").asc())
    result = df.with_column("row_num", row_number().over(window_spec))
    Utils.check_answer(
        result,
        [
            Row("A", 1, 1),
            Row("A", 2, 2),
            Row(None, 1, 1),
            Row(None, 3, 2),
        ],
    )


def test_window_agg_null_partition(session):
    """Aggregate window functions should handle NULL partition values."""
    df = session.create_dataframe(
        [
            ("A", 1),
            ("A", 3),
            (None, 2),
            (None, 4),
        ],
        ["cat", "val"],
    )
    window_spec = Window.partition_by(col("cat"))
    result = df.with_column("total", sum("val").over(window_spec))
    Utils.check_answer(
        result,
        [
            Row("A", 1, 4),
            Row("A", 3, 4),
            Row(None, 2, 6),
            Row(None, 4, 6),
        ],
    )


def test_window_indexing(session):
    df = session.create_dataframe(
        [
            [1, 1, 1],
            [2, 2, 1],
            [2, 2, 1],
            [2, 1, 1],
        ],
        ["A", "B", "VAL"],
    )

    window_a = Window.partition_by("A")
    window_both = Window.partition_by("B", "A")

    windowed = df.with_columns(
        ["_A", "_BA"],
        [sum("VAL").over(window_a), sum("VAL").over(window_both)],
    )

    Utils.check_answer(
        windowed,
        [
            Row(1, 1, 1, 1, 1),
            Row(2, 2, 1, 3, 2),
            Row(2, 2, 1, 3, 2),
            Row(2, 1, 1, 3, 1),
        ],
    )


LAG_LEAD_MULTI_PARTITION_DATA = [
    [1, 1, 2, "a"],
    [2, 1, 2, "b"],
    [3, 1, 3, "c"],
    [4, 1, 1, "d"],
    [5, 1, 1, "e"],
    [6, 1, 1, "f"],
    [7, 1, 2, "g"],
    [8, 1, 2, "h"],
    [9, 1, 3, "i"],
    [10, 1, 2, "j"],
    [11, 2, 1, "k"],
    [12, 1, 1, "l"],
    [13, 2, 3, "m"],
]


def test_lag_with_multiple_partition_columns(session):
    df = session.create_dataframe(
        LAG_LEAD_MULTI_PARTITION_DATA, ["ID", "GROUP_ONE", "GROUP_TWO", "LETTER"]
    )
    window = Window.partition_by("GROUP_ONE", "GROUP_TWO").order_by("ID")
    Utils.check_answer(
        df.select("ID", lag("LETTER").over(window)),
        [
            Row(1, None),
            Row(2, "a"),
            Row(3, None),
            Row(4, None),
            Row(5, "d"),
            Row(6, "e"),
            Row(7, "b"),
            Row(8, "g"),
            Row(9, "c"),
            Row(10, "h"),
            Row(11, None),
            Row(12, "f"),
            Row(13, None),
        ],
    )


def test_lead_with_multiple_partition_columns(session):
    df = session.create_dataframe(
        LAG_LEAD_MULTI_PARTITION_DATA, ["ID", "GROUP_ONE", "GROUP_TWO", "LETTER"]
    )
    window = Window.partition_by("GROUP_ONE", "GROUP_TWO").order_by("ID")
    Utils.check_answer(
        df.select("ID", lead("LETTER").over(window)),
        [
            Row(1, "b"),
            Row(2, "g"),
            Row(3, "i"),
            Row(4, "e"),
            Row(5, "f"),
            Row(6, "l"),
            Row(7, "h"),
            Row(8, "j"),
            Row(9, None),
            Row(10, None),
            Row(11, None),
            Row(12, None),
            Row(13, None),
        ],
    )


def test_rows_between_with_multiple_partition_columns(session):
    df = session.create_dataframe(
        LAG_LEAD_MULTI_PARTITION_DATA, ["ID", "GROUP_ONE", "GROUP_TWO", "LETTER"]
    )
    window = (
        Window.partition_by("GROUP_ONE", "GROUP_TWO")
        .order_by("ID")
        .rows_between(Window.UNBOUNDED_PRECEDING, Window.CURRENT_ROW)
    )
    Utils.check_answer(
        df.select("ID", sum("ID").over(window)),
        [
            Row(1, 1),
            Row(2, 3),
            Row(3, 3),
            Row(4, 4),
            Row(5, 9),
            Row(6, 15),
            Row(7, 10),
            Row(8, 18),
            Row(9, 12),
            Row(10, 28),
            Row(11, 11),
            Row(12, 27),
            Row(13, 13),
        ],
    )


def test_get(session):
    data = [
        Row(101, 1, "cat"),
        Row(101, 2, "dog"),
        Row(101, 3, "dog"),
        Row(102, 4, "cat"),
    ]
    df = session.create_dataframe(data, schema=["ID", "TS", "VALUE"])

    agged = df.groupBy("ID").agg(
        array_agg(col("VALUE")).within_group(col("TS")).alias("VALUES")
    )
    get_df = agged.select("ID", get(col("VALUES"), 1).alias("ELEMENT"))
    Utils.check_answer(get_df, [Row(102, None), Row(101, '"dog"')])


def test_array_construct_indexing(session):
    data = [
        Row(a=1, b="name1", c=5.2),
        Row(a=2, b="name2", c=3.9),
        Row(a=3, b="name3", c=10.8),
    ]

    df = session.create_dataframe(data=data)

    df = df.with_column("d", array_construct(*["a", "b", "c"]))

    for n, result in [
        (
            1,
            [
                Row(
                    1,
                    "name1",
                    5.2,
                    '[\n  1,\n  "name1",\n  5.2\n]',
                    '[\n  1,\n  "name1",\n  5.2\n]',
                )
            ],
        ),
        (
            2,
            [
                Row(
                    2,
                    "name2",
                    3.9,
                    '[\n  2,\n  "name2",\n  3.9\n]',
                    '[\n  2,\n  "name2",\n  3.9\n]',
                )
            ],
        ),
        (
            3,
            [
                Row(
                    3,
                    "name3",
                    10.8,
                    '[\n  3,\n  "name3",\n  10.8\n]',
                    '[\n  3,\n  "name3",\n  10.8\n]',
                )
            ],
        ),
    ]:
        # Each filter changes the index for the result. Test taht array construct maintains the index correctly
        filtered = df.filter(col("a") == n)
        filtered = filtered.with_column("arr", array_construct(*["a", "b", "c"]))
        Utils.check_answer(filtered, result)


def test_concat_ws_indexing(session):
    df = session.create_dataframe([(1, "A"), (2, "B"), (3, "C")], schema=["A", "B"])
    filtered = df.where(df.A > 1)
    final = filtered.with_column("concat", concat_ws(lit("-"), "A", "B"))
    Utils.check_answer(final, [Row(2, "B", "2-B"), Row(3, "C", "3-C")])


def test_concat_indexing(session):
    """SNOW-3203859: filter + withColumn(concat) should not produce extra NaN rows."""
    df = session.create_dataframe([(1, "A"), (2, "B"), (3, "C")], schema=["A", "B"])
    filtered = df.where(df.A > 1)
    final = filtered.with_column("concat", concat(col("A"), lit("_"), col("B")))
    Utils.check_answer(final, [Row(2, "B", "2_B"), Row(3, "C", "3_C")])


def test_ai_complete(session):
    """Test that ai_complete (NamedFunctionExpression) works with mock framework."""
    df = session.create_dataframe(
        [["Hello world"], ["Test prompt"]], schema=["prompt_text"]
    )

    # Mock the ai_complete function to return a simple response
    @patch("ai_complete")
    def mock_ai_complete(
        model=None,
        prompt=None,
        response_format=None,
        model_parameters=None,
        **kwargs,
    ) -> ColumnEmulator:
        """Simple mock that returns 'AI response: <prompt>' for each input."""
        assert (
            model == "test-model"
            and model_parameters == {"temperature": 0.5}
            and response_format == {"type": "json"}
        )

        responses = [{"response": f"AI response to {p}"} for p in prompt]
        from snowflake.snowpark.types import MapType, StringType

        return ColumnEmulator(
            data=responses,
            sf_type=ColumnType(MapType(StringType(), StringType()), False),
        )

    # Test ai_complete with named arguments (this creates a NamedFunctionExpression)
    result_df = df.select(
        ai_complete(
            model="test-model",
            prompt=col("prompt_text"),
            model_parameters={"temperature": 0.5},
            response_format={"type": "json"},
        ).alias("ai_response")
    )

    Utils.check_answer(
        result_df,
        [
            Row('{\n  "response": "AI response to Hello world"\n}'),
            Row('{\n  "response": "AI response to Test prompt"\n}'),
        ],
    )


def test_save_as_table_column_order_name_variant_type(session):
    schema = StructType(
        [
            StructField("ID", IntegerType()),
            StructField("NAME", StringType()),
            StructField("METADATA", VariantType()),
        ]
    )
    session.create_dataframe([], schema=schema).write.save_as_table(
        "TEST_VARIANT_COL_ORDER", table_type="temporary"
    )
    df = session.create_dataframe(
        [Row(ID=1, NAME="test")],
        schema=StructType(
            [
                StructField("ID", IntegerType()),
                StructField("NAME", StringType()),
            ]
        ),
    )
    df.write.mode("append").save_as_table("TEST_VARIANT_COL_ORDER", column_order="name")
    result = session.table("TEST_VARIANT_COL_ORDER").collect()
    assert len(result) == 1
    assert result[0]["ID"] == 1
    assert result[0]["NAME"] == "test"
    assert result[0]["METADATA"] is None


def test_save_as_table_column_order_name_map_type(session):
    schema = StructType(
        [
            StructField("ID", IntegerType()),
            StructField("DATA", MapType(StringType(), StringType())),
        ]
    )
    session.create_dataframe([], schema=schema).write.save_as_table(
        "TEST_MAP_COL_ORDER", table_type="temporary"
    )
    df = session.create_dataframe(
        [Row(ID=1)],
        schema=StructType([StructField("ID", IntegerType())]),
    )
    df.write.mode("append").save_as_table("TEST_MAP_COL_ORDER", column_order="name")
    result = session.table("TEST_MAP_COL_ORDER").collect()
    assert len(result) == 1
    assert result[0]["ID"] == 1
    assert result[0]["DATA"] is None


def test_save_as_table_column_order_name_array_type(session):
    schema = StructType(
        [
            StructField("ID", IntegerType()),
            StructField("TAGS", ArrayType(StringType())),
        ]
    )
    session.create_dataframe([], schema=schema).write.save_as_table(
        "TEST_ARRAY_COL_ORDER", table_type="temporary"
    )
    df = session.create_dataframe(
        [Row(ID=1)],
        schema=StructType([StructField("ID", IntegerType())]),
    )
    df.write.mode("append").save_as_table("TEST_ARRAY_COL_ORDER", column_order="name")
    result = session.table("TEST_ARRAY_COL_ORDER").collect()
    assert len(result) == 1
    assert result[0]["ID"] == 1
    assert result[0]["TAGS"] is None
