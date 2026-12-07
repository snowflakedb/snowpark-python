#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

from numbers import Integral

import numpy as np
import pytest

from snowflake.snowpark.functions import (
    array_agg,
    col,
    lit,
    sum as sum_,
    when,
)
from snowflake.snowpark.row import Row
from snowflake.snowpark.types import (
    ByteType,
    LongType,
    ShortType,
    StructField,
    StructType,
)
from tests.utils import Utils


@pytest.mark.parametrize("nullable", [False, True])
@pytest.mark.parametrize("datatype", [ShortType, ByteType])
@pytest.mark.parametrize(
    "data, expected, expected_sum",
    [
        (
            [[1000, 300], [32767, 2], [-32768, 2]],
            [
                Row(1001, 1300, 700, 300000),
                Row(32768, 32769, 32765, 65534),
                Row(-32767, -32766, -32770, -65536),
            ],
            299998.0,
        ),
        (
            [[100, 3], [127, 2], [-128, 2]],
            [
                Row(101, 103, 97, 300),
                Row(128, 129, 125, 254),
                Row(-127, -126, -130, -256),
            ],
            298.0,
        ),
    ],
)
def test_integral_arithmetic_does_not_wrap(
    session, nullable, datatype, data, expected, expected_sum
):
    df = session.create_dataframe(
        data,
        schema=StructType(
            [StructField(name, datatype(), nullable) for name in ("a", "b")]
        ),
    )
    result = df.select(
        col("a") + lit(1),
        col("a") + col("b"),
        col("a") - col("b"),
        col("a") * col("b"),
    ).collect()
    assert result == expected
    assert all(isinstance(value, Integral) for row in result for value in row)

    result = df.select(sum_(col("a") * col("b"))).collect()
    assert result == [Row(expected_sum)]


@pytest.mark.parametrize("datatype", [ShortType, ByteType])
def test_integral_arithmetic_with_null(session, datatype):
    df = session.create_dataframe(
        [[1000, None]],
        schema=StructType([StructField(name, datatype(), True) for name in ("a", "b")]),
    )
    assert df.select(
        col("a") + lit(1), col("a") + col("b"), col("a") * col("b")
    ).collect() == [Row(1001, None, None)]


@pytest.mark.parametrize("nullable", [False, True])
@pytest.mark.parametrize("datatype", [ShortType, ByteType])
def test_integral_arithmetic_round_trip(session, nullable, datatype):
    df = session.create_dataframe(
        [[1000], [32767], [-32768]],
        schema=StructType([StructField("a", datatype(), nullable)]),
    ).select((col("a") + lit(1)).alias("a"))
    assert df.schema == StructType([StructField("A", LongType(), nullable)])
    expected = [Row(1001), Row(32768), Row(-32767)]
    assert df.collect() == expected
    pandas_df = df.to_pandas()
    assert pandas_df.columns.tolist() == ["A"]
    assert pandas_df["A"].dtype == np.dtype("int64")
    assert session.create_dataframe(pandas_df).collect() == expected


@pytest.mark.parametrize("nullable", [False, True])
def test_short_type_comparison(session, nullable):
    df = session.create_dataframe(
        [[1000, 300], [32767, 32767], [-32768, 0]],
        schema=StructType(
            [StructField(name, ShortType(), nullable) for name in ("a", "b")]
        ),
    )
    result = df.select(col("a") > col("b")).collect()
    assert result == [Row(True), Row(False), Row(False)]
    assert all(isinstance(row[0], (bool, np.bool_)) for row in result)


@pytest.mark.parametrize("nullable", [False, True])
def test_short_type_filter(session, nullable):
    df = session.create_dataframe(
        [[1000], [32767], [-32768]],
        schema=StructType([StructField("a", ShortType(), nullable)]),
    )
    result = df.filter(col("a") == 1000).collect()
    assert result == [Row(1000)]
    assert isinstance(result[0][0], int)


@pytest.mark.parametrize("nullable", [False, True])
def test_short_type_join_condition(session, nullable):
    left = session.create_dataframe(
        [[1000], [32767], [-32768]],
        schema=StructType([StructField("a", ShortType(), nullable)]),
    )
    right = session.create_dataframe(
        [[1000], [32767], [-32768], [300]],
        schema=StructType([StructField("b", ShortType(), nullable)]),
    )
    result = left.join(right, left["a"] == right["b"]).sort("a").collect()
    assert result == [Row(-32768, -32768), Row(1000, 1000), Row(32767, 32767)]
    assert all(isinstance(value, int) for row in result for value in row)


def test_casewhen_with_non_zero_row_index(session):
    df = session.create_dataframe([[1, 2], [3, 4]], schema=["a", "b"])
    assert df.filter(col("a") > 1).select(
        when(col("a").is_null(), 5).when(col("a") == 1, 6).otherwise(7).as_("a")
    ).collect() == [Row(A=7)]


def test_like_with_non_zero_row_index(session):
    df = session.create_dataframe([["1", 2], ["3", 4]], schema=["a", "b"])
    assert df.filter(col("b") > 2).select(
        col("a").like("1").alias("res")
    ).collect() == [Row(RES=False)]


def test_like_with_several_rows(session):
    df = session.create_dataframe(
        [
            [
                "This is an apple",
                "This is an apple",
            ],
            [
                "This is an apple",
                "This is an orange",
            ],
            [
                "This is an apple",
                "This is ",
            ],
            [
                "This is an apple",
                "Station is",
            ],
        ],
        ["A", "B"],
    )

    res = df.with_column("RESULT", col("A").like(col("B")))
    Utils.check_answer(
        res,
        [
            Row("This is an apple", "This is an apple", True),
            Row("This is an apple", "This is an orange", False),
            Row("This is an apple", "This is ", False),
            Row("This is an apple", "Station is", False),
        ],
    )


def test_get_item(session):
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
    get_df = agged.select("ID", col("VALUES").getItem(1).alias("ELEMENT"))
    Utils.check_answer(get_df, [Row(102, None), Row(101, '"dog"')])


def test_isin_after_join(session):
    users = session.create_dataframe(
        [
            {"user_id": 1, "username": "Alice"},
            {"user_id": 2, "username": "Bob"},
            {"user_id": 3, "username": "Charlie"},
        ]
    )

    group_memberships = session.create_dataframe(
        [
            {"group_id": 1, "user_id": 1, "status": "Active"},
            {"group_id": 2, "user_id": 1, "status": "Active"},
            {"group_id": 1, "user_id": 2, "status": "Disabled"},
            {"group_id": 2, "user_id": 2, "status": "Active"},
            {"group_id": 1, "user_id": 3, "status": "Active"},
        ]
    )

    df = users.join(
        group_memberships, users["user_id"] == group_memberships["user_id"]
    ).select(
        users["username"], group_memberships["group_id"], group_memberships["status"]
    )

    Utils.check_answer(
        df,
        [
            Row("Alice", 1, "Active"),
            Row("Alice", 2, "Active"),
            Row("Bob", 1, "Disabled"),
            Row("Bob", 2, "Active"),
            Row("Charlie", 1, "Active"),
        ],
    )
    filtered = df.where(df["status"].isin(["Active"]))
    Utils.check_answer(
        filtered,
        [
            Row("Alice", 1, "Active"),
            Row("Alice", 2, "Active"),
            Row("Bob", 2, "Active"),
            Row("Charlie", 1, "Active"),
        ],
    )
