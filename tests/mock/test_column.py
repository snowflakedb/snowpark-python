#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import math
from decimal import Decimal

import pytest

from snowflake.snowpark.functions import (
    array_agg,
    col,
    lit,
    when,
)
from snowflake.snowpark.mock._snowflake_data_type import ColumnEmulator, ColumnType
from snowflake.snowpark.mock.exceptions import SnowparkLocalTestingException
from snowflake.snowpark.row import Row
from snowflake.snowpark.types import (
    ByteType,
    DecimalType,
    DoubleType,
    LongType,
    ShortType,
    StructField,
    StructType,
)
from tests.utils import Utils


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


def test_mod_takes_sign_of_dividend_for_integers(session):
    df = session.create_dataframe(
        [[3, 2], [-3, 2], [-7, 3], [7, -3], [-6, 3], [None, 2]],
        schema=StructType([StructField("a", LongType()), StructField("b", LongType())]),
    )
    result = [r[0] for r in df.select(col("a") % col("b")).collect()]
    assert result[:5] == [1, -1, -1, 1, 0]
    assert math.isnan(result[5])


def test_mod_takes_sign_of_dividend_with_literal_operands(session):
    df = session.create_dataframe([[5], [-5]], schema=["a"])
    assert df.select(col("a") % -3, 7 % -col("a"), -7 % col("a")).collect() == [
        Row(2, 2, -2),
        Row(-2, 2, -2),
    ]


def test_mod_takes_sign_of_dividend_for_decimals(session):
    df = session.create_dataframe(
        [[Decimal("-4.5"), Decimal("1.2")], [Decimal("4.5"), Decimal("-1.2")]],
        schema=StructType(
            [StructField("a", DecimalType(2, 1)), StructField("b", DecimalType(2, 1))]
        ),
    )
    assert df.select(col("a") % col("b")).collect() == [
        Row(Decimal("-0.9")),
        Row(Decimal("0.9")),
    ]


def test_mod_takes_sign_of_dividend_for_floats(session):
    df = session.create_dataframe(
        [[-3.5, 2.0], [3.5, -2.0], [float("nan"), 2.0]],
        schema=StructType(
            [StructField("a", DoubleType()), StructField("b", DoubleType())]
        ),
    )
    result = [r[0] for r in df.select(col("a") % col("b")).collect()]
    assert result[:2] == [-1.5, 1.5]
    assert math.isnan(result[2])


def test_mod_by_infinite_divisor_is_nan(session):
    inf = float("inf")
    df = session.create_dataframe(
        [[-5.0, inf], [5.0, inf], [5.0, -inf], [0.0, inf], [inf, 2.0]],
        schema=StructType(
            [StructField("a", DoubleType()), StructField("b", DoubleType())]
        ),
    )
    result = [r[0] for r in df.select(col("a") % col("b")).collect()]
    assert all(math.isnan(v) for v in result)


def test_mod_with_same_sign_operands_is_unchanged(session):
    df = session.create_dataframe([[7, 3], [0, 3], [-7, -3]], schema=["a", "b"])
    assert df.select(col("a") % col("b")).collect() == [Row(1), Row(0), Row(-1)]


@pytest.mark.parametrize(
    "datatype,dividend,divisor,expected",
    [
        (LongType(), [-3, 7], [2, -3], [-1, 1]),
        (DoubleType(), [-7.5, 7.5], [2.0, -2.0], [-1.5, 1.5]),
    ],
)
def test_column_emulator_rmod_computes_other_mod_self(
    datatype, dividend, divisor, expected
):
    left = ColumnEmulator(dividend, sf_type=ColumnType(datatype, False))
    right = ColumnEmulator(divisor, sf_type=ColumnType(datatype, False))
    assert list(right.__rmod__(left)) == expected


def test_decimal_division_out_of_range(session):
    df = session.create_dataframe(
        [[Decimal("123456789012345678901234567890123456.78")]],
        schema=StructType([StructField("a", DecimalType(38, 2))]),
    )
    with pytest.raises(SnowparkLocalTestingException, match="out of range"):
        df.select(col("a") / 2).collect()


@pytest.mark.parametrize("nullable", [False, True])
@pytest.mark.parametrize("datatype", [ByteType, ShortType])
def test_small_integral_types_do_not_overflow_in_expressions(
    session, datatype, nullable
):
    df = session.create_dataframe(
        [[1000, 300], [32767, 2], [-32768, 2]],
        schema=StructType(
            [
                StructField("a", datatype(), nullable),
                StructField("b", datatype(), nullable),
            ]
        ),
    )
    assert df.select(
        col("a") + lit(1), col("a") * col("b"), col("a") > col("b")
    ).collect() == [
        Row(1001, 300000, True),
        Row(32768, 65534, True),
        Row(-32767, -65536, False),
    ]
    assert df.filter(col("a") == 1000).count() == 1


def test_ilike_like_any_all_local_testing():
    from snowflake.snowpark import Session
    from snowflake.snowpark.functions import col
    from snowflake.snowpark.mock._connection import MockServerConnection

    session = Session(MockServerConnection())
    df = session.create_dataframe(
        [["Jane"], ["JANE_x"], ["50% off"], ["50x off"], [None]], schema=["s"]
    )

    def run(c):
        return [r[0] for r in df.select(c).collect()]

    # case insensitivity and NULL subject
    assert run(col("s").ilike("jane%")) == [True, True, False, False, None]
    assert run(col("s").like_any("Jane")) == [True, False, False, False, None]
    # escape makes % and _ literal
    assert run(col("s").ilike("50\\% OFF", escape="\\")) == [
        False,
        False,
        True,
        False,
        None,
    ]
    assert run(col("s").ilike("jane\\_X", escape="\\")) == [
        False,
        True,
        False,
        False,
        None,
    ]
    # ANY / ALL
    assert run(col("s").like_any("Jane", "50%")) == [True, False, True, True, None]
    assert run(col("s").like_all("%e", "J%")) == [True, False, False, False, None]
    assert run(col("s").ilike_any("jane%", "%OFF")) == [True, True, True, True, None]
    # NULL pattern: three-valued logic
    df2 = session.create_dataframe([["a"]], schema=["s"])
    nul = col("s").like_any("b", None)
    assert df2.select(nul).collect()[0][0] is None
    assert df2.select(col("s").like_any("a", None)).collect()[0][0] is True
    assert df2.select(col("s").like_all("b", None)).collect()[0][0] is False
    assert df2.select(col("s").like_all("a", None)).collect()[0][0] is None
    assert df2.select(col("s").ilike(None)).collect()[0][0] is None
    # NOT preserves NULL
    assert run(~col("s").ilike("jane%")) == [False, False, True, True, None]
