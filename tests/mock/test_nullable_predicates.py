#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
from collections import Counter

import pytest

from snowflake.snowpark.types import BooleanType, LongType, StructField, StructType


@pytest.mark.parametrize("join_form", ["on", "using"])
@pytest.mark.parametrize(
    "how,expected",
    [
        ("inner", [(1, 2)]),
        ("left", [(0, None), (1, 2)]),
        ("right", [(None, 0), (1, 2)]),
        ("full", [(0, None), (None, 0), (1, 2)]),
    ],
)
def test_equality_join_does_not_match_null_keys(session, join_form, how, expected):
    lhs = session.create_dataframe(
        [(0, None, 1), (1, 1, 1)],
        schema=StructType(
            [StructField(field, LongType()) for field in ("LID", "K1", "K2")]
        ),
    )
    if join_form == "on":
        rhs = session.create_dataframe(
            [(0, None, 1), (2, 1, 1)],
            schema=StructType(
                [StructField(field, LongType()) for field in ("RID", "R1", "R2")]
            ),
        )
        condition = (lhs["K1"] == rhs["R1"]) & (lhs["K2"] == rhs["R2"])
    else:
        rhs = session.create_dataframe(
            [(0, None, 1), (2, 1, 1)],
            schema=StructType(
                [StructField(field, LongType()) for field in ("RID", "K1", "K2")]
            ),
        )
        condition = ["K1", "K2"]
    result = lhs.join(rhs, condition, how=how).select("LID", "RID").collect()
    assert Counter(map(tuple, result)) == Counter(expected)


def test_not_comparison_preserves_unknown(session):
    dataframe = session.create_dataframe(
        [(None,), (-1,), (1,)], schema=StructType([StructField("A", LongType())])
    )
    predicate = dataframe["A"] > 0
    result = dataframe.select("A", predicate.alias("P"), (~predicate).alias("N"))
    assert Counter(map(tuple, result.collect())) == Counter(
        [(None, None, None), (-1, False, True), (1, True, False)]
    )
    assert [row[0] for row in dataframe.filter(~predicate).collect()] == [-1]


def test_nullable_boolean_truth_table(session):
    inputs = [
        (None, None),
        (None, False),
        (None, True),
        (False, None),
        (True, None),
    ]
    dataframe = session.create_dataframe(
        inputs, schema=StructType([StructField(x, BooleanType()) for x in ["A", "B"]])
    )
    a, b = dataframe["A"], dataframe["B"]
    result = dataframe.select(
        "A",
        "B",
        (~a).alias("NOT_A"),
        (a & b).alias("A_AND_B"),
        (a | b).alias("A_OR_B"),
        (a == b).alias("A_EQ_B"),
        (a != b).alias("A_NE_B"),
    )
    assert Counter(map(tuple, result.collect())) == Counter(
        [
            (None, None, None, None, None, None, None),
            (None, False, None, False, None, None, None),
            (None, True, None, None, True, None, None),
            (False, None, True, False, None, None, None),
            (True, None, False, None, True, None, None),
        ]
    )
