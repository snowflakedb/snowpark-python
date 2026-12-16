#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import math
from collections import Counter

import pytest

from snowflake.snowpark.types import DoubleType, LongType, StructField, StructType


@pytest.mark.parametrize(
    "operation,left,right,expected",
    [
        pytest.param("intersect", [(0, 1)], [(1, 0)], [], id="whole-row"),
        pytest.param(
            "intersect",
            [(None, None), (None, None), (0, 0)],
            [(0, 0), (0, 0)],
            [(0, 0)],
            id="intersect-keeps-non-null-rows",
        ),
        pytest.param(
            "intersect",
            [(None, None), (None, 0), (None, 0)],
            [(None, 0)],
            [(None, 0)],
            id="intersect-partial-null",
        ),
        pytest.param(
            "except_",
            [(None, None), (None, None), (0, 0)],
            [],
            [(None, None), (0, 0)],
            id="except-empty-right",
        ),
        pytest.param(
            "except_",
            [(None, None), (None, None), (None, 0), (0, 0)],
            [(None, None), (0, 0)],
            [(None, 0)],
            id="except-removes-matching-rows",
        ),
    ],
)
def test_set_operations_compare_rows_by_position(
    session, operation, left, right, expected
):
    lhs = session.create_dataframe(
        left, StructType([StructField("A", LongType()), StructField("B", LongType())])
    )
    rhs = session.create_dataframe(
        right, StructType([StructField("Y", LongType()), StructField("X", LongType())])
    )

    result = getattr(lhs, operation)(rhs)
    assert result.columns == ["A", "B"]
    assert Counter(map(tuple, result.collect())) == Counter(expected)


def test_intersect_distinguishes_nan_from_null(session):
    schema = StructType([StructField("A", DoubleType())])
    lhs = session.create_dataframe([(None,), (float("nan"),)], schema)
    rhs = session.create_dataframe([(float("nan"),), (float("nan"),)], schema)

    rows = lhs.intersect(rhs).collect()
    assert len(rows) == 1
    assert rows[0][0] is not None
    assert math.isnan(rows[0][0])
    assert [tuple(row) for row in lhs.except_(rhs).collect()] == [(None,)]
