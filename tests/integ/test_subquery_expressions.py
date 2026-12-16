#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import pytest

from snowflake.snowpark import Row
from snowflake.snowpark.exceptions import SnowparkSQLException
from snowflake.snowpark.functions import col, lit, when
from tests.utils import Utils

pytestmark = [
    pytest.mark.skipif(
        "config.getoption('local_testing_mode', default=False)",
        reason="Subquery expressions are not supported in local testing",
    ),
]

skip_if_ast = pytest.mark.skipif(
    "config.getoption('enable_ast', default=False)",
    reason="DataFrame.scalar() and DataFrame.exists() don't support AST yet",
)


@pytest.fixture(scope="module")
def df(session):
    return session.create_dataframe([[1, "a"], [2, "b"], [3, "c"]], schema=["a", "b"])


@skip_if_ast
def test_scalar_in_select(session, df):
    max_a = df.agg({"a": "max"}).scalar()
    Utils.check_answer(
        df.select("a", max_a.alias("max_a")).sort("a"),
        [Row(1, 3), Row(2, 3), Row(3, 3)],
    )


@skip_if_ast
def test_scalar_in_filter_and_arithmetic(session, df):
    avg_a = df.agg({"a": "avg"}).scalar()
    Utils.check_answer(df.filter(col("a") > avg_a), [Row(3, "c")])
    Utils.check_answer(
        df.filter(col("a") == df.agg({"a": "min"}).scalar() + 1), [Row(2, "b")]
    )


@skip_if_ast
def test_scalar_multiple_rows_fails(session, df):
    with pytest.raises(SnowparkSQLException):
        df.select(df.select("a").scalar()).collect()


@skip_if_ast
def test_exists_in_filter(session, df):
    other = session.create_dataframe([[2]], schema=["b"])
    assert df.filter(other.filter(col("b") > 1).exists()).count() == 3
    assert df.filter(other.filter(col("b") > 5).exists()).count() == 0


@skip_if_ast
def test_not_exists(session, df):
    other = session.create_dataframe([[2]], schema=["b"])
    assert df.filter(~other.filter(col("b") > 5).exists()).count() == 3
    assert df.filter(~other.filter(col("b") > 1).exists()).count() == 0


@skip_if_ast
def test_exists_as_column_and_in_conditions(session, df):
    other = session.create_dataframe([[2]], schema=["b"])
    has_rows = other.exists()
    no_rows = other.filter(col("b") > 5).exists()
    Utils.check_answer(
        df.select("a", has_rows.alias("x"), no_rows.alias("y")).sort("a"),
        [Row(1, True, False), Row(2, True, False), Row(3, True, False)],
    )
    Utils.check_answer(
        df.select("a", when(no_rows, lit("yes")).otherwise(lit("no")).alias("z")).sort(
            "a"
        ),
        [Row(1, "no"), Row(2, "no"), Row(3, "no")],
    )
    Utils.check_answer(
        df.filter(has_rows & (col("a") > 2)),
        [Row(3, "c")],
    )
    Utils.check_answer(
        df.filter(no_rows | (col("a") < 2)),
        [Row(1, "a")],
    )


def test_not_supported_with_ast(session):
    original = session.ast_enabled
    session.ast_enabled = True
    try:
        df = session.create_dataframe([[1]], schema=["a"])
        with pytest.raises(NotImplementedError, match="scalar"):
            df.scalar()
        with pytest.raises(NotImplementedError, match="exists"):
            df.exists()
    finally:
        session.ast_enabled = original
