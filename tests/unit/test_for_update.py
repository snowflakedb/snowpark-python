#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import pytest

from snowflake.snowpark import Session
from snowflake.snowpark.exceptions import SnowparkDataframeException
from snowflake.snowpark.functions import col, sum as sum_


def _sql(df):
    return df._plan.queries[-1].sql


@pytest.fixture
def table(mock_server_connection):
    session = Session(mock_server_connection)
    session.sql_simplifier_enabled = True
    return session.table("hybrid_t")


@pytest.mark.parametrize(
    "kwargs, suffix",
    [
        ({}, "FOR UPDATE"),
        ({"nowait": True}, "FOR UPDATE NOWAIT"),
        ({"wait": 5}, "FOR UPDATE WAIT 5"),
        ({"wait": 0}, "FOR UPDATE WAIT 0"),
    ],
)
def test_for_update_clause(table, kwargs, suffix):
    df = table.filter(col("id") == 1).sort("v").limit(2)
    sql = _sql(df.for_update(_emit_ast=False, **kwargs))
    assert sql.endswith(f"LIMIT 2\n{suffix}")
    assert sql.count("SELECT") == 1  # not wrapped in a subquery
    assert "FOR UPDATE" not in _sql(df)


def test_for_update_plain_table(table):
    assert _sql(table.for_update(_emit_ast=False)).endswith("FROM hybrid_t\nFOR UPDATE")


def test_for_update_invalid_arguments(table):
    with pytest.raises(ValueError, match="cannot be used together"):
        table.for_update(nowait=True, wait=1, _emit_ast=False)
    for wait in (-1, 1.5, True):
        with pytest.raises(ValueError, match="non-negative"):
            table.for_update(wait=wait, _emit_ast=False)


def test_for_update_ast_not_supported(table):
    with pytest.raises(NotImplementedError):
        table.for_update(_emit_ast=True)


def test_for_update_unsupported_plans(table):
    other = table.select(col("id").alias("id2"))
    unsupported = [
        table.group_by("id").agg(sum_("v")),
        table.distinct(),
        table.join(other, col("id") == col("id2")),
        table.union(table),
        table.select("id").filter(col("id") > 1).select(sum_("id")),
    ]
    for df in unsupported:
        with pytest.raises(SnowparkDataframeException, match="for_update"):
            df.for_update(_emit_ast=False)


def test_transformations_after_for_update_raise(table):
    locked = table.for_update(_emit_ast=False)
    for op in (
        lambda: locked.filter(col("id") == 1),
        lambda: locked.select("id"),
        lambda: locked.select("*"),
        lambda: locked.sort("id"),
        lambda: locked.limit(1),
        lambda: locked.distinct(),
        lambda: locked.union(table),
        lambda: table.union(locked),
        lambda: table.join(locked, "id"),
        lambda: locked.for_update(_emit_ast=False),
        lambda: locked.group_by("id").count(),
        lambda: locked.count(),
    ):
        with pytest.raises(SnowparkDataframeException, match="FOR UPDATE"):
            op()
