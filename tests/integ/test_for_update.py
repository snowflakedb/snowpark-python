#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import pytest

from snowflake.connector.errors import ProgrammingError
from snowflake.snowpark import Row, Session
from snowflake.snowpark.exceptions import (
    SnowparkDataframeException,
    SnowparkSQLException,
)
from snowflake.snowpark.functions import col
from tests.utils import Utils

pytestmark = [
    pytest.mark.skipif(
        "config.getoption('local_testing_mode', default=False)",
        reason="FOR UPDATE and transactions are not supported by local testing.",
        run=False,
    ),
]

skip_if_ast = pytest.mark.skipif(
    "config.getoption('enable_ast', default=False)",
    reason="for_update() doesn't support AST yet",
)


def test_for_update_ast_not_supported(session):
    # not skipped under --enable_ast
    original = session.ast_enabled
    try:
        session.ast_enabled = True
        with pytest.raises(NotImplementedError, match="AST"):
            session.create_dataframe([1]).for_update()
    finally:
        session.ast_enabled = original


@pytest.fixture(scope="module")
def hybrid_table(session):
    name = Utils.random_table_name()
    try:
        session.sql(
            f"create or replace hybrid table {name} (id int primary key, v int)"
        ).collect()
    except (ProgrammingError, SnowparkSQLException):
        pytest.skip("hybrid tables are not available on this account")
    session.sql(f"insert into {name} values (1, 10), (2, 20), (3, 30)").collect()
    yield name
    Utils.drop_table(session, name)


@pytest.fixture
def transaction(session):
    session.begin_transaction()
    yield
    session.rollback()


@skip_if_ast
def test_for_update_collect(session, hybrid_table, transaction):
    df = session.table(hybrid_table).filter(col("id") <= 2).sort("id")
    for kwargs in ({}, {"nowait": True}, {"wait": 2}):
        Utils.check_answer(
            df.for_update(**kwargs), [Row(1, 10), Row(2, 20)], sort=False
        )
    Utils.check_answer(
        session.table(hybrid_table).filter(col("id") == 3).select("v").for_update(),
        [Row(30)],
    )
    assert df.limit(1).for_update().to_pandas().shape == (1, 2)


@skip_if_ast
def test_for_update_requires_transaction(session, hybrid_table):
    with pytest.raises(SnowparkSQLException, match="implicit transaction"):
        session.table(hybrid_table).for_update().collect()


@skip_if_ast
def test_for_update_lock_contention(session, db_parameters, hybrid_table):
    locked = session.table(hybrid_table).filter(col("id") == 1)
    other = Session.builder.configs(db_parameters).create()
    try:
        session.begin_transaction()
        locked.for_update().collect()
        other.begin_transaction()
        other_df = other.table(hybrid_table).filter(col("id") == 1)
        with pytest.raises(SnowparkSQLException):
            other_df.for_update(nowait=True).collect()
        with pytest.raises(SnowparkSQLException):
            other_df.for_update(wait=1).collect()
        # rows that are not locked are available
        Utils.check_answer(
            other.table(hybrid_table).filter(col("id") == 2).for_update(nowait=True),
            [Row(2, 20)],
        )
        session.commit()
        Utils.check_answer(other_df.for_update(nowait=True), [Row(1, 10)])
        other.commit()
    finally:
        session.rollback()
        other.close()


@skip_if_ast
def test_for_update_unsupported_plans(session, hybrid_table):
    t = session.table(hybrid_table)
    with pytest.raises(SnowparkDataframeException):
        t.group_by("id").count().for_update()
    with pytest.raises(SnowparkDataframeException):
        t.distinct().for_update()
    with pytest.raises(SnowparkDataframeException):
        t.union(t).for_update()
    with pytest.raises(SnowparkDataframeException):
        t.select(col("id").alias("a")).join(t, col("a") == col("id")).for_update()
    locked = t.for_update()
    for op in (
        lambda: locked.filter(col("id") == 1),
        lambda: locked.select("id"),
        lambda: locked.drop("v"),
        lambda: locked.limit(1),
        lambda: locked.show(),
        lambda: locked.count(),
        lambda: locked.cache_result(),
        lambda: locked.join(t, "id"),
        lambda: locked.write.save_as_table("should_not_exist"),
    ):
        with pytest.raises(SnowparkDataframeException):
            op()
