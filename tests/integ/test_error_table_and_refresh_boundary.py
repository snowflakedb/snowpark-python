#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import pytest

from snowflake.snowpark import Row
from snowflake.snowpark._internal.utils import TempObjectType
from snowflake.snowpark.exceptions import (
    SnowparkInvalidObjectNameException,
    SnowparkSQLException,
)
from tests.utils import Utils

pytestmark = pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="ERROR_TABLE and DYNAMIC_TABLE_REFRESH_BOUNDARY are not supported in Local Testing",
)


@pytest.fixture(scope="module")
def base_table(session):
    name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    session.sql(f"create temp table {name} (id int, v string)").collect()
    session.sql(f"insert into {name} values (1, 'a'), (2, 'b')").collect()
    yield name
    Utils.drop_table(session, name)


def test_error_table(session):
    name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    session.sql(f"create temp table {name} (id int)").collect()
    try:
        # error logging is off by default, so there is no error table yet
        with pytest.raises(SnowparkSQLException, match="Error Table"):
            session.error_table(name).collect()

        session.sql(f"alter table {name} set error_logging = true").collect()
        df = session.error_table(name)
        assert "ERROR_TABLE(" in df.queries["queries"][-1]
        assert df.collect() == []

        # a list of name parts is joined
        parts = [session.get_current_database(), session.get_current_schema(), name]
        assert session.error_table(parts).collect() == []
    finally:
        Utils.drop_table(session, name)


def test_error_table_invalid_name(session):
    with pytest.raises(SnowparkInvalidObjectNameException):
        session.error_table("a b")


def test_dynamic_table_refresh_boundary(session, base_table):
    df = session.dynamic_table_refresh_boundary(base_table).sort("id")
    assert "DYNAMIC_TABLE_REFRESH_BOUNDARY(" in df.queries["queries"][-1]
    Utils.check_answer(df, [Row(1, "a"), Row(2, "b")])


def test_dynamic_table_refresh_boundary_time_travel(session):
    name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    session.sql(f"create temp table {name} (id int) change_tracking = true").collect()
    try:
        job = session.sql(f"insert into {name} values (1)").collect_nowait()
        job.result()
        qid = job.query_id
        session.sql(f"insert into {name} values (2)").collect()

        Utils.check_answer(
            session.dynamic_table_refresh_boundary(
                name, time_travel_mode="at", statement=qid
            ).sort("id"),
            [Row(1)],
        )
        Utils.check_answer(
            session.dynamic_table_refresh_boundary(
                name, time_travel_mode="before", statement=qid
            ),
            [],
        )
        Utils.check_answer(
            session.dynamic_table_refresh_boundary(
                name, changes="default", time_travel_mode="at", statement=qid
            )
            .select("id", "METADATA$ACTION")
            .sort("id"),
            [Row(2, "INSERT")],
        )
    finally:
        Utils.drop_table(session, name)


def test_dynamic_table_refresh_boundary_invalid_args(session, base_table):
    with pytest.raises(ValueError):
        session.dynamic_table_refresh_boundary(base_table, offset=-1)
    with pytest.raises(ValueError):
        session.dynamic_table_refresh_boundary(base_table, changes="default")


def test_dynamic_table_refresh_boundary_in_dynamic_table(session):
    base = Utils.random_name_for_temp_object(TempObjectType.TABLE).strip('"')
    dt = Utils.random_name_for_temp_object(TempObjectType.DYNAMIC_TABLE)
    # dynamic tables cannot depend on temporary objects
    session.sql(f"create or replace table {base} (id int)").collect()
    session.sql(f"insert into {base} values (1), (2)").collect()
    try:
        session.dynamic_table_refresh_boundary(base).create_or_replace_dynamic_table(
            dt,
            warehouse=session.get_current_warehouse(),
            lag="1 hour",
        )
        Utils.check_answer(session.table(dt).sort("id"), [Row(1), Row(2)])
    finally:
        session.sql(f"drop dynamic table if exists {dt}").collect()
        Utils.drop_table(session, base)
