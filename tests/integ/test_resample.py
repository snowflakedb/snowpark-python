#!/usr/bin/env python3
#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import datetime

import pytest

from snowflake.snowpark.exceptions import SnowparkSQLException
from snowflake.snowpark.functions import col

pytestmark = [
    pytest.mark.skipif(
        "config.getoption('local_testing_mode', default=False)",
        reason="RESAMPLE is not supported in Local Testing",
    ),
    pytest.mark.skipif(
        "config.getoption('enable_ast', default=False)",
        reason="DataFrame.resample doesn't support AST yet",
    ),
]

T0 = datetime.datetime(2024, 1, 1, 0, 0, 0)


def at(minutes):
    return T0 + datetime.timedelta(minutes=minutes)


@pytest.fixture(params=[True, False], ids=["simplifier_on", "simplifier_off"])
def simplifier(request, session):
    original = session.sql_simplifier_enabled
    session.sql_simplifier_enabled = request.param
    try:
        yield request.param
    finally:
        session.sql_simplifier_enabled = original


@pytest.fixture(scope="module")
def series(session):
    return session.create_dataframe(
        [("a", at(0), 1), ("a", at(3), 4), ("b", at(1), 5)],
        schema=["k", "ts", "v"],
    )


def test_resample_timestamp(series, simplifier):
    rows = series.resample("ts", datetime.timedelta(minutes=1)).sort("ts").collect()
    assert [(r.TS, r.V) for r in rows] == [
        (at(0), 1),
        (at(1), 5),
        (at(2), None),
        (at(3), 4),
    ]


def test_resample_partition_by_and_metadata(series, simplifier):
    rows = (
        series.resample(
            col("ts"),
            "1 minute",
            partition_by="k",
            metadata_columns={"gen": "is_generated", "bucket": "bucket_start"},
        )
        .sort("k", "ts")
        .collect()
    )
    assert [(r.K, r.TS, r.V, r.GEN, r.BUCKET) for r in rows] == [
        ("a", at(0), 1, False, at(0)),
        ("a", at(1), None, True, at(1)),
        ("a", at(2), None, True, at(2)),
        ("a", at(3), 4, False, at(3)),
        ("b", at(1), 5, False, at(1)),
    ]


def test_resample_default_metadata_names(series):
    df = series.resample("ts", "1 minute", metadata_columns=["is_generated"])
    assert df.columns == ["K", "TS", "V", "IS_GENERATED"]
    assert len(df.filter(col("is_generated")).collect()) == 1


def test_resample_numeric(session, simplifier):
    df = session.create_dataframe([(1, "x"), (4, "y")], schema=["i", "s"])
    assert [(r.I, r.S) for r in df.resample("i", 1).sort("i").collect()] == [
        (1, "x"),
        (2, None),
        (3, None),
        (4, "y"),
    ]


def test_resample_date_and_units(session):
    df = session.create_dataframe(
        [(datetime.date(2024, 1, 1),), (datetime.date(2024, 1, 4),)], schema=["d"]
    )
    # DataFrame.count() is not used: the server returns a wrong count over RESAMPLE.
    assert len(df.resample("d", datetime.timedelta(days=1)).collect()) == 4
    assert len(df.resample("d", "1 day").collect()) == 4
    for unit in ("week", "month", "quarter", "year"):
        assert len(df.resample("d", f"1 {unit}").collect()) == 2


def test_resample_after_other_operations(series, simplifier):
    df = (
        series.filter(col("k") == "a")
        .resample("ts", "1 minute")
        .filter(col("v").is_null())
        .select("ts")
        .sort("ts")
    )
    assert [r.TS for r in df.collect()] == [at(1), at(2)]


def test_resample_server_validation(series):
    # The server rejects an interval for a numeric column, and a number for a timestamp column.
    with pytest.raises(SnowparkSQLException, match="INCREMENT BY"):
        series.resample("ts", 1).collect()
    with pytest.raises(SnowparkSQLException, match="INCREMENT BY"):
        series.resample("v", "1 day").collect()
