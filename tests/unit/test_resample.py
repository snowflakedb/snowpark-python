#!/usr/bin/env python3
#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import datetime
import re
from decimal import Decimal

import pytest

from snowflake.snowpark import Session
from snowflake.snowpark._internal.resample_utils import increment_by_to_sql
from snowflake.snowpark._internal.utils import AstFlagSource, set_ast_state
from snowflake.snowpark.functions import col


@pytest.fixture
def df(mock_server_connection):
    session = Session(mock_server_connection)
    return session.create_dataframe([[1, 10]], schema=["ts", "v"])


def resample_sql(df, *args, **kwargs):
    # The clauses after RESAMPLE are one per line.
    sql = df.resample(*args, **kwargs)._select_statement.sql_query
    return re.sub(r"\s+", " ", sql[sql.index("RESAMPLE") :])


@pytest.mark.parametrize(
    "value, expected",
    [
        (datetime.timedelta(days=2), "INTERVAL '2 day'"),
        (datetime.timedelta(hours=36), "INTERVAL '36 hour'"),
        (datetime.timedelta(minutes=90), "INTERVAL '90 minute'"),
        (datetime.timedelta(seconds=45), "INTERVAL '45 second'"),
        (datetime.timedelta(days=1, seconds=1), "INTERVAL '86401 second'"),
        ("5 minutes", "INTERVAL '5 minute'"),
        (" 1 QUARTER ", "INTERVAL '1 quarter'"),
        ("2week", "INTERVAL '2 week'"),
        (1, "1"),
        (0.5, "0.5"),
        (Decimal("2.5"), "2.5"),
    ],
)
def test_increment_by_to_sql(value, expected):
    assert increment_by_to_sql(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        datetime.timedelta(0),
        datetime.timedelta(seconds=-1),
        datetime.timedelta(milliseconds=1500),
        "0 seconds",
        "1 day 2 hours",
        "1 millisecond",
        "-1 day",
        "abc",
        "",
        0,
        -1,
        float("nan"),
        float("inf"),
    ],
)
def test_increment_by_invalid_value(value):
    with pytest.raises(ValueError):
        increment_by_to_sql(value)


@pytest.mark.parametrize("value", [True, None, [1], b"1 day"])
def test_increment_by_invalid_type(value):
    with pytest.raises(TypeError):
        increment_by_to_sql(value)


def test_resample_sql(df):
    assert (
        resample_sql(df, "ts", "1 minute")
        == """RESAMPLE( USING "TS" INCREMENT BY INTERVAL '1 minute' )"""
    )
    assert resample_sql(
        df,
        col("ts"),
        10,
        partition_by=["v", col("ts")],
        metadata_columns={"gen": "IS_GENERATED"},
    ) == (
        """RESAMPLE( USING "TS" INCREMENT BY 10 PARTITION BY "V", "TS" """
        """METADATA_COLUMNS IS_GENERATED() AS "GEN" )"""
    )
    assert resample_sql(
        df, "ts", 1, metadata_columns=["is_generated", "bucket_start"]
    ) == (
        """RESAMPLE( USING "TS" INCREMENT BY 1 """
        """METADATA_COLUMNS IS_GENERATED(), BUCKET_START() )"""
    )


def test_resample_argument_errors(df):
    with pytest.raises(ValueError, match="single column"):
        df.resample(["ts", "v"], 1)
    with pytest.raises(ValueError, match="not supported"):
        df.resample("ts", 1, metadata_columns=["first_row"])
    with pytest.raises(ValueError, match="alias"):
        df.resample("ts", 1, metadata_columns={"": "is_generated"})
    with pytest.raises(TypeError, match="metadata_columns"):
        df.resample("ts", 1, metadata_columns="is_generated")


def test_resample_not_supported_with_ast(df):
    set_ast_state(AstFlagSource.TEST, True)
    try:
        with pytest.raises(NotImplementedError, match="resample"):
            df.resample("ts", 1)
    finally:
        set_ast_state(AstFlagSource.TEST, False)
