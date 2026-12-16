#!/usr/bin/env python3
#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import re

import pytest

from snowflake.snowpark import Session
from snowflake.snowpark._internal.utils import AstFlagSource, set_ast_state
from snowflake.snowpark.functions import (
    col,
    connect_by_root,
    level,
    prior,
    sys_connect_by_path,
)


@pytest.fixture
def df(mock_server_connection):
    session = Session(mock_server_connection)
    return session.create_dataframe([[1, None]], schema=["id", "parent_id"])


def cb_sql(df, **kwargs):
    result = df.connect_by(**kwargs)
    sql = re.sub(r"\s+", " ", result._select_statement.sql_query)
    return sql


def test_connect_by_sql(df):
    sql = cb_sql(
        df,
        condition=prior(col("id")) == col("parent_id"),
        start_with=col("id") == 1,
    )
    assert sql.endswith(
        'START WITH ("ID" = 1 :: INT) CONNECT BY (PRIOR "ID" = "PARENT_ID")'
    )


def test_connect_by_without_start_with(df):
    sql = cb_sql(df, condition=col("parent_id") == prior(col("id")))
    assert "START WITH" not in sql
    assert sql.endswith('CONNECT BY ("PARENT_ID" = PRIOR "ID")')


def test_connect_by_extra_columns(df):
    result = df.connect_by(
        prior("id") == col("parent_id"),
        extra_columns={
            "lvl": level(),
            "root": connect_by_root("id"),
            "path": sys_connect_by_path("id", "/"),
        },
    )
    sql = result._select_statement.sql_query
    assert (
        'SELECT  * , LEVEL AS "LVL", CONNECT_BY_ROOT "ID" AS "ROOT", '
        'SYS_CONNECT_BY_PATH("ID", \'/\') AS "PATH" FROM'
    ) in sql


@pytest.mark.parametrize(
    "kwargs, error",
    [
        ({"condition": "id"}, TypeError),
        ({"condition": col("id") == 1, "start_with": "id"}, TypeError),
        ({"condition": col("id") == 1, "extra_columns": ["a"]}, TypeError),
        ({"condition": col("id") == 1, "extra_columns": {"": level()}}, ValueError),
        ({"condition": col("id") == 1, "extra_columns": {"a": "level"}}, TypeError),
    ],
)
def test_connect_by_invalid_arguments(df, kwargs, error):
    with pytest.raises(error):
        df.connect_by(**kwargs)


def test_not_supported_with_ast_enabled(mock_server_connection):
    session = Session(mock_server_connection)
    df = session.create_dataframe([[1, None]], schema=["id", "parent_id"])
    condition = prior(col("id")) == col("parent_id")
    set_ast_state(AstFlagSource.TEST, True)
    try:
        with pytest.raises(NotImplementedError, match="AST"):
            df.connect_by(condition)
    finally:
        set_ast_state(AstFlagSource.TEST, False)
    assert df.connect_by(condition) is not None
