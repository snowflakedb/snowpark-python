#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

from unittest import mock

import numpy as np
import pytest

from snowflake.snowpark._internal.analyzer.expression import Attribute
from snowflake.snowpark._internal.server_connection import ServerConnection
from snowflake.snowpark._internal.utils import TimeTravelConfig
from snowflake.snowpark.dataframe import DataFrame
from snowflake.snowpark.dataframe_stat_functions import DataFrameStatFunctions
from snowflake.snowpark.functions import col
from snowflake.snowpark.session import Session
from snowflake.snowpark.table import Table
from snowflake.snowpark.types import IntegerType


def make_table(**time_travel_kwargs):
    """Build a Table without a connection, just enough for Table.sample's SQL path."""
    table = object.__new__(Table)
    table.table_name = "T"
    table._time_travel_config = TimeTravelConfig.validate_and_normalize_params(
        **time_travel_kwargs
    )
    table._iceberg_changes_config = None
    table._session = mock.MagicMock()
    table._session._conn = mock.MagicMock()
    table._session.reduce_describe_query_enabled = False
    table._plan = mock.MagicMock()
    table._select_statement = None
    return table


def sampled_sql(table, **kwargs):
    table.sample(_emit_ast=False, **kwargs)
    return table._session.sql.call_args.args[0]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"frac": 0.5},
        {"n": 3},
        {"frac": 0.5, "seed": 1},
        {"frac": 0.5, "sampling_method": "ROW"},
        {"frac": 0.5, "sampling_method": "SYSTEM"},
        {"frac": 0.5, "sampling_method": "block"},
    ],
)
@pytest.mark.parametrize(
    "time_travel_kwargs",
    [
        {"changes": "default", "time_travel_mode": "at", "statement": "q1"},
        {"changes": "append_only", "time_travel_mode": "before", "offset": -60},
    ],
)
def test_sample_not_supported_for_changes(time_travel_kwargs, kwargs):
    table = make_table(**time_travel_kwargs)
    with pytest.raises(ValueError, match="not supported for change-tracking reads"):
        table.sample(_emit_ast=False, **kwargs)
    table._session.sql.assert_not_called()


def test_sample_seed_still_allowed_for_plain_time_travel():
    table = make_table(time_travel_mode="at", statement="q1")
    sql = sampled_sql(table, frac=0.5, seed=3)
    assert "AT (STATEMENT => 'q1') SAMPLE" in sql and "SEED (3)" in sql


def test_sample_keeps_iceberg_version_time_travel():
    table = make_table(time_travel_mode="at", version=1234567890)
    assert sampled_sql(table, frac=0.5).startswith(
        "SELECT * FROM T AT (VERSION => 1234567890) SAMPLE  (50.0)"
    )
    sql = sampled_sql(table, n=2, seed=7)
    assert "FROM T AT (VERSION => 1234567890) SAMPLE  (2 ROWS)  SEED (7)" in sql


@pytest.mark.parametrize("arg", ["version_ref", "branch", "version_tag"])
def test_sample_keeps_iceberg_version_ref_time_travel(arg):
    table = make_table(time_travel_mode="at", **{arg: "audit-branch"})
    assert sampled_sql(table, frac=0.5).startswith(
        "SELECT * FROM T AT (VERSION_REF => 'audit-branch') SAMPLE  (50.0)"
    )


@pytest.mark.parametrize(
    "seed, expected",
    [
        (0, 0),
        (7, 7),
        (2147483647, 2147483647),
        (np.int64(7), 7),
        (np.int32(7), 7),
        ("7", 7),
        (" 7 ", 7),
        (1.0, 1),
        (np.float64(3.0), 3),
    ],
)
def test_sample_accepts_integral_seed(seed, expected):
    sql = sampled_sql(make_table(), frac=0.5, seed=seed)
    assert f"SEED ({expected})" in sql


@pytest.mark.parametrize(
    "seed",
    [
        True,
        False,
        1.5,
        "7.0",
        "-1",
        "1.5",
        "",
        "1) WHERE 1=0 --",
        -1,
        -1.0,
        2147483648,
        "2147483648",
        float("nan"),
        float("inf"),
        [1],
        np.float64(1.5),
    ],
)
def test_sample_rejects_invalid_seed(seed):
    table = make_table()
    with pytest.raises(ValueError, match="'seed' must be an integer between"):
        table.sample(frac=0.5, seed=seed, _emit_ast=False)
    table._session.sql.assert_not_called()


@pytest.mark.parametrize(
    "seed",
    [True, 1.5, "7.0", "-1", "1) WHERE 1=0 --", -1, 2147483648],
)
def test_sample_by_rejects_invalid_seed(seed):
    table = make_table()
    with pytest.raises(ValueError, match="'seed' must be an integer between"):
        DataFrameStatFunctions(table).sample_by(
            "c", {1: 0.5}, seed=seed, _emit_ast=False
        )
    table._session.sql.assert_not_called()


def test_sample_by_accepts_string_seed():
    table = make_table()
    table._from_clause_sql = lambda: "T"
    table._plan.df_aliased_col_name_to_real_col_name = {}
    with mock.patch.object(
        DataFrameStatFunctions, "_sample_by_with_union_all"
    ) as union:
        DataFrameStatFunctions(table).sample_by(
            "c", {1: 0.5}, seed=" 7 ", _emit_ast=False
        )
    assert union.called


@pytest.mark.parametrize("seed", ["abc", 1.5, -1, True])
def test_sample_by_ignored_seed_only_warns(seed):
    df = mock.MagicMock(spec=DataFrame)
    df._change_tracking_read.return_value = None
    df._session = mock.MagicMock()
    df._session.conf.get.return_value = False
    stat = DataFrameStatFunctions(df)
    with mock.patch.object(
        DataFrameStatFunctions, "_sample_by_with_union_all"
    ), mock.patch("snowflake.snowpark.dataframe_stat_functions.warning") as warn:
        stat.sample_by("c", {1: 0.5}, seed=seed, _emit_ast=False)
    warn.assert_called_once()


CHANGES_READ = {"changes": "default", "time_travel_mode": "at", "statement": "q1"}


def offline_session(sql_simplifier_enabled):
    """A Session that builds plans without a connection; every describe returns column A."""
    conn = mock.create_autospec(ServerConnection)
    conn._conn = mock.MagicMock()
    conn._thread_safe_session_enabled = True
    conn._telemetry_client = mock.MagicMock()
    conn.get_result_attributes.return_value = [Attribute('"A"', IntegerType())]
    session = Session(conn)
    session._sql_simplifier_enabled = sql_simplifier_enabled
    return session


def test_sample_on_changes_suggests_cache_result():
    table = make_table(**CHANGES_READ)
    with pytest.raises(ValueError, match=r"cached = df\.cache_result\(\)"):
        table.sample(frac=0.5, _emit_ast=False)


@pytest.mark.parametrize("sql_simplifier_enabled", [True, False])
@pytest.mark.parametrize(
    "derive",
    [
        lambda session, df: df,
        lambda session, df: df.select("*"),
        lambda session, df: df.filter(col("A") > 1),
        lambda session, df: df.select("*").select("*"),
        lambda session, df: df.limit(5),
        lambda session, df: df.sort(col("A")),
        lambda session, df: session.table("U").union_all(df),
        lambda session, df: session.table("U").join(df),
    ],
    ids=[
        "table",
        "select",
        "filter",
        "nested_select",
        "limit",
        "sort",
        "union_all",
        "join",
    ],
)
def test_sampling_rejected_on_dataframes_built_on_changes(
    sql_simplifier_enabled, derive
):
    session = offline_session(sql_simplifier_enabled)
    df = derive(session, session.table("T", **CHANGES_READ))
    assert df._change_tracking_read() == "DEFAULT"
    with pytest.raises(
        ValueError,
        match=r"DataFrame\.sample is not supported for change-tracking reads \(changes='default'\)",
    ):
        DataFrame.sample(df, frac=0.5, _emit_ast=False)
    with pytest.raises(
        ValueError,
        match=r"DataFrame\.stat\.sample_by is not supported for change-tracking reads",
    ):
        df.stat.sample_by("A", {1: 0.5}, _emit_ast=False)
    with pytest.raises(ValueError, match="not supported for change-tracking reads"):
        df.stat.sample_by("A", {1: 0.5}, seed=1, _emit_ast=False)


@pytest.mark.parametrize("sql_simplifier_enabled", [True, False])
def test_sampling_rejected_on_changes_read_through_reader_options(
    sql_simplifier_enabled,
):
    session = offline_session(sql_simplifier_enabled)
    df = (
        session.read.option("changes", "append_only")
        .option("time_travel_mode", "at")
        .option("statement", "q1")
        .table("T")
    )
    assert df._change_tracking_read() == "APPEND_ONLY"
    with pytest.raises(ValueError, match=r"\(changes='append_only'\)"):
        DataFrame.sample(df.select("*"), n=3, _emit_ast=False)


@pytest.mark.parametrize("sql_simplifier_enabled", [True, False])
@pytest.mark.parametrize(
    "make",
    [
        lambda session: session.table("U"),
        lambda session: session.table("U", time_travel_mode="at", statement="q1"),
        lambda session: session.table("U").filter(col("A") > 1),
        lambda session: session.table("U").union_all(session.table("V")),
    ],
    ids=["table", "time_travel", "filter", "union_all"],
)
def test_sampling_allowed_without_changes_read(sql_simplifier_enabled, make):
    session = offline_session(sql_simplifier_enabled)
    df = make(session)
    assert df._change_tracking_read() is None
    DataFrame.sample(df, frac=0.5, _emit_ast=False)
