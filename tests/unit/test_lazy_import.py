#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import subprocess
import sys
import textwrap

import pytest

from snowflake.snowpark._internal.lazy_import import MockServerConnection, lazy_class


def _run_in_fresh_interpreter(code: str) -> None:
    result = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code)],
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert result.returncode == 0, result.stderr


def test_import_snowpark_does_not_import_mock():
    _run_in_fresh_interpreter(
        """
        import sys

        import snowflake.snowpark
        import snowflake.snowpark._internal.df_trace
        import snowflake.snowpark.dataframe_analytics_functions
        import snowflake.snowpark.session
        import snowflake.snowpark.table

        loaded = sorted(m for m in sys.modules if m.startswith("snowflake.snowpark.mock"))
        assert not loaded, f"snowflake.snowpark.mock modules imported eagerly: {loaded}"
        """
    )


def test_mock_submodule_import_does_not_import_mock_functions():
    _run_in_fresh_interpreter(
        """
        import sys

        import snowflake.snowpark.mock.exceptions

        assert "snowflake.snowpark.mock._functions" not in sys.modules
        assert "snowflake.snowpark.mock._snowflake_data_type" not in sys.modules
        """
    )


def test_mock_lazy_exports():
    from snowflake.snowpark import mock
    from snowflake.snowpark.mock._functions import patch
    from snowflake.snowpark.mock._snowflake_data_type import TableEmulator

    assert mock.patch is patch
    assert mock.TableEmulator is TableEmulator
    with pytest.raises(AttributeError):
        mock.does_not_exist


def test_lazy_class(monkeypatch):
    monkeypatch.delitem(sys.modules, "fractions", raising=False)
    stand_in = lazy_class("fractions", "Fraction")

    assert not isinstance(object(), stand_in)
    assert "fractions" not in sys.modules
    assert stand_in.__module__ == "fractions"

    value = stand_in(1, 2)
    assert "fractions" in sys.modules
    assert isinstance(value, stand_in)
    assert isinstance(value, (int, stand_in))
    assert not isinstance(object(), stand_in)


def test_mock_server_connection_stand_in():
    from snowflake.snowpark.mock._connection import MockServerConnection as Real

    conn = Real.__new__(Real)
    assert isinstance(conn, MockServerConnection)
    assert not isinstance(object(), MockServerConnection)


def _connector_imports_pandas() -> bool:
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, snowflake.connector; sys.exit('pandas' in sys.modules)",
        ],
        capture_output=True,
        timeout=300,
    )
    return result.returncode != 0


# Every released snowflake-connector-python imports pandas in snowflake.connector.options, so
# this skips in CI today. Remove the skip once CI installs a connector release that includes
# snowflake-eng/snowflake-connector-python#86 (SNOW-4580987).
requires_lazy_connector = pytest.mark.skipif(
    _connector_imports_pandas(),
    reason="The installed snowflake-connector-python imports pandas itself",
)


@requires_lazy_connector
def test_import_snowpark_does_not_import_pandas():
    _run_in_fresh_interpreter(
        """
        import sys

        import snowflake.snowpark
        import snowflake.snowpark.session
        import snowflake.snowpark.types
        import snowflake.snowpark.functions
        from snowflake.snowpark.functions import lit

        lit(1)
        assert "pandas" not in sys.modules, "importing snowflake.snowpark imported pandas"
        """
    )


def test_pandas_types_and_literals_still_work():
    _run_in_fresh_interpreter(
        """
        import numpy as np
        import pandas as pd

        from snowflake.snowpark import types as T
        from snowflake.snowpark._internal import type_utils as tu
        from snowflake.snowpark.types import PandasDataFrame, PandasSeries

        assert issubclass(PandasSeries, pd.Series)
        assert issubclass(PandasDataFrame, pd.DataFrame)
        assert tu.python_type_to_snow_type(PandasSeries[int])[0] == T.PandasSeriesType(T.LongType())
        assert tu.python_type_to_snow_type(pd.Series)[0] == T.PandasSeriesType(None)
        # The numpy and pandas entries are added on the first lookup miss; they must match
        # the eagerly built mapping of earlier releases.
        assert tu.infer_type(np.float64(1.5)) == T.DecimalType(38, 18)
        assert tu.infer_type(pd.NaT) == T.TimestampType()
        assert tu.python_type_to_snow_type(np.float64)[0] == T.DecimalType(38, 0)
        assert tu.python_type_to_snow_type(type(pd.NaT))[0] == T.TimestampType()
        assert tu.PYTHON_TO_SNOW_TYPE_MAPPINGS[np.float64] is T.DecimalType
        assert tu.PYTHON_TO_SNOW_TYPE_MAPPINGS[type(pd.NaT)] is T.TimestampType
        assert isinstance(pd.NaT, tu.VALID_PYTHON_TYPES_FOR_LITERAL_VALUE)
        """
    )


def test_star_import_includes_pandas_types():
    _run_in_fresh_interpreter(
        """
        import pandas as pd

        import snowflake.snowpark.types as T
        from snowflake.snowpark.types import *

        assert issubclass(PandasSeries, pd.Series)
        assert issubclass(PandasDataFrame, pd.DataFrame)
        PandasSeries[int]
        assert StructType is T.StructType
        assert "PandasSeries" in dir(T)
        assert "PandasDataFrame" in dir(T)
        """
    )


def test_pandas_types_defined_once_across_threads():
    _run_in_fresh_interpreter(
        """
        import threading

        import snowflake.snowpark.types as T

        results = []
        barrier = threading.Barrier(8)

        def worker():
            barrier.wait()
            results.append((T.PandasSeries, T.PandasDataFrame))

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert len(results) == 8
        assert len({id(series) for series, _ in results}) == 1
        assert len({id(frame) for _, frame in results}) == 1
        """
    )
