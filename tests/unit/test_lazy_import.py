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
        import snowflake.snowpark._internal.debug_config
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
