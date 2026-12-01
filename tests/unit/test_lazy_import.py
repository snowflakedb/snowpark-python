#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import subprocess
import sys
import textwrap
import types

import pytest

from snowflake.snowpark._internal.lazy_import import lazy_class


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
        import snowflake.snowpark.session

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
    from snowflake.snowpark.mock._snowflake_data_type import (
        ColumnEmulator,
        ColumnType,
        TableEmulator,
    )

    assert mock.patch is patch
    assert mock.ColumnEmulator is ColumnEmulator
    assert mock.ColumnType is ColumnType
    assert mock.TableEmulator is TableEmulator
    with pytest.raises(AttributeError):
        mock.does_not_exist


@pytest.fixture
def fake_module(monkeypatch):
    module = types.ModuleType("_snowpark_lazy_import_test_module")

    class Real:
        attr = "value"

        def __init__(self, x) -> None:
            self.x = x

    class Child(Real):
        pass

    module.Real = Real
    module.Child = Child
    monkeypatch.delitem(sys.modules, module.__name__, raising=False)
    return module


def test_lazy_class_checks_do_not_import(fake_module, monkeypatch):
    stand_in = lazy_class(fake_module.__name__, "Real")

    assert not isinstance(object(), stand_in)
    assert not issubclass(int, stand_in)
    assert fake_module.__name__ not in sys.modules
    assert stand_in.__name__ == "Real"


def test_lazy_class_delegates_after_import(fake_module, monkeypatch):
    stand_in = lazy_class(fake_module.__name__, "Real")
    monkeypatch.setitem(sys.modules, fake_module.__name__, fake_module)

    instance = stand_in(42)
    assert type(instance) is fake_module.Real
    assert instance.x == 42
    assert isinstance(instance, stand_in)
    assert isinstance(fake_module.Child(1), stand_in)
    assert isinstance(instance, (int, stand_in))
    assert not isinstance(object(), stand_in)
    assert issubclass(fake_module.Child, stand_in)
    assert stand_in.attr == "value"


def test_lazy_class_call_imports_module(monkeypatch):
    stand_in = lazy_class("fractions", "Fraction")
    monkeypatch.delitem(sys.modules, "fractions", raising=False)

    value = stand_in(1, 2)
    assert "fractions" in sys.modules
    assert isinstance(value, stand_in)


def test_local_testing_session_uses_mock_classes():
    from snowflake.snowpark import Session
    from snowflake.snowpark.mock._connection import MockServerConnection
    from snowflake.snowpark.mock._udf import MockUDFRegistration
    from snowflake.snowpark.session import (
        MockServerConnection as SessionMockServerConnection,
    )

    session = Session.builder.config("local_testing", True).create()
    try:
        assert isinstance(session._conn, MockServerConnection)
        assert isinstance(session._conn, SessionMockServerConnection)
        assert isinstance(session.udf, MockUDFRegistration)
        assert session.create_dataframe([[1, 2]], schema=["a", "b"]).collect()[0].B == 2
    finally:
        session.close()
