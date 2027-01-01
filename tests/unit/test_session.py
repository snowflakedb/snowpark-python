#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import gc
import importlib.abc
import json
import logging
import os
import sys
import types
import weakref
from types import SimpleNamespace
from typing import Optional
from unittest import mock
from unittest.mock import MagicMock

import pytest

import snowflake.snowpark.session
from snowflake.connector import ProgrammingError, SnowflakeConnection
from snowflake.connector.cursor import ResultMetadata
from snowflake.snowpark.version import VERSION as snowpark_version

try:
    import pandas

    is_pandas_available = True
except ImportError:
    is_pandas_available = False

from snowflake.snowpark import DataFrame, Row, Session
from snowflake.snowpark._internal.server_connection import ServerConnection
from snowflake.snowpark._internal.utils import parse_table_name
from snowflake.snowpark.exceptions import (
    SnowparkInvalidObjectNameException,
    SnowparkSessionException,
    SnowparkSQLException,
)
from snowflake.snowpark.session import _PYTHON_SNOWPARK_USE_SCOPED_TEMP_OBJECTS_STRING
from snowflake.snowpark.context import (
    _ANACONDA_SHARED_REPOSITORY,
    _DEFAULT_ARTIFACT_REPOSITORY,
)
from snowflake.snowpark.types import StructField, StructType


def test_aliases():
    assert Session.createDataFrame == Session.create_dataframe


@pytest.mark.parametrize(
    "account, role,database,schema,warehouse",
    [("ACCOUNT", "ADMIN", "DB", "SCHEMA", "WH"), (None, None, None, None, None)],
)
def test_str(account, role, database, schema, warehouse):
    mock_sf_connection = mock.create_autospec(
        SnowflakeConnection,
        account=account,
        role=role,
        database=database,
        schema=schema,
        warehouse=warehouse,
        _telemetry=None,
        _session_parameters={},
    )
    mock_sf_connection.is_closed.return_value = False
    mock_server_connection = ServerConnection({}, mock_sf_connection)

    def quoted(s):
        return f'"{s}"' if s else s

    assert (
        str(Session(mock_server_connection))
        == f"<snowflake.snowpark.session.Session: account={quoted(account)}, role={quoted(role)}, database={quoted(database)}, schema={quoted(schema)}, warehouse={quoted(warehouse)}>"
    )


def test_get_active_session_when_no_active_sessions():
    assert Session.get_active_session() is None
    assert Session.getActiveSession() is None


def test_used_scoped_temp_object():
    fake_connection = mock.create_autospec(ServerConnection)
    fake_connection._conn = mock.Mock()
    fake_connection._thread_safe_session_enabled = True

    fake_connection._get_client_side_session_parameter = (
        lambda x, y: ServerConnection._get_client_side_session_parameter(
            fake_connection, x, y
        )
    )

    # by default module level config is on
    fake_connection._conn._session_parameters = None
    assert Session(fake_connection)._use_scoped_temp_objects is True

    fake_connection._conn._session_parameters = {}
    assert Session(fake_connection)._use_scoped_temp_objects is True

    fake_connection._conn._session_parameters = {
        _PYTHON_SNOWPARK_USE_SCOPED_TEMP_OBJECTS_STRING: True
    }
    assert Session(fake_connection)._use_scoped_temp_objects is True

    fake_connection._conn._session_parameters = {
        _PYTHON_SNOWPARK_USE_SCOPED_TEMP_OBJECTS_STRING: False
    }
    assert Session(fake_connection)._use_scoped_temp_objects is False

    # turn off module level config
    snowflake.snowpark.session._use_scoped_temp_objects = False

    fake_connection._conn._session_parameters = {}
    assert Session(fake_connection)._use_scoped_temp_objects is False

    fake_connection._conn._session_parameters = {
        _PYTHON_SNOWPARK_USE_SCOPED_TEMP_OBJECTS_STRING: True
    }
    assert Session(fake_connection)._use_scoped_temp_objects is False

    fake_connection._conn._session_parameters = {
        _PYTHON_SNOWPARK_USE_SCOPED_TEMP_OBJECTS_STRING: False
    }
    assert Session(fake_connection)._use_scoped_temp_objects is False


def test_close_exception():
    fake_connection = mock.create_autospec(ServerConnection)
    fake_connection._conn = mock.Mock()
    fake_connection._thread_safe_session_enabled = True
    fake_connection._telemetry_client = mock.Mock()
    fake_connection.is_closed = MagicMock(return_value=False)
    exception_msg = "Mock exception for session.cancel_all"
    fake_connection.run_query = MagicMock(side_effect=Exception(exception_msg))
    with pytest.raises(
        SnowparkSessionException,
        match=f"Failed to close this session. The error is: {exception_msg}",
    ):
        session = Session(fake_connection)
        session.close()


def test_close_session_in_stored_procedure_no_op(closed_mock_server_connection):
    session = Session(closed_mock_server_connection)
    with mock.patch.object(
        snowflake.snowpark.session, "is_in_stored_procedure"
    ) as mock_fn, mock.patch.object(
        session._conn, "close"
    ) as mock_close, mock.patch.object(
        session, "cancel_all"
    ) as mock_cancel_all, mock.patch.object(
        snowflake.snowpark.session, "_remove_session"
    ) as mock_remove:
        mock_fn.return_value = True
        session.close()
        mock_cancel_all.assert_not_called()
        mock_close.assert_not_called()
        mock_remove.assert_not_called()


@pytest.mark.parametrize(
    "warning_level, expected",
    [(logging.WARNING, True), (logging.INFO, True), (logging.ERROR, False)],
)
def test_close_session_in_stored_procedure_log_level(
    caplog, closed_mock_server_connection, warning_level, expected
):
    caplog.clear()
    caplog.set_level(warning_level)
    session = Session(closed_mock_server_connection)
    with mock.patch.object(
        snowflake.snowpark.session, "is_in_stored_procedure"
    ) as mock_fn:
        mock_fn.return_value = True
        session.close()
    result = "Closing a session in a stored procedure is a no-op." in caplog.text
    assert result == expected


def test_resolve_import_path_ignore_import_path(
    tmp_path_factory, mock_server_connection
):
    session = Session(mock_server_connection)

    tmp_path = tmp_path_factory.mktemp("session_test")
    a_temp_file = tmp_path / "file.txt"
    a_temp_file.write_text("any text is good")
    try:
        # import_path is ignored because file is not a .py file
        abs_path, _, leading_path = session._resolve_import_path(
            str(a_temp_file), import_path="a.b"
        )
        assert abs_path == str(a_temp_file)
        assert leading_path is None
    finally:
        os.remove(a_temp_file)


@pytest.mark.parametrize("has_current_database", (True, False))
def test_resolve_package_current_database(has_current_database):
    def mock_get_current_parameter(param: str, quoted: bool = True) -> Optional[str]:
        return "db" if has_current_database else None

    def mock_get_information_schema_packages(table_name: str, _emit_ast: bool = True):
        if has_current_database:
            assert table_name == "information_schema.packages"
        else:
            assert table_name == "snowflake.information_schema.packages"

        result = MagicMock()
        result.filter().group_by().agg()._internal_collect_with_tag.return_value = [
            ("random_package_name", json.dumps(["1.0.0"]))
        ]
        return result

    fake_connection = mock.create_autospec(ServerConnection)
    fake_connection._thread_safe_session_enabled = True
    fake_connection._conn = mock.Mock()
    fake_connection._get_current_parameter = mock_get_current_parameter
    session = Session(fake_connection)
    session.table = MagicMock(name="session.table")
    session.table.side_effect = mock_get_information_schema_packages

    session._resolve_packages(
        ["random_package_name"],
        artifact_repository=_ANACONDA_SHARED_REPOSITORY,
        existing_packages_dict={},
        validate_package=True,
        include_pandas=False,
    )


def test_resolve_package_terms_not_accepted(mock_server_connection):
    session = Session(mock_server_connection)

    def get_information_schema_packages(table_name: str, _emit_ast: bool = True):
        if table_name == "information_schema.packages":
            result = MagicMock()
            result.filter().group_by().agg()._internal_collect_with_tag.return_value = (
                []
            )
            return result

    def run_query(sql: str):
        if sql == "select system$are_anaconda_terms_acknowledged()":
            return [[False]]

    session.table = MagicMock(name="session.table")
    session.table.side_effect = get_information_schema_packages
    session._run_query = MagicMock(name="session._run_query")
    session._run_query.side_effect = run_query
    with pytest.raises(
        RuntimeError,
        match="Cannot add package random_package_name because Anaconda terms must be accepted by ORGADMIN to use "
        "Anaconda 3rd party packages. Please follow the instructions at "
        "https://docs.snowflake.com/en/developer-guide/udf/python/udf-python-packages.html"
        "#using-third-party-packages-from-anaconda.",
    ):
        session._resolve_packages(
            ["random_package_name"],
            artifact_repository=_ANACONDA_SHARED_REPOSITORY,
            existing_packages_dict={},
            validate_package=True,
            include_pandas=False,
        )


def test_resolve_packages_side_effect(mock_server_connection):
    """Python stored procedure depends on this behavior to add packages to the session."""

    def mock_get_information_schema_packages(table_name: str, _emit_ast: bool = True):
        result = MagicMock()
        result.filter().group_by().agg()._internal_collect_with_tag.return_value = [
            ("random_package_name", json.dumps(["1.0.0"]))
        ]
        return result

    session = Session(mock_server_connection)
    session.table = MagicMock(name="session.table")
    session.table.side_effect = mock_get_information_schema_packages

    existing_packages = {}

    resolved_packages = session._resolve_packages(
        ["random_package_name"],
        artifact_repository=_ANACONDA_SHARED_REPOSITORY,
        existing_packages_dict=existing_packages,
        validate_package=True,
        include_pandas=False,
    )

    assert (
        len(resolved_packages) == 2
    ), resolved_packages  # random_package_name and cloudpickle
    assert len(existing_packages) == 1, existing_packages


def test_resolve_packages_suppresses_internal_warning(mock_server_connection, caplog):
    session = Session(mock_server_connection)

    def mock_get_information_schema_packages(table_name: str, _emit_ast: bool = True):
        result = MagicMock()
        result.filter().group_by().agg()._internal_collect_with_tag.return_value = [
            ("snowflake-snowpark-python", json.dumps(["1.0.0"]))
        ]
        return result

    caplog.clear()
    with mock.patch.object(
        session, "table", side_effect=mock_get_information_schema_packages
    ), mock.patch("importlib.metadata.version", return_value="0.0.1"), mock.patch(
        "snowflake.snowpark.session._logger"
    ) as mock_logger, caplog.at_level(
        logging.WARNING
    ):
        session._resolve_packages(
            ["snowflake-snowpark-python"],
            artifact_repository=_ANACONDA_SHARED_REPOSITORY,
            existing_packages_dict={},
            validate_package=True,
            include_pandas=False,
            _suppress_local_package_warnings=True,
        )

    mock_logger.warning.assert_not_called()
    assert caplog.text == ""


def test_resolve_packages_non_conda_artifact_repository(mock_server_connection):
    session = Session(mock_server_connection)

    existing_packages = {}

    def assert_packages(packages):
        assert sorted(packages) == [
            "cloudpickle==1.0.0",
            "snowflake-snowpark-python==1.0.0",
        ]
        assert existing_packages == {
            "snowflake-snowpark-python": "snowflake-snowpark-python==1.0.0",
            "cloudpickle": "cloudpickle==1.0.0",
        }

    packages = session._resolve_packages(
        ["snowflake-snowpark-python==1.0.0", "cloudpickle==1.0.0"],
        artifact_repository="snowflake.snowpark.pypi_shared_repository",
        existing_packages_dict=existing_packages,
    )

    assert_packages(packages)

    packages = session._resolve_packages(
        [],
        artifact_repository="snowflake.snowpark.pypi_shared_repository",
        existing_packages_dict=existing_packages,
    )

    assert_packages(packages)


def test_resolve_packages_optional_artifact_repository(mock_server_connection):
    session = Session(mock_server_connection)
    session._get_default_artifact_repository = MagicMock(
        return_value="test_artifact_repo"
    )
    session._artifact_repository_packages = {
        "test_artifact_repo": {
            "numpy": "numpy==1.0.0",
        }
    }
    result = session._resolve_packages(
        ["snowflake-snowpark-python==1.0.0", "cloudpickle==1.0.0"],
    )
    assert sorted(result) == [
        "cloudpickle==1.0.0",
        "numpy==1.0.0",
        "snowflake-snowpark-python==1.0.0",
    ]


@pytest.mark.skipif(not is_pandas_available, reason="requires pandas for write_pandas")
def test_write_pandas_wrong_table_type(mock_server_connection):
    session = Session(mock_server_connection)
    with pytest.raises(ValueError, match="Unsupported table type."):
        session.write_pandas(
            mock.create_autospec(pandas.DataFrame), table_name="t", table_type="aaa"
        )


@pytest.mark.skipif(not is_pandas_available, reason="requires pandas for write_pandas")
def test_write_pandas_with_unimportable_modin(mock_server_connection, monkeypatch):
    # modin 0.37 is installable next to pandas 3.0 but raises AttributeError on import.
    class UnimportableModin(importlib.abc.MetaPathFinder):
        def find_spec(self, name, path, target=None):
            if name.split(".")[0] == "modin":
                raise AttributeError("module 'pandas' has no attribute 'read_gbq'")

    for name in [m for m in sys.modules if m.split(".")[0] == "modin"]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setattr(sys, "meta_path", [UnimportableModin(), *sys.meta_path])

    session = Session(mock_server_connection)
    with mock.patch(
        "snowflake.snowpark.session.write_pandas", return_value=(True, 1, 1, [])
    ) as write_pandas:
        session.write_pandas(pandas.DataFrame({"A": [1]}), table_name="t")
    write_pandas.assert_called_once()
    assert "modin" not in sys.modules


def test_write_pandas_snowpark_pandas_object(mock_server_connection, monkeypatch):
    modin_pandas = types.ModuleType("modin.pandas")
    modin_pandas.DataFrame = type("DataFrame", (), {"columns": ["A"]})
    modin_pandas.Series = type("Series", (), {})
    monkeypatch.setitem(sys.modules, "modin.pandas", modin_pandas)

    session = Session(mock_server_connection)
    with mock.patch.object(
        session, "_write_modin_pandas_helper"
    ) as modin_helper, mock.patch(
        "snowflake.snowpark.session.write_pandas"
    ) as write_pandas:
        session.write_pandas(modin_pandas.DataFrame(), table_name="t")
    modin_helper.assert_called_once()
    write_pandas.assert_not_called()


def test_create_dataframe_empty_schema(mock_server_connection):
    session = Session(mock_server_connection)
    with pytest.raises(
        ValueError,
        match="The provided schema or inferred schema cannot be None or empty",
    ):
        session.create_dataframe([[1]], schema=StructType([]))


def test_create_dataframe_wrong_type(mock_server_connection):
    session = Session(mock_server_connection)
    with pytest.raises(
        TypeError, match=r"Cannot cast <class 'int'>\(1\) to <class 'str'>."
    ):
        session.create_dataframe([[1]], schema=StructType([StructField("a", str)]))


def test_table_exists_invalid_table_name(mock_server_connection):
    session = Session(mock_server_connection)
    with pytest.raises(
        SnowparkInvalidObjectNameException,
        match="The object name 'a.b.c.d' is invalid.",
    ):
        session._table_exists(["a", "b", "c", "d"])


def test_explain_query_error(mock_server_connection):
    session = Session(mock_server_connection)
    session._run_query = MagicMock()
    session._run_query.side_effect = ProgrammingError("Can't explain.")
    assert session._explain_query("select 1") is None


def test_parse_table_name():
    # test no double quotes
    assert parse_table_name("a") == ["a"]
    assert parse_table_name("a.b") == ["a", "b"]
    assert parse_table_name("a.b.c") == ["a", "b", "c"]
    assert parse_table_name("_12$opOW") == ["_12$opOW"]
    assert parse_table_name("qwE123.z$xC") == ["qwE123", "z$xC"]
    assert parse_table_name("Wo_89$.d9$dC.z_1Z$") == ["Wo_89$", "d9$dC", "z_1Z$"]

    # test double quotes
    assert parse_table_name('"a"') == ['"a"']
    assert parse_table_name('"a.b"') == ['"a.b"']
    assert parse_table_name('"a..b"') == ['"a..b"']
    assert parse_table_name('"a.b".b.c') == ['"a.b"', "b", "c"]
    assert parse_table_name('"a.b"."b.c"') == ['"a.b"', '"b.c"']
    assert parse_table_name('"a.b"."b".c') == ['"a.b"', '"b"', "c"]
    assert parse_table_name('"a.b"."b.b"."c.c"') == ['"a.b"', '"b.b"', '"c.c"']

    assert parse_table_name('"@#$!23XM"') == ['"@#$!23XM"']
    assert parse_table_name('"@#$!23XM._!Mcs"') == ['"@#$!23XM._!Mcs"']
    assert parse_table_name('"@#$!23XM.._!Mcs"') == ['"@#$!23XM.._!Mcs"']
    assert parse_table_name('"@#$!23XM._!Mcs".qwE123.z$xC') == [
        '"@#$!23XM._!Mcs"',
        "qwE123",
        "z$xC",
    ]
    assert parse_table_name('"@#$!23XM._!Mcs".".39Qw$5.c"') == [
        '"@#$!23XM._!Mcs"',
        '".39Qw$5.c"',
    ]
    assert parse_table_name('"@#$!23XM._!Mcs".".39Qw$5.c".z$xC') == [
        '"@#$!23XM._!Mcs"',
        '".39Qw$5.c"',
        "z$xC",
    ]
    assert parse_table_name('"@#$!23XM._!Mcs".".39Qw$5.c"."2^.z$xC"') == [
        '"@#$!23XM._!Mcs"',
        '".39Qw$5.c"',
        '"2^.z$xC"',
    ]

    # test escape double quotes
    assert parse_table_name('"""a.""b"."b.c"') == ['"""a.""b"', '"b.c"']
    assert parse_table_name('"""a.""b"."b.c".d') == ['"""a.""b"', '"b.c"', "d"]
    assert parse_table_name('"""a.""b"."b.c"."d"""""') == [
        '"""a.""b"',
        '"b.c"',
        '"d"""""',
    ]
    assert parse_table_name('"""@#$!23XM._!Mcs""b.39Qw$5.c"."2^.z$xC""%cx_.z"') == [
        '"""@#$!23XM._!Mcs""b.39Qw$5.c"',
        '"2^.z$xC""%cx_.z"',
    ]
    assert parse_table_name(
        '"""@#$!23XM._!Mcs""b.39Qw$5.c"."2^.z$xC""%cx_.z".z$xC'
    ) == ['"""@#$!23XM._!Mcs""b.39Qw$5.c"', '"2^.z$xC""%cx_.z"', "z$xC"]
    assert parse_table_name(
        '"""@#$!23XM._!Mcs""b.39Qw$5.c"."2^.z$xC""%cx_.z"."_12$D""""""d"""""'
    ) == [
        '"""@#$!23XM._!Mcs""b.39Qw$5.c"',
        '"2^.z$xC""%cx_.z"',
        '"_12$D""""""d"""""',
    ]

    # test no identifier for schema
    assert parse_table_name("a..b") == ["a", "", "b"]
    assert parse_table_name('"a.b"..b') == ['"a.b"', "", "b"]
    assert parse_table_name('"a.b".."b.b"') == ['"a.b"', "", '"b.b"']

    assert parse_table_name("d9$dC..z$xC") == ["d9$dC", "", "z$xC"]
    assert parse_table_name('"""@#$!23XM._!Mcs""b.39Qw$5.c"..z$xC') == [
        '"""@#$!23XM._!Mcs""b.39Qw$5.c"',
        "",
        "z$xC",
    ]
    assert parse_table_name('"""@#$!23XM._!Mcs""b.39Qw$5.c".."_12$D""""""d"""""') == [
        '"""@#$!23XM._!Mcs""b.39Qw$5.c"',
        "",
        '"_12$D""""""d"""""',
    ]

    # negative cases
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name("12~3")  # ~ unsupported in unquoted id
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name("123")  # can not start with num in unquoted id
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name("$dab")  # can not start with $ in unquoted id
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name("")  # empty not allowed in unquoted id
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name("   ")  # space not allowed in unquoted id
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name("a...b")  # unsupported semantic
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name("a.b.")  # unsupported semantic
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name(".b.")  # unsupported semantic
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name("a.b.c.d")  # 4 unquoted ids
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name('"a"."b"."c"."d"')  # 4 quoted ids
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name('"abc"abc')  # id after ending quotes
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name('"abc""abc')  # no ending quotes
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name('&*%."abc"')  # unsupported chars in unquoted ids
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name('"abc"."abc')  # missing double quotes in the end
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name('"abc".!123~#')  # unsupported chars in unquoted ids
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name('*&^."abc".abc')  # unsupported chars in unquoted ids
    with pytest.raises(SnowparkInvalidObjectNameException):
        assert parse_table_name('."abc".')  # unsupported semantic


def test_session_id():
    fake_server_connection = mock.create_autospec(ServerConnection)
    fake_server_connection._thread_safe_session_enabled = True
    fake_server_connection.get_session_id = mock.Mock(return_value=123456)
    session = Session(fake_server_connection)

    assert session.session_id == 123456


def test_session_close_atexit():
    mocked_session = Session(
        ServerConnection(
            {"": ""},
            mock.Mock(
                spec=SnowflakeConnection,
                _telemetry=mock.Mock(),
                _session_parameters=mock.Mock(),
                is_closed=mock.Mock(return_value=False),
                expired=False,
            ),
        ),
    )

    with mock.patch(
        "snowflake.snowpark.session._active_sessions",
        {mocked_session},
    ):
        with mock.patch.object(snowflake.snowpark.session.Session, "close") as m:
            # _close_at_exit will be called when the interpreter is shutting down
            mocked_session._close_at_exit()
            m.assert_called_once()


def test_closed_session_is_garbage_collected():
    session = Session(
        ServerConnection(
            {"": ""},
            mock.Mock(
                spec=SnowflakeConnection,
                _telemetry=mock.Mock(),
                _session_parameters=mock.Mock(),
                is_closed=mock.Mock(return_value=False),
                expired=False,
            ),
        ),
    )
    session.close()
    session_ref = weakref.ref(session)
    del session
    gc.collect()
    assert session_ref() is None


def test_connection():
    fake_snowflake_connection = mock.create_autospec(SnowflakeConnection)
    fake_snowflake_connection._telemetry = mock.Mock()
    fake_snowflake_connection._session_parameters = mock.Mock()
    fake_snowflake_connection.is_closed = mock.Mock(return_value=False)
    fake_options = {"": ""}
    server_connection = ServerConnection(fake_options, fake_snowflake_connection)
    session = Session(server_connection)

    assert session.connection == session._conn._conn
    assert session.connection == fake_snowflake_connection


def test_connection_expiry():
    session = Session(
        ServerConnection(
            {"": ""},
            mock.Mock(
                spec=SnowflakeConnection,
                _telemetry=mock.Mock(),
                _session_parameters=mock.Mock(),
                is_closed=mock.Mock(return_value=False),
                expired=False,
            ),
        ),
    )
    with mock.patch(
        "snowflake.snowpark.session._active_sessions",
        {session},
    ):
        assert Session.builder.getOrCreate() is session
        session._conn._conn.expired = True
        builder = Session.builder
        with mock.patch.object(
            builder,
            "create",
            return_value=None,
        ) as m:
            assert builder.getOrCreate() is None
            m.assert_called_once()


@pytest.mark.parametrize(
    "app_name,format_json,expected_query_tag",
    [
        ("my_app_name", False, "APPNAME=my_app_name"),
        ("my_app_name", True, '{"APPNAME": "my_app_name"}'),
    ],
)
def test_session_builder_app_name_no_existing_query_tag(
    app_name, format_json, expected_query_tag
):
    mocked_session = Session(
        ServerConnection(
            {"": ""},
            mock.Mock(
                spec=SnowflakeConnection,
                _telemetry=mock.Mock(),
                _session_parameters=mock.Mock(),
                is_closed=mock.Mock(return_value=False),
                expired=False,
            ),
        ),
    )

    mocked_session._get_remote_query_tag = MagicMock(return_value=None)

    builder = Session.builder

    with mock.patch.object(
        builder, "_create_internal", return_value=mocked_session
    ) as m:
        assert builder.app_name(app_name, format_json=format_json) is builder
        # test alias
        assert builder.appName(app_name, format_json=format_json) is builder
        created_session = builder.getOrCreate()
        m.assert_called_once()
        assert created_session.query_tag == expected_query_tag


@pytest.mark.parametrize(
    "app_name,format_json,existing_query_tag,expected_query_tag",
    [
        ("my_app_name", False, "tag", "tag,APPNAME=my_app_name"),
        (
            "my_app_name",
            True,
            '{"key": "value"}',
            '{"key": "value", "APPNAME": "my_app_name"}',
        ),
    ],
)
def test_session_builder_app_name_existing_query_tag(
    app_name, format_json, existing_query_tag, expected_query_tag
):
    mocked_session = Session(
        ServerConnection(
            {"": ""},
            mock.Mock(
                spec=SnowflakeConnection,
                _telemetry=mock.Mock(),
                _session_parameters=mock.Mock(),
                is_closed=mock.Mock(return_value=False),
                expired=False,
            ),
        ),
    )

    mocked_session._get_remote_query_tag = MagicMock(return_value=existing_query_tag)

    builder = Session.builder

    with mock.patch.object(
        builder, "_create_internal", return_value=mocked_session
    ) as m:
        assert builder.app_name(app_name, format_json=format_json) is builder
        created_session = builder.getOrCreate()
        m.assert_called_once()
        assert created_session.query_tag == expected_query_tag


def test_session_builder_app_name_existing_invalid_json_query_tag():
    mocked_session = Session(
        ServerConnection(
            {"": ""},
            mock.Mock(
                spec=SnowflakeConnection,
                _telemetry=mock.Mock(),
                _session_parameters=mock.Mock(),
                is_closed=mock.Mock(return_value=False),
                expired=False,
            ),
        ),
    )

    existing_query_tag = "tag"

    mocked_session._get_remote_query_tag = MagicMock(return_value=existing_query_tag)

    builder = Session.builder

    with mock.patch.object(
        builder, "_create_internal", return_value=mocked_session
    ), pytest.raises(
        ValueError,
        match="Expected query tag to be valid json. Current query tag: tag",
    ):
        app_name = "my_app_name"
        assert builder.app_name(app_name, format_json=True) is builder
        builder.getOrCreate()


@pytest.mark.parametrize(
    "version_value,expected_parameter_value",
    [
        ("", False),
        (".".join([str(d) for d in snowpark_version if d is not None]), True),
        ("0.0.0", True),
        (".".join([str(d + 5) for d in snowpark_version if d is not None]), False),
    ],
)
@pytest.mark.parametrize(
    "parameter_name",
    [
        "_auto_clean_up_temp_table_enabled",
        "_cte_optimization_enabled",
        "_large_query_breakdown_enabled",
    ],
)
def test_parameter_version(version_value, expected_parameter_value, parameter_name):
    fake_server_connection = mock.create_autospec(ServerConnection)
    fake_server_connection._thread_safe_session_enabled = True
    fake_server_connection._get_client_side_session_parameter.return_value = (
        version_value
    )
    session = Session(fake_server_connection)
    assert getattr(session, parameter_name, None) is expected_parameter_value


def test_get_default_artifact_repository():
    fake_server_connection = mock.create_autospec(ServerConnection)
    fake_server_connection._thread_safe_session_enabled = True
    session = Session(fake_server_connection)

    with mock.patch.object(
        session,
        "_run_query",
        return_value=[["snowflake.snowpark.pypi_shared_repository"]],
    ) as mocked_run_query, mock.patch.object(
        session, "get_current_database", return_value="DB1"
    ), mock.patch.object(
        session, "get_current_schema", return_value="SCHEMA1"
    ):
        result = session._get_default_artifact_repository()
        assert result == "snowflake.snowpark.pypi_shared_repository"

        result = session._get_default_artifact_repository()
        assert result == "snowflake.snowpark.pypi_shared_repository"

        assert mocked_run_query.call_count == 1

    # TODO: remove this test when the system function NULL behavior starts working again?
    with mock.patch.object(
        session, "_run_query", return_value=[[None]]
    ) as mocked_run_query, mock.patch.object(
        session, "get_current_database", return_value="DB2"
    ), mock.patch.object(
        session, "get_current_schema", return_value="SCHEMA2"
    ):
        result = session._get_default_artifact_repository()
        assert result == _DEFAULT_ARTIFACT_REPOSITORY

        assert mocked_run_query.call_count == 1


def test_get_default_artifact_repository_passes_free_threaded_runtime_version():
    fake_server_connection = mock.create_autospec(ServerConnection)
    fake_server_connection._thread_safe_session_enabled = True
    session = Session(fake_server_connection)

    with mock.patch(
        "snowflake.snowpark.session.get_python_runtime_version", return_value="3.14t"
    ), mock.patch.object(
        session,
        "_run_query",
        return_value=[["snowflake.snowpark.pypi_shared_repository"]],
    ) as mocked_run_query, mock.patch.object(
        session, "get_current_database", return_value="DB1"
    ), mock.patch.object(
        session, "get_current_schema", return_value="SCHEMA1"
    ):
        session._get_default_artifact_repository()
        mocked_run_query.assert_called_once_with(
            "SELECT SYSTEM$GET_DEFAULT_PYTHON_ARTIFACT_REPOSITORY('3.14t', 'schema', 'SCHEMA1')"
        )


def test_infer_is_return_table_uses_internal_describe():
    fake_server_connection = mock.create_autospec(ServerConnection)
    fake_server_connection._thread_safe_session_enabled = True
    fake_server_connection.run_query = MagicMock(
        return_value={"data": [("signature", "dummy"), ("returns", "TABLE (A NUMBER)")]}
    )
    session = Session(fake_server_connection)

    assert session._infer_is_return_table("test_proc") is True

    fake_server_connection.run_query.assert_called_once_with(
        "describe procedure TEST_PROC()",
        _is_internal=True,
        log_on_exception=False,
    )

    with mock.patch.object(
        session, "_run_query", side_effect=ProgrammingError("Not found")
    ) as mocked_run_query, mock.patch.object(
        session, "get_current_database", return_value="DB1"
    ), mock.patch.object(
        session, "get_current_schema", return_value="SCHEMA1"
    ):
        result = session._get_default_artifact_repository()
        assert result == _DEFAULT_ARTIFACT_REPOSITORY

        assert mocked_run_query.call_count == 1


def test_retrieve_aggregation_function_list_handles_async_error():
    """When async metadata prefetch fails, sync internal fallback is used."""
    import snowflake.snowpark.context as ctx

    fake_server_connection = mock.create_autospec(ServerConnection)
    fake_server_connection._thread_safe_session_enabled = True
    session = Session(fake_server_connection)

    original_compat = ctx._is_snowpark_connect_compatible_mode
    original_flatten = ctx._snowpark_connect_flatten_select_after_sort
    original_agg_set = ctx._aggregation_function_set
    try:
        ctx._is_snowpark_connect_compatible_mode = True
        ctx._snowpark_connect_flatten_select_after_sort = True
        ctx._aggregation_function_set = set()
        ctx._aggregation_function_prefetch_state["event"] = None

        fake_async_job = MagicMock()
        fake_async_job.result.side_effect = RuntimeError("async query failed")
        ctx._aggregation_function_prefetch_state["job"] = fake_async_job

        def run_query_side_effect(query, **kwargs):
            assert kwargs.get("_is_internal") is True
            assert "show functions" in query
            return {"data": [["SUM"], ["AVG"]]}

        with mock.patch.object(
            fake_server_connection, "run_query", side_effect=run_query_side_effect
        ):
            session._retrieve_aggregation_function_list()

        assert "sum" in ctx._aggregation_function_set
        assert "avg" in ctx._aggregation_function_set
    finally:
        ctx._is_snowpark_connect_compatible_mode = original_compat
        ctx._snowpark_connect_flatten_select_after_sort = original_flatten
        ctx._aggregation_function_set = original_agg_set


def test_retrieve_aggregation_function_list_handles_sync_error():
    """When sync metadata query fails, hardcoded fallback applies."""
    import snowflake.snowpark.context as ctx

    fake_server_connection = mock.create_autospec(ServerConnection)
    fake_server_connection._thread_safe_session_enabled = True
    session = Session(fake_server_connection)

    original_compat = ctx._is_snowpark_connect_compatible_mode
    original_flatten = ctx._snowpark_connect_flatten_select_after_sort
    original_agg_set = ctx._aggregation_function_set
    try:
        ctx._is_snowpark_connect_compatible_mode = True
        ctx._snowpark_connect_flatten_select_after_sort = True
        ctx._aggregation_function_set = set()

        def run_query_side_effect(query, **kwargs):
            assert kwargs.get("_is_internal") is True
            assert "show functions" in query
            raise RuntimeError("sync query failed")

        with mock.patch.object(
            fake_server_connection, "run_query", side_effect=run_query_side_effect
        ):
            session._retrieve_aggregation_function_list()

        assert ctx._KNOWN_AGGREGATION_FUNCTIONS.issubset(ctx._aggregation_function_set)
    finally:
        ctx._is_snowpark_connect_compatible_mode = original_compat
        ctx._snowpark_connect_flatten_select_after_sort = original_flatten
        ctx._aggregation_function_set = original_agg_set


def test_get_req_identifiers_list_cloudpickle_only_uses_ge(mock_server_connection):
    """Only cloudpickle is injected with >= to allow runtime-compatible resolution."""
    import cloudpickle as cp

    session = Session(mock_server_connection)
    dummy_module = types.ModuleType("dummy_module")
    dummy_module.__version__ = "1.2.3"

    result = session._get_req_identifiers_list([cp, dummy_module], {})
    assert result == [f"cloudpickle>={cp.__version__}", "dummy_module==1.2.3"]
    assert f"cloudpickle=={cp.__version__}" not in result


def test_retrieve_aggregation_function_list_uses_single_internal_sync_query():
    """Sync fallback executes exactly one internal metadata query."""
    import snowflake.snowpark.context as ctx

    fake_server_connection = mock.create_autospec(ServerConnection)
    fake_server_connection._thread_safe_session_enabled = True
    session = Session(fake_server_connection)

    original_compat = ctx._is_snowpark_connect_compatible_mode
    original_flatten = ctx._snowpark_connect_flatten_select_after_sort
    original_agg_set = ctx._aggregation_function_set
    try:
        ctx._is_snowpark_connect_compatible_mode = True
        ctx._snowpark_connect_flatten_select_after_sort = True
        ctx._aggregation_function_set = set()
        ctx._aggregation_function_prefetch_state["event"] = None
        ctx._aggregation_function_prefetch_state["job"] = None

        called_queries = []

        def run_query_side_effect(query, **kwargs):
            called_queries.append(query)
            assert kwargs.get("_is_internal") is True
            return {"data": [["SUM"]]}

        with mock.patch.object(
            fake_server_connection,
            "run_query",
            side_effect=run_query_side_effect,
        ):
            session._retrieve_aggregation_function_list()

        assert len(called_queries) == 1
        assert "show functions" in called_queries[0]
        assert "information_schema.functions" not in called_queries[0]
        assert "sum" in ctx._aggregation_function_set
    finally:
        ctx._is_snowpark_connect_compatible_mode = original_compat
        ctx._snowpark_connect_flatten_select_after_sort = original_flatten
        ctx._aggregation_function_set = original_agg_set


def test_retrieve_agg_event_set_after_context_published(monkeypatch):
    """fetch_event.set() must be called only after _aggregation_function_set is
    populated — the original bug was setting the event before publishing."""
    import snowflake.snowpark.context as ctx
    from threading import Event as _Event

    fake_conn = mock.create_autospec(ServerConnection)
    fake_conn._thread_safe_session_enabled = True
    session = Session(fake_conn)
    ctx._aggregation_function_prefetch_state["event"] = None

    monkeypatch.setattr(ctx, "_is_snowpark_connect_compatible_mode", True)
    monkeypatch.setattr(ctx, "_snowpark_connect_flatten_select_after_sort", True)
    monkeypatch.setattr(ctx, "_aggregation_function_set", set())

    class TrackingAsyncJob:
        def result(self):
            return [("SUM",)]

    ctx._aggregation_function_prefetch_state["job"] = TrackingAsyncJob()

    publish_order = []
    original_set = _Event.set

    def patched_set(self_event):
        publish_order.append(("event_set", frozenset(ctx._aggregation_function_set)))
        original_set(self_event)

    with mock.patch.object(_Event, "set", patched_set):
        session._retrieve_aggregation_function_list()

    assert publish_order, "fetch_event.set() was never called"
    # At the moment event fires the set must already contain the result.
    _, snapshot = publish_order[0]
    assert (
        "sum" in snapshot
    ), f"fetch_event fired before context was populated; snapshot={snapshot}"


def test_retrieve_agg_waiters_fall_through_on_winner_failure(monkeypatch):
    """When the winner's async job fails, waiters fall through to sync query
    rather than hanging or returning an empty set."""
    import threading
    import time
    import snowflake.snowpark.context as ctx

    fake_conn = mock.create_autospec(ServerConnection)
    fake_conn._thread_safe_session_enabled = True
    session = Session(fake_conn)
    ctx._aggregation_function_prefetch_state["event"] = None

    monkeypatch.setattr(ctx, "_is_snowpark_connect_compatible_mode", True)
    monkeypatch.setattr(ctx, "_snowpark_connect_flatten_select_after_sort", True)
    monkeypatch.setattr(ctx, "_aggregation_function_set", set())

    job_may_proceed = threading.Event()
    waiter_registered = threading.Event()

    class FailingAsyncJob:
        def result(self):
            job_may_proceed.wait()
            raise RuntimeError("async job failed")

    ctx._aggregation_function_prefetch_state["job"] = FailingAsyncJob()

    sync_query_calls = []

    def run_query_side_effect(query, **kwargs):
        sync_query_calls.append(query)
        return {"data": [("COUNT",)]}

    fake_conn.run_query.side_effect = run_query_side_effect

    errors = []

    def run_winner():
        try:
            session._retrieve_aggregation_function_list()
        except Exception as e:
            errors.append(e)

    def run_waiter():
        try:
            waiter_registered.set()
            session._retrieve_aggregation_function_list()
        except Exception as e:
            errors.append(e)

    winner = threading.Thread(target=run_winner)
    waiter = threading.Thread(target=run_waiter)

    winner.start()
    time.sleep(0.05)  # give winner time to claim the job and set fetch_event
    waiter.start()
    waiter_registered.wait(timeout=5)
    time.sleep(0.05)  # give waiter time to reach wait_event.wait()
    job_may_proceed.set()  # let the winner fail

    winner.join(timeout=10)
    waiter.join(timeout=10)

    assert not errors
    # Winner failed → waiter fell through to sync query → count in set.
    assert "count" in ctx._aggregation_function_set


def test_retrieve_agg_event_always_set_on_base_exception(monkeypatch):
    """fetch_event.set() fires even when a BaseException escapes the async job,
    so waiters are never left blocking until timeout"""
    import snowflake.snowpark.context as ctx
    from threading import Event as _Event

    fake_conn = mock.create_autospec(ServerConnection)
    fake_conn._thread_safe_session_enabled = True
    session = Session(fake_conn)
    ctx._aggregation_function_prefetch_state["event"] = None

    monkeypatch.setattr(ctx, "_is_snowpark_connect_compatible_mode", True)
    monkeypatch.setattr(ctx, "_snowpark_connect_flatten_select_after_sort", True)
    monkeypatch.setattr(ctx, "_aggregation_function_set", set())

    class KeyboardInterruptJob:
        def result(self):
            raise KeyboardInterrupt()

    ctx._aggregation_function_prefetch_state["job"] = KeyboardInterruptJob()

    event_was_set = []
    original_set = _Event.set

    def patched_set(self_event):
        event_was_set.append(True)
        original_set(self_event)

    with mock.patch.object(_Event, "set", patched_set):
        try:
            session._retrieve_aggregation_function_list()
        except KeyboardInterrupt:
            pass

    assert event_was_set, "fetch_event.set() was not called despite BaseException"


def _fake_connection_for_session():
    fake_connection = mock.create_autospec(ServerConnection)
    fake_connection._conn = mock.Mock()
    fake_connection._thread_safe_session_enabled = True
    return fake_connection


def test_vsc_history_exporter_registered_when_env_var_set(tmp_path, monkeypatch):
    from snowflake.snowpark.query_history import _VscHistoryExporter

    monkeypatch.setenv("SNOWFLAKE_SNOWPARK_VSC_QUERY_HISTORY_DIR", str(tmp_path))
    fake_connection = _fake_connection_for_session()

    session = Session(fake_connection)

    assert isinstance(session._vsc_history_exporter, _VscHistoryExporter)
    fake_connection.add_query_listener.assert_called_once_with(
        session._vsc_history_exporter
    )


def test_vsc_history_exporter_not_registered_when_env_var_unset(monkeypatch):
    monkeypatch.delenv("SNOWFLAKE_SNOWPARK_VSC_QUERY_HISTORY_DIR", raising=False)
    fake_connection = _fake_connection_for_session()

    session = Session(fake_connection)

    assert session._vsc_history_exporter is None
    fake_connection.add_query_listener.assert_not_called()


# SNOW-4174500: _redirect_inherited_stage_imports
_APP_PACKAGE_IMPORT = (
    '@APP_PKG_DB."APP_ARTIFACTS_V1_0.82".APP_FILES/helpers/pandas_helper.py'
)


def _make_import_dir(tmp_path_factory, *file_names):
    d = tmp_path_factory.mktemp("import_dir")
    for f in file_names:
        (d / f).write_text("SCALE = 1\n")
    return d


def test_redirect_rewrites_stage_import_inside_stored_procedure(
    tmp_path_factory, mock_server_connection, monkeypatch
):
    session = Session(mock_server_connection)
    import_dir = _make_import_dir(tmp_path_factory, "pandas_helper.py")
    local_copy = str(import_dir / "pandas_helper.py")
    monkeypatch.setitem(
        sys._xoptions, "snowflake_import_directory", f"{import_dir}{os.sep}"
    )

    with mock.patch.object(
        snowflake.snowpark.session, "is_in_stored_procedure", return_value=True
    ):
        redirected = session._redirect_inherited_stage_imports(
            {_APP_PACKAGE_IMPORT: (None, None)}
        )

    assert list(redirected) == [local_copy]
    assert redirected[local_copy][0]  # checksum set
    assert redirected[local_copy][1] is None


@pytest.mark.parametrize(
    "setup,import_paths_fn",
    [
        # Not in a stored procedure — no rewrite regardless of local copy.
        ("not_in_sproc", lambda d: {_APP_PACKAGE_IMPORT: (None, None)}),
        # In sproc but no local copy exists for the stage file.
        ("no_local_copy", lambda d: {"@other_stage/missing.py": (None, None)}),
        # Local (non-stage) imports must never be rewritten.
        ("local_import", lambda d: {str(d / "pandas_helper.py"): ("cksum", None)}),
        # Config flag disables the fix.
        ("disabled", lambda d: {_APP_PACKAGE_IMPORT: (None, None)}),
    ],
)
def test_redirect_is_noop(
    setup, import_paths_fn, tmp_path_factory, mock_server_connection, monkeypatch
):
    session = Session(mock_server_connection)
    import_dir = _make_import_dir(tmp_path_factory, "pandas_helper.py")
    monkeypatch.setitem(
        sys._xoptions, "snowflake_import_directory", f"{import_dir}{os.sep}"
    )
    if setup == "disabled":
        session.conf.set("restage_stored_procedure_imports", False)

    import_paths = import_paths_fn(import_dir)
    in_sproc = setup != "not_in_sproc"
    with mock.patch.object(
        snowflake.snowpark.session, "is_in_stored_procedure", return_value=in_sproc
    ):
        result = session._redirect_inherited_stage_imports(import_paths)

    assert result == import_paths


@pytest.mark.parametrize(
    "columns, row_count, kinds, is_scalar, looks_up, warns",
    [
        (["MY_SP"], 1, ["N"], True, True, False),
        (["MY_SP"], 1, ["Y"], False, True, False),
        (["MY_SP"], 1, ["Y", "N"], True, True, True),
        (["MY_SP"], 1, [], True, True, True),
        (["MY_SP"], 1, ProgrammingError("no access"), True, True, True),
        (["MY_SP"], 0, [], False, False, False),
        (["MY_SP"], 2, [], False, False, False),
        (["X"], 1, [], False, False, False),
        (["MY_SP", "X"], 1, [], False, False, False),
    ],
)
def test_is_scalar_sproc_result(
    columns, row_count, kinds, is_scalar, looks_up, warns, caplog
):
    session = MagicMock()
    collect = session.sql.return_value._internal_collect_with_tag_no_telemetry
    if isinstance(kinds, Exception):
        collect.side_effect = kinds
    else:
        collect.return_value = [
            {"name": "MY_SP", "is_table_function": kind} for kind in kinds
        ]
    meta = []
    for column in columns:
        column_meta = MagicMock()
        column_meta.name = column
        meta.append(column_meta)

    with caplog.at_level(logging.WARNING):
        result = Session._is_scalar_sproc_result(
            session, "db.sch.my_sp", meta, row_count
        )

    assert result is is_scalar
    if looks_up:
        session.sql.assert_called_once_with(
            "show procedures like 'MY_SP' in schema db.sch", _emit_ast=False
        )
    else:
        session.sql.assert_not_called()
    assert ("Set return_dataframe=True" in caplog.text) is warns


@pytest.mark.parametrize(
    "sproc_name, column, query",
    [
        ("my_sp", "MY_SP", "show procedures like 'MY_SP'"),
        ("sch.my_sp", "MY_SP", "show procedures like 'MY_SP' in schema sch"),
        ("db..my_sp", "MY_SP", "show procedures like 'MY_SP' in schema db.PUBLIC"),
        ('"it\'s\\"', "it's\\", r"show procedures like 'it''s\\\\'"),
    ],
)
def test_is_scalar_sproc_result_lookup_query(sproc_name, column, query):
    session = MagicMock()
    session.sql.return_value._internal_collect_with_tag_no_telemetry.return_value = [
        {"name": column, "is_table_function": "Y"}
    ]
    meta = [SimpleNamespace(name=column)]
    assert not Session._is_scalar_sproc_result(session, sproc_name, meta, 1)
    session.sql.assert_called_once_with(query, _emit_ast=False)


@pytest.mark.parametrize("block", [True, False])
@pytest.mark.parametrize(
    "columns, rows, is_scalar",
    [
        (["SYSTEM$MY_SP"], [("value",)], True),
        (["A"], [("value",)], False),
        (["A", "B"], [], False),
        (["A", "B"], [("a", "b")], False),
        (["A", "B"], [("a", "b"), ("c", "d")], False),
    ],
)
def test_named_call_of_system_sproc(
    mock_server_connection, columns, rows, is_scalar, block
):
    session = Session(mock_server_connection)
    cursor = mock_server_connection._cursor
    cursor.execute.reset_mock()
    cursor.execute.return_value = cursor
    cursor.execute_async.return_value = {"queryId": "qid"}
    cursor.sfqid = "qid"
    cursor.query = "query"
    cursor.request_id = cursor._request_id = "request"
    cursor.description = [
        ResultMetadata(c, 2, None, None, None, None, True) for c in columns
    ]
    cursor.rowcount = len(rows)
    cursor.fetchall.return_value = rows

    statement_params = {"QUERY_TAG": "tag"}
    result = session.call(
        "SYSTEM$MY_SP",
        a=1,
        block=block,
        statement_params=statement_params,
        _emit_ast=False,
    )
    if not block:
        result = result.result()

    if is_scalar:
        assert result == "value"
    elif block:
        assert isinstance(result, DataFrame)
        assert "RESULT_SCAN('qid')" in result.queries["queries"][0]
    else:
        assert result == [Row(**dict(zip(columns, row))) for row in rows]
    # The procedure runs once, and nothing is looked up.
    calls = cursor.execute.call_args_list + cursor.execute_async.call_args_list
    assert [call.args[0] for call in calls] == ["CALL SYSTEM$MY_SP(a => 1)"]
    assert calls[0].kwargs["_statement_params"] == statement_params


@pytest.mark.parametrize("args, kwargs", [((1,), {}), ((), {"a": 1})])
def test_call_translates_connector_errors(mock_server_connection, args, kwargs):
    session = Session(mock_server_connection)
    mock_server_connection._cursor.execute.side_effect = ProgrammingError("bad call")
    with pytest.raises(SnowparkSQLException, match="bad call"):
        session.call("my_sp", *args, **kwargs, _emit_ast=False)

    mock_server_connection._conn.is_closed.return_value = True
    with pytest.raises(SnowparkSessionException, match="session has been closed"):
        session.call("my_sp", *args, **kwargs, _emit_ast=False)
