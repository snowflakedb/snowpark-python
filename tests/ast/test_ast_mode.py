#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import pytest

from snowflake.snowpark.session import (
    AstMode,
    Session,
    _PYTHON_SNOWPARK_CLIENT_MIN_VERSION_FOR_AST,
    _PYTHON_SNOWPARK_CLIENT_AST_MODE,
    _PYTHON_SNOWPARK_USE_AST,
)
from snowflake.snowpark.version import VERSION
from tests.connection_params import CONNECTION_PARAMETERS


def _connection_parameters(use_ast, ast_mode, min_ver):
    """Connection config that sets the AST session parameters at login.

    Passing ``session_parameters`` to :meth:`Session.builder.configs` is the
    public connector API. Connector 5 no longer exposes a mutable
    ``_session_parameters`` dict that tests can write after connect.
    """
    parameters = dict(CONNECTION_PARAMETERS)
    session_parameters = dict(parameters.get("session_parameters") or {})
    if use_ast is None:
        session_parameters.pop(_PYTHON_SNOWPARK_USE_AST, None)
    else:
        session_parameters[_PYTHON_SNOWPARK_USE_AST] = use_ast
    if ast_mode is None:
        session_parameters.pop(_PYTHON_SNOWPARK_CLIENT_AST_MODE, None)
    else:
        session_parameters[_PYTHON_SNOWPARK_CLIENT_AST_MODE] = int(ast_mode)
    if min_ver is None:
        session_parameters.pop(_PYTHON_SNOWPARK_CLIENT_MIN_VERSION_FOR_AST, None)
    else:
        session_parameters[_PYTHON_SNOWPARK_CLIENT_MIN_VERSION_FOR_AST] = ".".join(
            str(v) for v in min_ver
        )
    parameters["session_parameters"] = session_parameters
    return parameters


@pytest.mark.parametrize(
    "use_ast,ast_mode,min_ver,expected_ast_mode,expect_downgrade_log,expect_min_ver_log",
    [
        # Test: The new client ast mode parameters takes precedence over PYTHON_SNOWPARK_USE_AST value
        (True, AstMode.SQL_ONLY, VERSION, AstMode.SQL_ONLY, False, False),
        # Test: The new client ast mode parameters takes precedence over PYTHON_SNOWPARK_USE_AST value
        (False, AstMode.SQL_ONLY, VERSION, AstMode.SQL_ONLY, False, False),
        # Test: The new client ast mode SQL_ONLY is applied
        (None, AstMode.SQL_ONLY, VERSION, AstMode.SQL_ONLY, False, False),
        # Test: The new client ast mode SQL_AND_AST is applied
        (None, AstMode.SQL_AND_AST, VERSION, AstMode.SQL_AND_AST, False, False),
        # Test: AST_ONLY is downgraded to SQL_AND_AST since no support yet.
        (None, AstMode.AST_ONLY, VERSION, AstMode.SQL_AND_AST, True, False),
        # Test: The client ast mode SQL_ONLY is applied and ignores the min version check.
        (None, AstMode.SQL_ONLY, (99, 0, 0), AstMode.SQL_ONLY, False, False),
        # Test: AST_ONLY is downgraded to SQL_ONLY because not supported by client.
        (None, AstMode.AST_ONLY, (99, 0, 0), AstMode.SQL_ONLY, True, True),
        # Test: SQL_AND_AST is downgraded to SQL_ONLY because client version is too low.
        (None, AstMode.SQL_AND_AST, (99, 0, 0), AstMode.SQL_ONLY, False, True),
    ],
)
def test_snowpark_python_ast_mode_and_version(
    caplog,
    use_ast,
    ast_mode,
    min_ver,
    expected_ast_mode,
    expect_downgrade_log,
    expect_min_ver_log,
) -> None:
    with Session.builder.configs(
        _connection_parameters(use_ast, ast_mode, min_ver)
    ).create() as sess:
        assert sess._ast_mode == expected_ast_mode
        assert (
            any(
                "Snowpark python client does not support dataframe requests, downgrading to SQL_AND_AST."
                in m
                for m in caplog.messages
            )
            == expect_downgrade_log
        )
        assert (
            any(
                "Server side dataframe support requires minimum snowpark-python client version."
                in m
                for m in caplog.messages
            )
            == expect_min_ver_log
        )


@pytest.mark.parametrize(
    "use_ast,expected_ast_mode",
    [
        (False, AstMode.SQL_ONLY),
        (True, AstMode.SQL_AND_AST),
    ],
)
def test_ast_mode_falls_back_to_use_ast_when_client_mode_is_unset(
    monkeypatch, use_ast, expected_ast_mode
) -> None:
    """PYTHON_SNOWPARK_USE_AST applies only when CLIENT_AST_MODE is absent.

    A live account can still send CLIENT_AST_MODE=0, which is an int and
    takes precedence. Stub the getter so this covers the unset fallback.
    """
    from snowflake.snowpark._internal.server_connection import ServerConnection

    original = ServerConnection._get_client_side_session_parameter

    def _hide_client_ast_mode(self, name, default_value):
        if name == _PYTHON_SNOWPARK_CLIENT_AST_MODE:
            return default_value
        if name == _PYTHON_SNOWPARK_USE_AST:
            return use_ast
        return original(self, name, default_value)

    monkeypatch.setattr(
        ServerConnection,
        "_get_client_side_session_parameter",
        _hide_client_ast_mode,
    )
    with Session.builder.configs(
        _connection_parameters(use_ast, None, None)
    ).create() as sess:
        assert sess._ast_mode == expected_ast_mode
