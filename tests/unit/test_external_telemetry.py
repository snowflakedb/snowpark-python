#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.

import importlib
import logging
import sys
import types
from unittest.mock import MagicMock, patch

import pytest

from snowflake.snowpark._internal import event_table_telemetry as ett
from snowflake.snowpark._internal.event_table_telemetry import EventTableTelemetry
from snowflake.snowpark._internal.utils import IS_V5_DRIVER

MODULE_NAME = "snowflake.snowpark._internal.event_table_telemetry"


def test_import_or_missing_opentelemetry_imports_resources(monkeypatch):
    # Build a fake opentelemetry module tree
    opentelemetry = types.ModuleType("opentelemetry")

    sdk = types.ModuleType("opentelemetry.sdk")
    sdk_logs = types.ModuleType("opentelemetry.sdk._logs")
    sdk_logs_export = types.ModuleType("opentelemetry.sdk._logs.export")
    sdk_resources = types.ModuleType("opentelemetry.sdk.resources")

    class Resource:
        @classmethod
        def create(cls, attrs):
            return ("resource", attrs)

    sdk_resources.Resource = Resource

    exporter = types.ModuleType("opentelemetry.exporter")
    exporter_otlp = types.ModuleType("opentelemetry.exporter.otlp")
    exporter_otlp_proto = types.ModuleType("opentelemetry.exporter.otlp.proto")
    exporter_otlp_proto_http = types.ModuleType(
        "opentelemetry.exporter.otlp.proto.http"
    )
    trace_exporter = types.ModuleType(
        "opentelemetry.exporter.otlp.proto.http.trace_exporter"
    )
    log_exporter = types.ModuleType(
        "opentelemetry.exporter.otlp.proto.http._log_exporter"
    )

    logs_api = types.ModuleType("opentelemetry._logs")

    registry = {
        "opentelemetry": opentelemetry,
        "opentelemetry.sdk": sdk,
        "opentelemetry.sdk._logs": sdk_logs,
        "opentelemetry.sdk._logs.export": sdk_logs_export,
        "opentelemetry.sdk.resources": sdk_resources,
        "opentelemetry.exporter": exporter,
        "opentelemetry.exporter.otlp": exporter_otlp,
        "opentelemetry.exporter.otlp.proto": exporter_otlp_proto,
        "opentelemetry.exporter.otlp.proto.http": exporter_otlp_proto_http,
        "opentelemetry.exporter.otlp.proto.http.trace_exporter": trace_exporter,
        "opentelemetry.exporter.otlp.proto.http._log_exporter": log_exporter,
        "opentelemetry._logs": logs_api,
    }

    def fake_import_module(name):
        # Simulate ImportError if an expected dependency isn't present
        if name not in registry:
            raise ImportError(name)

        mod = registry[name]

        # Emulate Python import behavior: after importing X.Y, X gets attribute Y.
        if "." in name:
            parent_name, child = name.rsplit(".", 1)
            setattr(registry[parent_name], child, mod)

        return mod

    monkeypatch.setattr(ett.importlib, "import_module", fake_import_module)

    otel, installed = ett._import_or_missing_opentelemetry()

    assert installed is True
    assert otel is opentelemetry

    # Key regression check: no AttributeError when accessing otel.sdk.resources
    assert hasattr(otel, "sdk")
    assert hasattr(otel.sdk, "resources")
    assert otel.sdk.resources is registry["opentelemetry.sdk.resources"]
    assert otel.sdk.resources.Resource is Resource

    # Also verify the "import path" works (in our mocked import system)
    m = ett.importlib.import_module("opentelemetry.sdk.resources")
    assert m is otel.sdk.resources

    # Sanity: Resource.create callable
    assert otel.sdk.resources.Resource.create({"service.name": "X"}) == (
        "resource",
        {"service.name": "X"},
    )


def test_import_or_missing_opentelemetry_returns_missing_on_importerror(monkeypatch):
    def always_fail(_name):
        raise ImportError("missing")

    monkeypatch.setattr(ett.importlib, "import_module", always_fail)

    otel, installed = ett._import_or_missing_opentelemetry()

    assert installed is False
    assert isinstance(otel, ett.MissingOpenTelemetry)


class FakeAttestation:
    def __init__(self) -> None:
        self.credential = "mock_cred"


class _V5Connection:
    def __init__(self) -> None:
        self.config = MagicMock()
        self.config.workload_identity_provider = "AWS"
        self.config.workload_identity_entra_resource = "mock_resource"
        self.config.token = "mock_token"

    @property
    def auth_class(self):
        raise AttributeError("auth_class")

    @property
    def _session_manager(self):
        raise AttributeError("_session_manager")


@pytest.mark.skipif(not IS_V5_DRIVER, reason="v5 only")
def test_get_external_telemetry_auth_token_uses_connection_config():
    session = MagicMock()
    session.connection = _V5Connection()

    telemetry = EventTableTelemetry(session)
    telemetry._event_table = "db.sc.tb"

    with patch(
        "snowflake.connector._common.wif_util.create_attestation",
        return_value=FakeAttestation(),
    ) as mock_create:
        headers = telemetry._get_external_telemetry_auth_token()

    args, kwargs = mock_create.call_args
    assert args[0].value == "AWS"
    assert args[1] == "mock_resource"
    assert args[2] == "mock_token"
    assert "session_manager" not in kwargs
    assert headers == {
        "Authorization": "Bearer WIF.AWS.mock_cred",
        "event-table": "db.sc.tb",
    }


@pytest.mark.skipif(IS_V5_DRIVER, reason="v4 only")
def test_get_external_telemetry_auth_token_uses_auth_class():
    session = MagicMock()
    session.connection.auth_class.provider = "mock_provider"
    session.connection.auth_class.entra_resource = "mock_resource"
    session.connection.auth_class.token = "mock_token"
    cloned = MagicMock()
    session.connection._session_manager.clone.return_value = cloned

    telemetry = EventTableTelemetry(session)
    telemetry._event_table = "db.sc.tb"

    with patch(
        "snowflake.connector.wif_util.create_attestation",
        return_value=FakeAttestation(),
    ) as mock_create:
        headers = telemetry._get_external_telemetry_auth_token()

    mock_create.assert_called_once_with(
        "mock_provider",
        "mock_resource",
        "mock_token",
        session_manager=cloned,
    )
    session.connection._session_manager.clone.assert_called_once_with(max_retries=0)
    assert headers == {
        "Authorization": "Bearer WIF.AWS.mock_cred",
        "event-table": "db.sc.tb",
    }


def test_import_or_missing_requests_imports_requests(monkeypatch):
    requests_mod = types.ModuleType("requests")

    def fake_import_module(name):
        if name == "requests":
            return requests_mod
        raise ImportError(name)

    monkeypatch.setattr(ett.importlib, "import_module", fake_import_module)

    requests, installed = ett._import_or_missing_requests()

    assert installed is True
    assert requests is requests_mod


def test_import_or_missing_requests_returns_missing_on_importerror(monkeypatch):
    def always_fail(_name):
        raise ImportError("missing")

    monkeypatch.setattr(ett.importlib, "import_module", always_fail)

    requests, installed = ett._import_or_missing_requests()

    assert installed is False
    assert isinstance(requests, ett.MissingRequests)


def test_retry_adapter_requires_requests_extra(monkeypatch):
    # requests is an optional dependency of the opentelemetry extra, so importing
    # the module must succeed without it and only fail when the adapter is used.
    original_module = sys.modules.get(MODULE_NAME)

    real_import_module = importlib.import_module

    def import_module_raising_for_requests(name, package=None):
        if name == "requests" or name.startswith("requests."):
            raise ImportError("forced ImportError for test coverage")
        return real_import_module(name, package=package)

    monkeypatch.setattr(importlib, "import_module", import_module_raising_for_requests)

    sys.modules.pop(MODULE_NAME, None)
    try:
        event_table_telemetry = real_import_module(MODULE_NAME)
        assert event_table_telemetry.installed_requests is False
        assert isinstance(
            event_table_telemetry.requests, event_table_telemetry.MissingRequests
        )
        with pytest.raises(
            NotImplementedError,
            match=r'opentelemetry extra from Snowpark is required, install with: pip install "snowflake-snowpark-python\[opentelemetry\]"',
        ):
            event_table_telemetry.RetryWithTokenRefreshAdapter(
                session_instance=None, header={}
            )
    finally:
        sys.modules.pop(MODULE_NAME, None)
        if original_module is not None:
            sys.modules[MODULE_NAME] = original_module


def test_enable_event_table_telemetry_collection_skips_without_requests(
    monkeypatch, caplog
):
    monkeypatch.setattr(ett, "installed_requests", False)
    monkeypatch.setattr(ett, "installed_opentelemetry", True)

    telemetry = ett.EventTableTelemetry(session=None)

    with caplog.at_level(logging.DEBUG, logger=ett._logger.name):
        telemetry.enable_event_table_telemetry_collection(
            "db.sc.tb", logging.INFO, True
        )

    assert (
        "Opentelemetry dependencies are missing, no telemetry export into event table: db.sc.tb"
        in caplog.text
    )


def _fake_import_module(registry):
    def fake_import_module(name):
        if name not in registry:
            raise ImportError(name)
        return registry[name]

    return fake_import_module


_LOGS_MODULE_NAMES = [
    ("opentelemetry.logs", "opentelemetry._logs"),
    ("opentelemetry.sdk.logs", "opentelemetry.sdk._logs"),
    ("opentelemetry.sdk.logs.export", "opentelemetry.sdk._logs.export"),
    (
        "opentelemetry.exporter.otlp.proto.http.log_exporter",
        "opentelemetry.exporter.otlp.proto.http._log_exporter",
    ),
]


def test_import_logs_modules_prefers_new_modules(monkeypatch):
    # opentelemetry >= 1.46.0 has both names; the old ones are deprecated aliases that warn
    # on import, so they must not be imported.
    registry = {}
    for new_name, old_name in _LOGS_MODULE_NAMES:
        registry[new_name] = types.ModuleType(new_name)
        registry[old_name] = types.ModuleType(old_name)
    imported = []

    def fake_import_module(name):
        imported.append(name)
        return registry[name]

    monkeypatch.setattr(ett.importlib, "import_module", fake_import_module)

    assert ett._import_logs_modules() == tuple(
        registry[new_name] for new_name, _ in _LOGS_MODULE_NAMES
    )
    assert imported == [new_name for new_name, _ in _LOGS_MODULE_NAMES]


def test_import_logs_modules_falls_back_to_deprecated_modules(monkeypatch):
    # opentelemetry < 1.46.0 only has the old names.
    registry = {
        old_name: types.ModuleType(old_name) for _, old_name in _LOGS_MODULE_NAMES
    }
    monkeypatch.setattr(ett.importlib, "import_module", _fake_import_module(registry))

    assert ett._import_logs_modules() == tuple(
        registry[old_name] for _, old_name in _LOGS_MODULE_NAMES
    )


def test_import_logging_handler_prefers_instrumentation_logging(monkeypatch):
    class InstrumentationHandler(logging.Handler):
        pass

    class SdkHandler(logging.Handler):
        pass

    handler_module = types.ModuleType("opentelemetry.instrumentation.logging.handler")
    handler_module.LoggingHandler = InstrumentationHandler
    sdk_logs = types.ModuleType("opentelemetry.sdk._logs")
    sdk_logs.LoggingHandler = SdkHandler
    monkeypatch.setattr(
        ett.importlib,
        "import_module",
        _fake_import_module(
            {"opentelemetry.instrumentation.logging.handler": handler_module}
        ),
    )

    assert ett._import_logging_handler(sdk_logs) is InstrumentationHandler


def test_import_logging_handler_falls_back_to_sdk(monkeypatch):
    class SdkHandler(logging.Handler):
        pass

    sdk_logs = types.ModuleType("opentelemetry.sdk._logs")
    sdk_logs.LoggingHandler = SdkHandler
    monkeypatch.setattr(ett.importlib, "import_module", _fake_import_module({}))

    assert ett._import_logging_handler(sdk_logs) is SdkHandler
    # opentelemetry-sdk >= 1.46.0 without opentelemetry-instrumentation-logging
    assert (
        ett._import_logging_handler(types.ModuleType("opentelemetry.sdk.logs")) is None
    )


def test_enable_event_table_telemetry_collection_skips_logs_without_handler(
    monkeypatch, caplog
):
    monkeypatch.setattr(ett, "installed_requests", True)
    monkeypatch.setattr(ett, "installed_opentelemetry", True)
    monkeypatch.setattr(ett, "LoggingHandler", None)
    response = MagicMock(status_code=200, text="endpoint")
    monkeypatch.setattr(
        ett, "requests", MagicMock(get=MagicMock(return_value=response))
    )
    monkeypatch.setattr(ett, "opentelemetry", MagicMock())

    telemetry = ett.EventTableTelemetry(session=MagicMock())
    monkeypatch.setattr(telemetry, "_get_external_telemetry_auth_token", lambda: {})
    init_log_level = MagicMock()
    init_trace_level = MagicMock()
    monkeypatch.setattr(telemetry, "_init_log_level", init_log_level)
    monkeypatch.setattr(telemetry, "_init_trace_level", init_trace_level)

    with caplog.at_level(logging.WARNING, logger=ett._logger.name):
        telemetry.enable_event_table_telemetry_collection(
            "db.sc.tb", logging.INFO, True
        )

    assert (
        "Install opentelemetry-instrumentation-logging to collect logs" in caplog.text
    )
    init_log_level.assert_not_called()
    # Traces are still collected.
    init_trace_level.assert_called_once()


class _SdkLoggingHandler(logging.Handler):
    # Signature of LoggingHandler in opentelemetry-sdk < 1.46.0
    def __init__(self, level=logging.NOTSET, logger_provider=None) -> None:
        super().__init__(level=level)
        self.kwargs = {"level": level, "logger_provider": logger_provider}


class _InstrumentationLoggingHandler(logging.Handler):
    # Signature of LoggingHandler in opentelemetry-instrumentation-logging
    def __init__(
        self, level=logging.NOTSET, logger_provider=None, log_code_attributes=False
    ) -> None:
        super().__init__(level=level)
        self.kwargs = {
            "level": level,
            "logger_provider": logger_provider,
            "log_code_attributes": log_code_attributes,
        }


@pytest.mark.parametrize(
    "handler_class, expected_log_code_attributes",
    [(_SdkLoggingHandler, None), (_InstrumentationLoggingHandler, True)],
)
def test_init_log_level_keeps_code_attributes(
    monkeypatch, handler_class, expected_log_code_attributes
):
    # The SDK's handler always added the code.* attributes; the one from
    # opentelemetry-instrumentation-logging must be asked to.
    monkeypatch.setattr(ett, "LoggingHandler", handler_class)
    for name in [
        "logs_api",
        "sdk_logs",
        "sdk_logs_export",
        "otlp_log_exporter",
        "requests",
        "RetryWithTokenRefreshAdapter",
    ]:
        monkeypatch.setattr(ett, name, MagicMock())
    telemetry = ett.EventTableTelemetry(session=MagicMock())

    telemetry._init_log_level("endpoint", {}, MagicMock(), logging.INFO)
    try:
        assert isinstance(telemetry._log_handler, handler_class)
        assert telemetry._log_handler.kwargs["level"] == logging.INFO
        assert (
            telemetry._log_handler.kwargs.get("log_code_attributes")
            == expected_log_code_attributes
        )
    finally:
        logging.getLogger().removeHandler(telemetry._log_handler)
