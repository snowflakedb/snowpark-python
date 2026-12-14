#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import logging

import pytest

# The Snowpark handler is only used with opentelemetry-sdk >= 1.46.0, which added opentelemetry.logs.
pytest.importorskip("opentelemetry.logs")

from opentelemetry.logs import SeverityNumber  # noqa: E402
from opentelemetry.sdk.logs import LoggerProvider  # noqa: E402
from opentelemetry.sdk.logs.export import (  # noqa: E402
    InMemoryLogRecordExporter,
    SimpleLogRecordProcessor,
)

from snowflake.snowpark._internal.otel_logging_handler import (  # noqa: E402
    LoggingHandler,
    _std_to_otel,
)

# The expected values below are what the LoggingHandler of opentelemetry-sdk 1.45 creates.


@pytest.fixture
def emit():
    exporter = InMemoryLogRecordExporter()
    provider = LoggerProvider()
    provider.add_log_record_processor(SimpleLogRecordProcessor(exporter))
    logger = logging.getLogger("test_otel_logging_handler")
    logger.propagate = False
    logger.setLevel(logging.DEBUG)
    handler = LoggingHandler(logger_provider=provider)
    logger.addHandler(handler)

    def _emit(log):
        log(logger)
        return [r.log_record for r in exporter.get_finished_logs()]

    yield _emit
    logger.removeHandler(handler)


def test_body(emit):
    class Unexportable:
        def __str__(self) -> str:
            return "unexportable"

    records = emit(
        lambda logger: (
            logger.info("plain %s", "arg"),
            logger.info({"key": 1, "nested": [1, 2]}),
            logger.info(42),
            logger.info(Unexportable()),
        )
    )

    # Values a log record body can hold, such as a dict, are kept as is.
    assert [r.body for r in records] == [
        "plain arg",
        {"key": 1, "nested": [1, 2]},
        42,
        "unexportable",
    ]


def test_body_uses_formatter(emit):
    logger = logging.getLogger("test_otel_logging_handler")
    logger.handlers[-1].setFormatter(logging.Formatter("[%(levelname)s] %(message)s"))

    records = emit(lambda logger: logger.info("formatted %d", 1))

    assert records[0].body == "[INFO] formatted 1"


def test_attributes(emit):
    def log(logger):
        logger.info("message", extra={"custom_key": "v", "event.name": "my.event"})
        try:
            1 / 0
        except ZeroDivisionError:
            logger.exception("failed")

    plain, failed = emit(log)

    assert plain.attributes["custom_key"] == "v"
    # event.name stays an attribute.
    assert plain.attributes["event.name"] == "my.event"
    assert plain.attributes["code.function.name"] == "log"
    assert plain.attributes["code.file.path"] == __file__
    assert isinstance(plain.attributes["code.line.number"], int)
    assert not {"msg", "args", "levelname", "exc_info"} & set(plain.attributes)

    assert failed.attributes["exception.type"] == "ZeroDivisionError"
    assert failed.attributes["exception.message"] == "division by zero"
    assert failed.attributes["exception.stacktrace"].startswith("Traceback")


def test_severity(emit):
    records = emit(
        lambda logger: (
            logger.debug("d"),
            logger.info("i"),
            logger.warning("w"),
            logger.error("e"),
            logger.critical("c"),
        )
    )

    assert [(r.severity_text, r.severity_number) for r in records] == [
        ("DEBUG", SeverityNumber.DEBUG),
        ("INFO", SeverityNumber.INFO),
        ("WARN", SeverityNumber.WARN),
        ("ERROR", SeverityNumber.ERROR),
        ("FATAL", SeverityNumber.FATAL),
    ]


@pytest.mark.parametrize(
    "levelno, expected",
    [
        (0, "UNSPECIFIED"),
        (9, "UNSPECIFIED"),
        (10, "DEBUG"),
        (11, "DEBUG2"),
        (12, "DEBUG3"),
        (13, "DEBUG4"),
        (19, "DEBUG4"),
        (20, "INFO"),
        (25, "INFO4"),
        (30, "WARN"),
        (31, "WARN2"),
        (40, "ERROR"),
        (42, "ERROR3"),
        (50, "FATAL"),
        (53, "FATAL4"),
        (60, "FATAL4"),
    ],
)
def test_std_to_otel(levelno, expected):
    assert _std_to_otel(levelno) == SeverityNumber[expected]
