#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
"""A logging handler for opentelemetry-sdk 1.46.0 and later, which removed the SDK's LoggingHandler.

It creates the same log records as the LoggingHandler of opentelemetry-sdk 1.45, so that the logs
collected into the event table don't change when opentelemetry is upgraded. Only import this module
when the SDK has no LoggingHandler: it uses the opentelemetry.logs API, added in 1.46.0.
"""
import logging
import threading
import traceback
from collections.abc import Mapping, Sequence
from time import time_ns
from types import NoneType
from typing import Optional

from opentelemetry.context import get_current
from opentelemetry.logs import (
    Logger,
    LoggerProvider,
    LogRecord,
    NoOpLogger,
    SeverityNumber,
    get_logger,
    get_logger_provider,
)
from opentelemetry.semconv.attributes import code_attributes, exception_attributes

# logging.LogRecord attributes that are not copied into the log record attributes.
_RESERVED_ATTRS = frozenset(
    (
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "getMessage",
        "levelname",
        "levelno",
        "lineno",
        "message",
        "module",
        "msecs",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "taskName",
        "thread",
        "threadName",
    )
)

_SEVERITY_NAMES = ("DEBUG", "INFO", "WARN", "ERROR", "FATAL")

# Python level names that differ from the OpenTelemetry severity text.
_SEVERITY_TEXT = {"WARNING": "WARN", "CRITICAL": "FATAL"}


def _std_to_otel(levelno: int) -> SeverityNumber:
    # DEBUG (10) maps to DEBUG, 11 to DEBUG2, 12 to DEBUG3 and 13-19 to DEBUG4; likewise for the
    # other levels up to FATAL4 (53).
    if levelno < 10:
        return SeverityNumber.UNSPECIFIED
    if levelno > 53:
        return SeverityNumber.FATAL4
    base, offset = divmod(levelno, 10)
    suffix = "" if offset == 0 else str(min(offset + 1, 4))
    return SeverityNumber[_SEVERITY_NAMES[base - 1] + suffix]


class LoggingHandler(logging.Handler):
    """Sends records of the logging module to an OpenTelemetry logger provider."""

    def __init__(
        self,
        level: int = logging.NOTSET,
        logger_provider: Optional[LoggerProvider] = None,
    ) -> None:
        super().__init__(level=level)
        self._logger_provider = logger_provider or get_logger_provider()

    @staticmethod
    def _get_attributes(record: logging.LogRecord) -> dict:
        attributes = {k: v for k, v in vars(record).items() if k not in _RESERVED_ATTRS}
        attributes[code_attributes.CODE_FILE_PATH] = record.pathname
        attributes[code_attributes.CODE_FUNCTION_NAME] = record.funcName
        attributes[code_attributes.CODE_LINE_NUMBER] = record.lineno
        if record.exc_info:
            exctype, value, tb = record.exc_info
            if exctype is not None:
                attributes[exception_attributes.EXCEPTION_TYPE] = exctype.__name__
            if value is not None and value.args:
                attributes[exception_attributes.EXCEPTION_MESSAGE] = str(value.args[0])
            if tb is not None:
                attributes[exception_attributes.EXCEPTION_STACKTRACE] = "".join(
                    traceback.format_exception(*record.exc_info)
                )
        return attributes

    def _translate(self, record: logging.LogRecord) -> LogRecord:
        if self.formatter:
            body = self.format(record)
        elif not record.args and not isinstance(record.msg, str):
            # Keep values that a log record body can hold (such as a dict) instead of
            # converting them to a string.
            body = (
                record.msg
                if isinstance(
                    record.msg,
                    (NoneType, bool, bytes, int, float, str, Sequence, Mapping),
                )
                else str(record.msg)
            )
        else:
            body = record.getMessage()
        return LogRecord(
            timestamp=int(record.created * 1e9),
            observed_timestamp=time_ns(),
            context=get_current() or None,
            severity_text=_SEVERITY_TEXT.get(record.levelname, record.levelname),
            severity_number=_std_to_otel(record.levelno),
            body=body,
            attributes=self._get_attributes(record),
        )

    def emit(self, record: logging.LogRecord) -> None:
        logger: Logger = get_logger(record.name, logger_provider=self._logger_provider)
        if not isinstance(logger, NoOpLogger):
            logger.emit(self._translate(record))

    def flush(self) -> None:
        force_flush = getattr(self._logger_provider, "force_flush", None)
        if callable(force_flush):
            # Flush in another thread to avoid a deadlock when this is called while the
            # provider is exporting (see open-telemetry/opentelemetry-python#4636).
            threading.Thread(target=force_flush).start()
