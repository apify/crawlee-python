from __future__ import annotations

import logging
import traceback
from typing import TYPE_CHECKING, Any

from opentelemetry.semconv.attributes.exception_attributes import (
    EXCEPTION_MESSAGE,
    EXCEPTION_STACKTRACE,
    EXCEPTION_TYPE,
)
from typing_extensions import override

from crawlee._log_config import CrawleeLogFormatter

try:
    from opentelemetry.logs import LogRecord, SeverityNumber, get_logger
except ImportError:
    # The public module exists since `opentelemetry-api` 1.46.
    from opentelemetry._logs import LogRecord, SeverityNumber, get_logger

if TYPE_CHECKING:
    from collections.abc import Mapping

_SEVERITY_NUMBERS = {
    logging.DEBUG: SeverityNumber.DEBUG,
    logging.INFO: SeverityNumber.INFO,
    logging.WARNING: SeverityNumber.WARN,
    logging.ERROR: SeverityNumber.ERROR,
    logging.CRITICAL: SeverityNumber.FATAL,
}

# `logging.Formatter` stores these on the record, so they show up next to the `extra` fields.
_NON_EXTRA_FIELDS = {*vars(CrawleeLogFormatter.empty_record), 'message', 'asctime'}


class OtelLogHandler(logging.Handler):
    """Logging handler that forwards the log records to the global OpenTelemetry logger provider."""

    @override
    def emit(self, record: logging.LogRecord) -> None:
        try:
            get_logger(record.name).emit(
                LogRecord(
                    timestamp=int(record.created * 1e9),
                    severity_text=record.levelname,
                    severity_number=self._get_severity_number(record.levelno),
                    body=record.getMessage(),
                    attributes=self._get_attributes(record),
                )
            )
        except Exception:
            self.handleError(record)

    @staticmethod
    def _get_severity_number(level: int) -> SeverityNumber:
        """Return the severity of the closest standard level that is not above `level`."""
        standard_level = min(max(level // 10 * 10, logging.DEBUG), logging.CRITICAL)
        return _SEVERITY_NUMBERS[standard_level]

    @staticmethod
    def _get_exception_type_name(exception_type: type[BaseException]) -> str:
        """Return the same name that the OpenTelemetry SDK uses in the exception events of spans."""
        if exception_type.__module__ == 'builtins':
            return exception_type.__qualname__
        return f'{exception_type.__module__}.{exception_type.__qualname__}'

    @classmethod
    def _get_attributes(cls, record: logging.LogRecord) -> Mapping[str, Any]:
        """Return the `extra` fields of the record and the details of its exception."""
        attributes = {key: value for key, value in vars(record).items() if key not in _NON_EXTRA_FIELDS}

        if record.exc_info and record.exc_info[0] is not None:
            attributes[EXCEPTION_TYPE] = cls._get_exception_type_name(record.exc_info[0])
            attributes[EXCEPTION_MESSAGE] = str(record.exc_info[1])
            attributes[EXCEPTION_STACKTRACE] = ''.join(traceback.format_exception(*record.exc_info))

        return attributes
