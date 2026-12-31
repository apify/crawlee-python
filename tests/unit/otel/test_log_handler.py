from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import TYPE_CHECKING

import pytest
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import InMemoryLogRecordExporter, SimpleLogRecordProcessor
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider

from crawlee.errors import SessionError
from crawlee.otel import CrawlerInstrumentor

if TYPE_CHECKING:
    from collections.abc import Generator

logger = logging.getLogger('crawlee.test')


@pytest.fixture
def exporter(monkeypatch: pytest.MonkeyPatch) -> InMemoryLogRecordExporter:
    """Return the exporter that receives the forwarded log records."""
    exporter = InMemoryLogRecordExporter()
    provider = LoggerProvider()
    provider.add_log_record_processor(SimpleLogRecordProcessor(exporter))
    monkeypatch.setattr('crawlee.otel._log_handler.get_logger', provider.get_logger)
    return exporter


@contextmanager
def instrumented_crawlee(*, log_instrumentation: bool = True) -> Generator[None]:
    instrumentor = CrawlerInstrumentor(request_handling_instrumentation=False, log_instrumentation=log_instrumentation)
    instrumentor.instrument()
    try:
        yield
    finally:
        instrumentor.uninstrument()


def test_log_record_is_forwarded(exporter: InMemoryLogRecordExporter) -> None:
    """A log record keeps its logger name, message, severity and extra fields, and belongs to the current span."""
    tracer = TracerProvider().get_tracer(__name__)
    with instrumented_crawlee(), tracer.start_as_current_span('span') as span:
        logger.warning('Retrying %s', 'request', extra={'retry_count': 1})

    (log,) = exporter.get_finished_logs()
    assert log.instrumentation_scope is not None
    assert log.instrumentation_scope.name == 'crawlee.test'
    assert log.log_record.body == 'Retrying request'
    assert log.log_record.severity_text == 'WARNING'
    assert log.log_record.severity_number is not None
    assert log.log_record.severity_number.name == 'WARN'
    assert log.log_record.attributes == {'retry_count': 1}
    assert log.log_record.trace_id == span.get_span_context().trace_id


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(ValueError('Wrong value'), id='builtin-exception'),
        pytest.param(SessionError('Blocked'), id='crawlee-exception'),
    ],
)
def test_exception_is_forwarded(error: Exception, exporter: InMemoryLogRecordExporter) -> None:
    """The exception of a log record has the same attributes as the exception event of a span."""
    tracer = TracerProvider().get_tracer(__name__)
    span = tracer.start_span('span')
    with instrumented_crawlee():
        try:
            raise error
        except type(error) as caught_error:
            span.record_exception(caught_error)
            logger.exception('Request failed')

    (log,) = exporter.get_finished_logs()
    assert isinstance(span, ReadableSpan)
    event_attributes = dict(span.events[0].attributes or {})
    del event_attributes['exception.escaped']
    assert log.log_record.attributes == event_attributes


@pytest.mark.parametrize(
    ('level', 'severity'),
    [
        pytest.param(5, 'DEBUG', id='below-debug'),
        pytest.param(logging.DEBUG, 'DEBUG', id='debug'),
        pytest.param(25, 'INFO', id='between-info-and-warning'),
        pytest.param(logging.ERROR, 'ERROR', id='error'),
        pytest.param(60, 'FATAL', id='above-critical'),
    ],
)
def test_level_is_mapped_to_severity(
    level: int, severity: str, exporter: InMemoryLogRecordExporter, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A custom level gets the severity of the closest standard level below it."""
    monkeypatch.setattr(logger, 'level', 1)
    with instrumented_crawlee():
        logger.log(level, 'Message')

    (log,) = exporter.get_finished_logs()
    assert log.log_record.severity_number is not None
    assert log.log_record.severity_number.name == severity


def test_uninstrument_stops_forwarding(exporter: InMemoryLogRecordExporter) -> None:
    """No log records are forwarded after the crawler instrumentation is removed."""
    with instrumented_crawlee():
        pass
    logger.error('Message')

    assert exporter.get_finished_logs() == ()


def test_log_instrumentation_can_be_disabled(exporter: InMemoryLogRecordExporter) -> None:
    """No log records are forwarded when `log_instrumentation` is `False`."""
    with instrumented_crawlee(log_instrumentation=False):
        logger.error('Message')

    assert exporter.get_finished_logs() == ()
