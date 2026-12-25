from __future__ import annotations

import sys
from unittest.mock import AsyncMock, patch

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import Span, StatusCode, get_current_span

from crawlee.crawlers import BasicCrawler
from crawlee.otel import crawler_instrumentor


def test_import_error_handled() -> None:
    blocked = {
        mod_name: None
        for mod_name in sys.modules
        if mod_name == 'opentelemetry' or mod_name.startswith('opentelemetry.')
    }
    with patch.dict('sys.modules', blocked):
        sys.modules.pop('crawlee.otel.crawler_instrumentor', None)
        with pytest.raises(ImportError):
            from crawlee.otel.crawler_instrumentor import CrawlerInstrumentor  # noqa: F401 PLC0415


async def test_handled_error_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    """The span of the context pipeline records an error that the error handler handles inside it."""
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(crawler_instrumentor, 'get_tracer', provider.get_tracer)
    handler_spans = list[Span]()
    crawler = BasicCrawler(
        max_request_retries=1, request_handler=AsyncMock(side_effect=[RuntimeError('Arbitrary crash'), None])
    )
    crawler.error_handler(AsyncMock(side_effect=lambda *_: handler_spans.append(get_current_span())))

    instrumentor = crawler_instrumentor.CrawlerInstrumentor()
    instrumentor.instrument()
    try:
        await crawler.run(['https://a.placeholder.com'])
    finally:
        instrumentor.uninstrument()

    failed_span, successful_span = [span for span in exporter.get_finished_spans() if span.name == 'ContextPipeline']
    assert [span.get_span_context() for span in handler_spans] == [failed_span.get_span_context()]
    assert failed_span.status.status_code == StatusCode.ERROR
    assert [event.name for event in failed_span.events] == ['exception']
    assert successful_span.status.status_code == StatusCode.UNSET
