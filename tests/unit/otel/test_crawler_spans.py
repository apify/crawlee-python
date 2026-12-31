from __future__ import annotations

from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from crawlee.crawlers import BasicCrawler, BasicCrawlingContext
from crawlee.otel import CrawlerInstrumentor

if TYPE_CHECKING:
    from collections.abc import Iterator

    from opentelemetry.sdk.trace import ReadableSpan


@pytest.fixture
def exporter(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemorySpanExporter]:
    """Instrument the crawlers and return the exporter that receives their spans."""
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr('crawlee.otel.crawler_instrumentor.get_tracer', provider.get_tracer)

    instrumentor = CrawlerInstrumentor()
    instrumentor.instrument()
    yield exporter
    instrumentor.uninstrument()


def get_spans(exporter: InMemorySpanExporter, name: str) -> list[ReadableSpan]:
    return [span for span in exporter.get_finished_spans() if span.name == name]


async def test_run_span_is_parent_of_request_spans(exporter: InMemorySpanExporter) -> None:
    """The run span is the root of the trace and the parent of the span of each request."""
    crawler = BasicCrawler()

    @crawler.router.default_handler
    async def handler(_: BasicCrawlingContext) -> None:
        pass

    await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com'])

    (run_span,) = get_spans(exporter, 'crawlee.crawler.run')
    assert run_span.parent is None
    assert run_span.attributes == {'crawlee.crawler.type': 'BasicCrawler'}
    request_spans = get_spans(exporter, 'crawlee.crawler.handleRequest')
    assert [span.parent for span in request_spans] == [run_span.context, run_span.context]


@pytest.mark.parametrize(
    'use_handlers',
    [
        pytest.param(True, id='with-error-handlers'),
        pytest.param(False, id='without-error-handlers'),
    ],
)
async def test_error_handling_spans(exporter: InMemorySpanExporter, *, use_handlers: bool) -> None:
    """Every failed attempt gets an error handling span, and the last one also a span of the failed request."""
    crawler = BasicCrawler(max_request_retries=1)

    @crawler.router.default_handler
    async def handler(_: BasicCrawlingContext) -> None:
        raise RuntimeError('Handler failed')

    if use_handlers:
        crawler.error_handler(AsyncMock())
        crawler.failed_request_handler(AsyncMock())

    await crawler.run(['https://placeholder.com'])

    handler_spans = get_spans(exporter, 'crawlee.crawler.runRequestHandler')
    assert [span.status.status_code for span in handler_spans] == [StatusCode.ERROR, StatusCode.ERROR]
    assert [(span.attributes or {})['crawlee.request.retry_count'] for span in handler_spans] == [0, 1]

    error_spans = get_spans(exporter, 'crawlee.crawler.requestFunctionErrorHandler')
    assert [(span.attributes or {})['crawlee.request.retry_count'] for span in error_spans] == [0, 1]

    (failed_span,) = get_spans(exporter, 'crawlee.crawler.handleFailedRequestHandler')
    assert failed_span.parent == error_spans[1].context
    assert failed_span.attributes == {
        'crawlee.request.id': 'https://placeholder.com',
        'crawlee.request.retry_count': 1,
        'url.full': 'https://placeholder.com',
        'http.request.method': 'GET',
    }
