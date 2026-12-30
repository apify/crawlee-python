from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode

from crawlee.crawlers import BasicCrawler, BasicCrawlingContext, HttpCrawler, PlaywrightCrawler
from crawlee.otel import CrawlerInstrumentor

if TYPE_CHECKING:
    from collections.abc import Iterator

    from opentelemetry.sdk.trace import ReadableSpan
    from yarl import URL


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


async def test_run_span_is_root_of_request_spans(exporter: InMemorySpanExporter) -> None:
    """The spans of all requests are in the trace of the crawler run."""
    crawler = BasicCrawler()

    @crawler.router.default_handler
    async def handler(_: BasicCrawlingContext) -> None:
        pass

    await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com'])

    (run_span,) = get_spans(exporter, 'crawlee.crawler.run')
    assert run_span.parent is None
    assert run_span.attributes == {'crawlee.crawler.type': 'BasicCrawler'}
    assert len(get_spans(exporter, 'request_handler')) == 2
    assert {span.context.trace_id for span in exporter.get_finished_spans()} == {run_span.context.trace_id}


async def test_error_handling_spans(exporter: InMemorySpanExporter) -> None:
    """The error handler and the failed request handler get spans with the attributes of the request."""
    crawler = BasicCrawler(max_request_retries=1)

    @crawler.router.default_handler
    async def handler(_: BasicCrawlingContext) -> None:
        raise RuntimeError('Handler failed')

    @crawler.error_handler
    async def error_handler(_context: BasicCrawlingContext, _error: Exception) -> None:
        pass

    @crawler.failed_request_handler
    async def failed_request_handler(_context: BasicCrawlingContext, _error: Exception) -> None:
        pass

    await crawler.run(['https://placeholder.com'])

    handler_spans = get_spans(exporter, 'request_handler')
    assert [span.status.status_code for span in handler_spans] == [StatusCode.ERROR, StatusCode.ERROR]
    assert [(span.attributes or {})['crawlee.request.retry_count'] for span in handler_spans] == [0, 1]

    assert len(get_spans(exporter, 'error_handler')) == 1
    (failed_span,) = get_spans(exporter, 'failed_request_handler')
    assert failed_span.attributes == {
        'crawlee.request.id': 'https://placeholder.com',
        'crawlee.request.retry_count': 1,
        'url.full': 'https://placeholder.com',
        'http.request.method': 'GET',
    }


async def test_no_error_handling_spans_without_handlers(exporter: InMemorySpanExporter) -> None:
    """A crawler without error handlers creates no spans for them."""
    crawler = BasicCrawler(max_request_retries=1)

    @crawler.router.default_handler
    async def handler(_: BasicCrawlingContext) -> None:
        raise RuntimeError('Handler failed')

    await crawler.run(['https://placeholder.com'])

    assert get_spans(exporter, 'error_handler') == []
    assert get_spans(exporter, 'failed_request_handler') == []


@pytest.mark.parametrize(
    ('crawler_class', 'span_name'),
    [
        pytest.param(HttpCrawler, '_make_http_request, action', id='http-request'),
        pytest.param(PlaywrightCrawler, '_navigate, action', id='browser-navigation'),
    ],
)
async def test_navigation_span_is_client_span(
    crawler_class: type[HttpCrawler | PlaywrightCrawler],
    span_name: str,
    exporter: InMemorySpanExporter,
    server_url: URL,
) -> None:
    """Only the span of the request to the website has the client kind."""
    crawler = crawler_class()

    @crawler.router.default_handler
    async def handler(_: BasicCrawlingContext) -> None:
        pass

    await crawler.run([str(server_url)])

    client_spans = [span for span in exporter.get_finished_spans() if span.kind is SpanKind.CLIENT]
    assert [span.name for span in client_spans] == [span_name]
    assert (client_spans[0].attributes or {})['url.full'] == str(server_url)
