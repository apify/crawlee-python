from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind

from crawlee.crawlers import BasicCrawlingContext, HttpCrawler, PlaywrightCrawler
from crawlee.otel import CrawlerInstrumentor

if TYPE_CHECKING:
    from collections.abc import Iterator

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


@pytest.mark.parametrize(
    ('crawler_class', 'navigation_span_name'),
    [
        pytest.param(HttpCrawler, 'crawlee.http.makeHttpRequest', id='http-request'),
        pytest.param(PlaywrightCrawler, 'crawlee.browser.navigate', id='browser-navigation'),
    ],
)
async def test_successful_request_spans(
    crawler_class: type[HttpCrawler | PlaywrightCrawler],
    navigation_span_name: str,
    exporter: InMemorySpanExporter,
    server_url: URL,
) -> None:
    """A successful request has three spans, and only the one of the request to the website is a client span."""
    crawler = crawler_class()

    @crawler.router.default_handler
    async def handler(_: BasicCrawlingContext) -> None:
        pass

    await crawler.run([str(server_url)])

    navigation_span, handler_span, request_span, run_span = exporter.get_finished_spans()
    assert navigation_span.name == navigation_span_name
    assert navigation_span.kind is SpanKind.CLIENT
    assert (navigation_span.attributes or {})['url.full'] == str(server_url)
    assert handler_span.name == 'crawlee.crawler.runRequestHandler'
    assert request_span.name == 'crawlee.crawler.handleRequest'
    assert run_span.name == 'crawlee.crawler.run'

    assert navigation_span.parent == handler_span.parent == request_span.context
    assert {span.kind for span in (handler_span, request_span, run_span)} == {SpanKind.INTERNAL}
