from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, Mock

import pytest
from bs4 import BeautifulSoup
from typing_extensions import override

from crawlee.crawlers import (
    AbstractHttpCrawler,
    AbstractHttpParser,
    BeautifulSoupCrawler,
    HttpCrawler,
    HttpCrawlingContext,
    ParselCrawler,
)
from crawlee.http_clients import HttpResponse, IHttpClient

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence

    from crawlee._types import BasicCrawlingContext, PageSnapshot

_TEXT = 'Příliš žluťoučký kůň'
_URL = 'https://example.com/'


class _TextParser(AbstractHttpParser[str, str]):
    """Parser implementing only the abstract methods, which keeps the text as it is."""

    @override
    async def parse(self, response: HttpResponse) -> str:
        return await self.parse_text((await response.read()).decode('utf-8', 'replace'))

    @override
    async def parse_text(self, text: str) -> str:
        return text

    @override
    async def select(self, parsed_content: str, selector: str) -> Sequence[str]:
        return []

    @override
    def is_matching_selector(self, parsed_content: str, selector: str) -> bool:
        return False

    @override
    def find_links(self, parsed_content: str, selector: str, *, attribute: str) -> Iterable[str]:
        return []


@pytest.fixture(params=[pytest.param(ParselCrawler, id='parsel'), pytest.param(BeautifulSoupCrawler, id='soup')])
def crawler_class(request: pytest.FixtureRequest) -> Callable[..., AbstractHttpCrawler]:
    return request.param


def mock_http_client(body: bytes, content_type: str | None = 'text/html') -> AsyncMock:
    """Build an HTTP client that gives the same response to every request."""
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.return_value = Mock(
        spec=HttpResponse,
        status_code=200,
        headers={'content-type': content_type} if content_type else {},
        url=_URL,
        read=AsyncMock(return_value=body),
    )
    return http_client


async def crawl(crawler: Any) -> Any:
    """Crawl one page and return the crawling context passed to the request handler."""
    contexts = []

    @crawler.router.default_handler
    async def handler(context: Any) -> None:
        contexts.append(context)

    await crawler.run([_URL])
    assert len(contexts) == 1
    return contexts[0]


def get_title(context: Any) -> str:
    """Get the title of the parsed page."""
    if isinstance(context.parsed_content, BeautifulSoup):
        return context.parsed_content.title.text
    return context.parsed_content.css('title::text').get()


@pytest.mark.parametrize(
    ('options', 'encoding', 'content_type', 'head'),
    [
        pytest.param({'suggest_response_encoding': 'cp1250'}, 'cp1250', 'text/html', '', id='suggested'),
        pytest.param({'suggest_response_encoding': 'cp1250'}, 'cp1250', None, '', id='suggested-no-content-type'),
        pytest.param(
            {'suggest_response_encoding': 'cp1250'},
            'cp1250',
            'text/html; charset=nonsense',
            '',
            id='suggested-unknown-charset',
        ),
        pytest.param(
            {'suggest_response_encoding': 'cp1250'},
            'utf-8',
            'text/html; charset=utf-8',
            '',
            id='header-over-suggested',
        ),
        pytest.param(
            {'suggest_response_encoding': 'cp1250'},
            'utf-8',
            'text/html',
            '<meta charset="utf-8">',
            id='meta-over-suggested',
        ),
        pytest.param({'suggest_response_encoding': 'cp1250'}, 'utf-8-sig', 'text/html', '', id='bom-over-suggested'),
        pytest.param({'force_response_encoding': 'cp1250'}, 'cp1250', 'text/html', '', id='forced'),
        pytest.param(
            {'force_response_encoding': 'cp1250'},
            'cp1250',
            'text/html; charset=iso-8859-1',
            '',
            id='forced-over-header',
        ),
        pytest.param(
            {'force_response_encoding': 'cp1250'},
            'cp1250',
            'text/html',
            '<meta charset="utf-8">',
            id='forced-over-meta',
        ),
        pytest.param(
            {'force_response_encoding': 'cp1250', 'suggest_response_encoding': 'utf-8'},
            'cp1250',
            'text/html',
            '',
            id='forced-over-suggested',
        ),
        pytest.param({'force_response_encoding': 'mac_latin2'}, 'mac_latin2', 'text/html', '', id='python-codec'),
    ],
)
async def test_page_read_in_the_configured_encoding(
    crawler_class: Callable[..., AbstractHttpCrawler],
    options: dict[str, str],
    encoding: str,
    content_type: str | None,
    head: str,
) -> None:
    """The parsed content is decoded with the forced, the declared or the suggested encoding, in this order."""
    body = f'<html><head>{head}<title>{_TEXT}</title></head></html>'.encode(encoding)

    context = await crawl(crawler_class(http_client=mock_http_client(body, content_type), **options))

    assert get_title(context) == _TEXT
    assert await context.http_response.read() == body


async def test_form_submitted_in_the_configured_encoding(crawler_class: Callable[..., AbstractHttpCrawler]) -> None:
    """A form is submitted in the encoding its page was read in, with its values intact."""
    body = '<form id="search"><input name="q" value="kůň"></form>'.encode('cp1250')
    crawler = crawler_class(
        http_client=mock_http_client(body, 'text/html; charset=utf-8'), force_response_encoding='cp1250'
    )

    context = await crawl(crawler)
    requests = await context.extract_form_requests(selector='#search')

    assert [request.url for request in requests] == ['https://example.com/?q=k%F9%F2']


@pytest.mark.parametrize(
    ('options', 'content_type'),
    [
        pytest.param({'suggest_response_encoding': 'cp1250'}, 'text/html', id='suggested'),
        pytest.param({'force_response_encoding': 'cp1250'}, 'text/html; charset=utf-8', id='forced'),
    ],
)
async def test_error_snapshot_uses_the_configured_encoding(options: dict[str, Any], content_type: str) -> None:
    """The snapshot of a page whose request handler failed is decoded with the configured encoding."""
    http_client = mock_http_client(_TEXT.encode('cp1250'), content_type)
    crawler = HttpCrawler(http_client=http_client, max_request_retries=0, **options)
    snapshots: list[PageSnapshot] = []

    @crawler.router.default_handler
    async def handler(_context: HttpCrawlingContext) -> None:
        raise RuntimeError('Handler failed')

    @crawler.failed_request_handler
    async def failed_handler(context: BasicCrawlingContext, _error: Exception) -> None:
        snapshots.append(await context.get_snapshot())

    await crawler.run([_URL])

    assert [snapshot.html for snapshot in snapshots] == [_TEXT]


async def test_http_crawler_keeps_the_raw_body() -> None:
    """`HttpCrawler` passes the raw body to the handler even if an encoding is forced."""
    body = _TEXT.encode('cp1250')

    context = await crawl(HttpCrawler(http_client=mock_http_client(body), force_response_encoding='cp1250'))

    assert context.parsed_content == body


async def test_custom_parser_gets_the_decoded_text() -> None:
    """A parser that implements only the abstract methods gets the text decoded with the configured encoding."""
    crawler_class: Any = AbstractHttpCrawler.create_parsed_http_crawler_class(_TextParser())
    crawler = crawler_class(http_client=mock_http_client(_TEXT.encode('cp1250')), suggest_response_encoding='cp1250')

    context = await crawl(crawler)

    assert context.parsed_content == _TEXT


def test_both_encodings_set_logs_warning(caplog: pytest.LogCaptureFixture) -> None:
    """Setting both options logs a warning that the forced encoding is used."""
    with caplog.at_level(logging.WARNING):
        HttpCrawler(suggest_response_encoding='utf-8', force_response_encoding='windows-1250')

    assert 'Using the forced encoding windows-1250' in caplog.text


@pytest.mark.parametrize(
    'option',
    [
        pytest.param('suggest_response_encoding', id='suggested'),
        pytest.param('force_response_encoding', id='forced'),
    ],
)
@pytest.mark.parametrize(
    'encoding',
    [
        pytest.param('nonsense', id='unknown'),
        pytest.param('base64', id='not-text'),
        pytest.param('', id='empty'),
    ],
)
def test_unknown_encoding_rejected(option: str, encoding: str) -> None:
    """An encoding that can't decode text is rejected when the crawler is created."""
    options: dict[str, Any] = {option: encoding}

    with pytest.raises(ValueError, match='Unknown encoding'):
        HttpCrawler(**options)
