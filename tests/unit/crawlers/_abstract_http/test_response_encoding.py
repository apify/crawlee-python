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
from crawlee.crawlers._beautifulsoup._beautifulsoup_parser import BeautifulSoupParser
from crawlee.crawlers._parsel._parsel_parser import ParselParser
from crawlee.http_clients import HttpResponse, IHttpClient

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence

    from crawlee._types import BasicCrawlingContext, PageSnapshot

_TEXT = 'Příliš žluťoučký kůň'
# In `cp866`, BeautifulSoup doesn't guess the encoding of this text on its own.
_CYRILLIC_TEXT = 'Привет, мир'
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
        pytest.param({'suggest_response_encoding': 'cp866'}, 'cp866', 'text/html', '', id='suggested'),
        pytest.param({'suggest_response_encoding': 'cp866'}, 'cp866', None, '', id='suggested-no-content-type'),
        pytest.param(
            {'suggest_response_encoding': 'cp866'},
            'cp866',
            'text/html; charset=nonsense',
            '',
            id='suggested-unknown-charset',
        ),
        pytest.param(
            {'suggest_response_encoding': 'cp866'},
            'utf-8',
            'text/html; charset=utf-8',
            '',
            id='header-over-suggested',
        ),
        pytest.param(
            {'suggest_response_encoding': 'cp866'},
            'utf-8',
            'text/html',
            '<meta charset="utf-8">',
            id='meta-over-suggested',
        ),
        pytest.param({'suggest_response_encoding': 'cp866'}, 'utf-8-sig', 'text/html', '', id='bom-over-suggested'),
        pytest.param({'force_response_encoding': 'cp866'}, 'cp866', 'text/html', '', id='forced'),
        pytest.param(
            {'force_response_encoding': 'cp866'},
            'cp866',
            'text/html; charset=iso-8859-1',
            '',
            id='forced-over-header',
        ),
        pytest.param(
            {'force_response_encoding': 'cp866'},
            'cp866',
            'text/html',
            '<meta charset="utf-8">',
            id='forced-over-meta',
        ),
        pytest.param(
            {'force_response_encoding': 'cp866', 'suggest_response_encoding': 'utf-8'},
            'cp866',
            'text/html',
            '',
            id='forced-over-suggested',
        ),
        pytest.param({'force_response_encoding': 'mac_cyrillic'}, 'mac_cyrillic', 'text/html', '', id='python-codec'),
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
    body = f'<html><head>{head}<title>{_CYRILLIC_TEXT}</title></head></html>'.encode(encoding)

    context = await crawl(crawler_class(http_client=mock_http_client(body, content_type), **options))

    assert get_title(context) == _CYRILLIC_TEXT
    assert await context.http_response.read() == body


@pytest.mark.parametrize(
    ('options', 'encoding', 'content_type', 'expected_value'),
    [
        pytest.param({'suggest_response_encoding': 'cp866'}, 'cp866', 'text/html', '%AC%A8%E0', id='suggested'),
        pytest.param(
            {'suggest_response_encoding': 'cp866'},
            'utf-8',
            'text/html; charset=utf-8',
            '%D0%BC%D0%B8%D1%80',
            id='header-over-suggested',
        ),
        pytest.param(
            {'force_response_encoding': 'cp866'}, 'cp866', 'text/html; charset=utf-8', '%AC%A8%E0', id='forced'
        ),
        pytest.param(
            {'force_response_encoding': 'utf-8-sig'},
            'utf-8-sig',
            'text/html',
            '%D0%BC%D0%B8%D1%80',
            id='utf-8-with-bom',
        ),
        pytest.param({'force_response_encoding': 'utf-32'}, 'utf-32', 'text/html', '%D0%BC%D0%B8%D1%80', id='utf-32'),
    ],
)
async def test_form_submitted_in_the_configured_encoding(
    crawler_class: Callable[..., AbstractHttpCrawler],
    options: dict[str, str],
    encoding: str,
    content_type: str,
    expected_value: str,
) -> None:
    """A form is submitted in the encoding its page was read in, with its values intact and no BOM."""
    body = '<form id="search"><input name="q" value="мир"></form>'.encode(encoding)

    context = await crawl(crawler_class(http_client=mock_http_client(body, content_type), **options))
    # BeautifulSoup guesses an encoding on its own. Even with a wrong guess, the value from the page is submitted as the
    # same bytes, but the added value isn't.
    requests = await context.extract_form_requests(selector='#search', fields={'added': 'мир'})

    assert [request.url for request in requests] == [f'https://example.com/?q={expected_value}&added={expected_value}']


@pytest.mark.parametrize(
    ('options', 'content_type'),
    [
        pytest.param({'suggest_response_encoding': 'cp1250'}, 'text/html', id='suggested'),
        pytest.param({'force_response_encoding': 'cp1250'}, 'text/html; charset=utf-8', id='forced'),
        pytest.param({'suggest_response_encoding': 'cp1250'}, None, id='suggested-no-content-type'),
        pytest.param({'force_response_encoding': 'cp1250'}, None, id='forced-no-content-type'),
        pytest.param({'force_response_encoding': 'cp1250'}, 'text/plain', id='forced-plain-text'),
    ],
)
async def test_error_snapshot_uses_the_configured_encoding(options: dict[str, Any], content_type: str | None) -> None:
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


@pytest.mark.parametrize(
    ('crawler_class', 'parser_class'),
    [
        pytest.param(ParselCrawler, ParselParser, id='parsel'),
        pytest.param(BeautifulSoupCrawler, BeautifulSoupParser, id='soup'),
    ],
    indirect=['crawler_class'],
)
@pytest.mark.parametrize(
    'options',
    [
        pytest.param({'suggest_response_encoding': 'cp866'}, id='suggested'),
        pytest.param({'force_response_encoding': 'cp866'}, id='forced'),
    ],
)
async def test_overridden_parse_is_called(
    crawler_class: Callable[..., AbstractHttpCrawler],
    parser_class: type[AbstractHttpParser],
    options: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A parser that overrides only `parse` still has it called, with a response it can read as UTF-8."""
    responses = []
    original_parse = parser_class.parse

    async def parse(self: AbstractHttpParser, response: HttpResponse) -> Any:
        responses.append(response)
        return await original_parse(self, response)

    monkeypatch.setattr(parser_class, 'parse', parse)
    body = f'<title>{_CYRILLIC_TEXT}</title>'.encode('cp866')

    context = await crawl(crawler_class(http_client=mock_http_client(body), **options))

    assert get_title(context) == _CYRILLIC_TEXT
    assert len(responses) == 1
    assert (await responses[0].read()).decode('utf-8') == f'<title>{_CYRILLIC_TEXT}</title>'
    assert responses[0].headers['content-type'] == 'text/html; charset=utf-8'
    assert responses[0].url == _URL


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
