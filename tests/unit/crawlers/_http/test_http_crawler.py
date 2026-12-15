from __future__ import annotations

from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, Mock

import pytest

from crawlee.crawlers import HttpCrawler
from crawlee.http_clients import HttpClient, HttpCrawlingResult
from crawlee.sessions import SessionPool
from crawlee.statistics import Statistics
from tests._utils import open_throttler_held_until_reclaim

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from crawlee.crawlers import HttpCrawlingContext


@pytest.fixture
async def crawler_without_retries(
    mock_request_handler: Callable[[HttpCrawlingContext], Awaitable[None]],
) -> HttpCrawler:
    return HttpCrawler(
        request_handler=mock_request_handler,
        retry_on_blocked=False,
        max_request_retries=0,
    )


def test_default_logger() -> None:
    assert HttpCrawler().log.name == 'HttpCrawler'


def crawl_result(status_code: int) -> HttpCrawlingResult:
    """Build an HTTP client result with the given status code and an empty body."""
    return HttpCrawlingResult(http_response=Mock(status_code=status_code, headers={}, read=AsyncMock(return_value=b'')))


@pytest.mark.parametrize(
    'crawler_kwargs',
    [
        pytest.param({}, id='default'),
        pytest.param({'retry_on_blocked': False}, id='no-retry-on-blocked'),
        pytest.param({'ignore_http_error_status_codes': {429}}, id='ignored-429'),
    ],
)
async def test_throttled_429_is_deferred(crawler_kwargs: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    """A throttled 429 is retried later without spending a retry, a session rotation or session reputation."""
    throttler = await open_throttler_held_until_reclaim(monkeypatch)
    http_client = AsyncMock(spec=HttpClient)
    http_client.crawl.side_effect = [crawl_result(429), crawl_result(200)]
    failed_request_handler = AsyncMock()
    crawler = HttpCrawler(
        http_client=http_client,
        request_manager=throttler,
        session_pool=SessionPool(max_pool_size=1),
        max_request_retries=0,
        max_session_rotations=0,
        **crawler_kwargs,
    )
    crawler.failed_request_handler(failed_request_handler)
    handled: list[HttpCrawlingContext] = []

    @crawler.router.default_handler
    async def handler(context: HttpCrawlingContext) -> None:
        handled.append(context)

    await crawler.run(['https://throttled.placeholder.com/page'])

    assert [context.http_response.status_code for context in handled] == [200]
    failed_request_handler.assert_not_called()
    request = handled[0].request
    assert request.retry_count == 0
    assert (request.session_rotation_count or 0) == 0
    session = handled[0].session
    assert session is not None
    assert session.error_score == 0
    assert session.is_usable


@pytest.mark.parametrize(
    ('body', 'content_type', 'expected_html'),
    [
        pytest.param(b'<p>caf\xc3\xa9</p>', 'text/html', '<p>café</p>', id='undeclared-utf-8'),
        pytest.param(b'<p>caf\xe9</p>', 'text/html; charset=iso-8859-1', '<p>café</p>', id='charset-in-header'),
        pytest.param(
            b'<meta charset="windows-1252"><p>caf\xe9</p>',
            'text/html',
            '<meta charset="windows-1252"><p>café</p>',
            id='charset-in-meta',
        ),
        pytest.param(b'\xef\xbb\xbf<p>hi</p>', 'text/html', '<p>hi</p>', id='utf-8-bom'),
        pytest.param(b'\x89PNG\r\n\x1a\n\x00\xff\xfe', 'image/png', None, id='binary'),
    ],
)
async def test_get_snapshot_decodes_the_page_charset(body: bytes, content_type: str, expected_html: str | None) -> None:
    """The HTML snapshot is decoded with the page charset, and a body that is not text gives no HTML."""
    http_client = AsyncMock(spec=HttpClient)
    http_client.crawl.return_value = HttpCrawlingResult(
        http_response=Mock(status_code=200, headers={'content-type': content_type}, read=AsyncMock(return_value=body))
    )
    snapshots = []

    async def request_handler(context: HttpCrawlingContext) -> None:
        snapshots.append(await context.get_snapshot())

    crawler = HttpCrawler(http_client=http_client, request_handler=request_handler)
    await crawler.run(['https://example.com/'])

    assert len(snapshots) == 1
    assert snapshots[0].html == expected_html


@pytest.mark.parametrize(
    ('body', 'content_type', 'expected_snapshots'),
    [
        pytest.param(b'<p>caf\xe9</p>', 'text/html; charset=iso-8859-1', ['<p>café</p>'], id='latin-1-page'),
        pytest.param(b'\x89PNG\r\n\x1a\n\x00\xff\xfe', 'image/png', [], id='binary-page'),
    ],
)
async def test_error_snapshot_of_a_non_utf_8_page(
    body: bytes, content_type: str, expected_snapshots: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    """An error snapshot keeps the HTML of a non-UTF-8 page and skips a binary one, without failing to capture."""
    http_client = AsyncMock(spec=HttpClient)
    http_client.crawl.return_value = HttpCrawlingResult(
        http_response=Mock(status_code=200, headers={'content-type': content_type}, read=AsyncMock(return_value=body))
    )
    crawler = HttpCrawler(
        http_client=http_client,
        request_handler=AsyncMock(side_effect=RuntimeError('handler failed')),
        statistics=Statistics.with_default_state(save_error_snapshots=True),
        max_request_retries=0,
    )

    await crawler.run(['https://example.com/'])

    kvs = await crawler.get_key_value_store()
    snapshots = [
        await kvs.get_value(key.key) async for key in kvs.iterate_keys() if key.key.startswith('ERROR_SNAPSHOT')
    ]
    assert snapshots == expected_snapshots
    assert 'Error when trying to collect error snapshot' not in caplog.text
