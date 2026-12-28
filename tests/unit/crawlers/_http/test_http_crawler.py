from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import ANY, AsyncMock, Mock, call

import pytest

from crawlee.configuration import Configuration
from crawlee.crawlers import HttpCrawler, HttpCrawlingContext
from crawlee.errors import HttpClientStatusCodeError, NonRetryableError, SessionError
from crawlee.http_clients import HttpResponse, IHttpClient
from crawlee.request_loaders import RateLimitedSignal, RequestList, RequestManagerTandem
from crawlee.sessions import Session, SessionPool
from crawlee.statistics import Statistics
from crawlee.statistics._error_tracker import ErrorTracker
from tests._utils import PlainHttpClient, open_throttler_held_until_reclaim

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from crawlee.crawlers import BasicCrawlingContext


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
    """The default crawler logger is named after the crawler class, under `crawlee.crawlers`."""
    assert HttpCrawler().log.name == 'crawlee.crawlers.HttpCrawler'


def mock_response(status_code: int, url: str) -> Mock:
    """Build an HTTP response with the given status code and an empty body."""
    return Mock(spec=HttpResponse, status_code=status_code, headers={}, url=url, read=AsyncMock(return_value=b''))


@pytest.mark.parametrize(
    ('status_code', 'expected_handler_calls'),
    [
        pytest.param(200, [call(closed=False)], id='handled'),
        pytest.param(500, [], id='error-status'),
    ],
)
async def test_navigation_response_closed_after_request(*, status_code: int, expected_handler_calls: list) -> None:
    """Test that the response of the navigation request stays open in the handler and is closed after the request."""
    url = 'https://a.placeholder.com'
    response = mock_response(status_code, url)
    http_client = PlainHttpClient()
    http_client.send.return_value = response
    crawler = HttpCrawler(http_client=http_client, max_request_retries=0)
    handler_call = Mock()

    @crawler.router.default_handler
    async def handler(_context: HttpCrawlingContext) -> None:
        handler_call(closed=response.aclose.called)

    async with http_client:
        await crawler.run([url])

    assert handler_call.call_args_list == expected_handler_calls
    response.aclose.assert_awaited_once()


async def test_body_read_bound_by_navigation_timeout() -> None:
    """Test that reading the body of the navigation response fails once the navigation timeout runs out."""
    url = 'https://a.placeholder.com'
    response = mock_response(200, url)
    response.read.side_effect = asyncio.Event().wait
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.return_value = response
    crawler = HttpCrawler(
        http_client=http_client,
        navigation_timeout=timedelta(milliseconds=100),
        max_request_retries=0,
    )
    handler = AsyncMock()
    crawler.router.default_handler(handler)
    failed_request_handler = AsyncMock()
    crawler.failed_request_handler(failed_request_handler)

    await crawler.run([url])

    handler.assert_not_called()
    assert isinstance(failed_request_handler.call_args.args[1], TimeoutError)


@pytest.mark.parametrize(
    ('crawler_kwargs', 'status_code'),
    [
        pytest.param({}, 403, id='default-codes'),
        pytest.param({'blocked_status_codes': [402]}, 402, id='custom-code'),
    ],
)
async def test_blocked_code_rotates_session(
    *, crawler_kwargs: dict[str, Any], status_code: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a blocked status code retires the session without `mark_bad()` and retries with another one."""
    url = 'https://a.placeholder.com'
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.side_effect = [mock_response(status_code, url), mock_response(200, url)]
    mark_bad = Mock()
    monkeypatch.setattr(Session, 'mark_bad', mark_bad)
    crawler = HttpCrawler(http_client=http_client, max_request_retries=1, **crawler_kwargs)
    pre_navigation_hook = AsyncMock()
    crawler.pre_navigation_hook(pre_navigation_hook)
    handler = AsyncMock()
    crawler.router.default_handler(handler)

    await crawler.run([url])

    handler.assert_awaited_once()
    assert handler.call_args.args[0].request.retry_count == 1
    sessions = [hook_call.args[0].session for hook_call in pre_navigation_hook.call_args_list]
    assert [session.retired for session in sessions] == [True, False]
    mark_bad.assert_not_called()


@pytest.mark.parametrize(
    'blocked_status_codes',
    [
        pytest.param([402], id='custom-codes'),
        pytest.param([], id='no-codes'),
    ],
)
async def test_non_blocked_code_fails(blocked_status_codes: list[int]) -> None:
    """Test that a 403 missing from `blocked_status_codes` fails the request without a retry as a client error."""
    url = 'https://a.placeholder.com'
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.return_value = mock_response(403, url)
    crawler = HttpCrawler(http_client=http_client, blocked_status_codes=blocked_status_codes)
    handler = AsyncMock()
    crawler.router.default_handler(handler)
    failed_request_handler = AsyncMock()
    crawler.failed_request_handler(failed_request_handler)

    await crawler.run([url])

    handler.assert_not_called()
    http_client.send_request.assert_awaited_once()
    error = failed_request_handler.call_args.args[1]
    assert isinstance(error, HttpClientStatusCodeError)


async def test_hook_non_retryable_error_fails() -> None:
    """A `NonRetryableError` from a pre-navigation hook fails the request at once, without the error handler."""
    error = NonRetryableError('Arbitrary crash for testing purposes')
    hook = AsyncMock(side_effect=error)
    error_handler = AsyncMock()
    failed_request_handler = AsyncMock()
    crawler = HttpCrawler(http_client=AsyncMock(spec=IHttpClient, active=True))
    crawler.pre_navigation_hook(hook)
    crawler.error_handler(error_handler)
    crawler.failed_request_handler(failed_request_handler)

    await crawler.run(['https://a.placeholder.com'])

    hook.assert_awaited_once()
    error_handler.assert_not_awaited()
    failed_request_handler.assert_awaited_once_with(ANY, error)


@pytest.mark.parametrize(
    'crawler_kwargs',
    [
        pytest.param({}, id='default'),
        pytest.param({'retry_on_blocked': False}, id='no-retry-on-blocked'),
        pytest.param({'ignore_http_error_status_codes': {429}}, id='ignored-429'),
    ],
)
async def test_throttled_429_is_deferred(crawler_kwargs: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    """A throttled 429 is retried later without spending a retry or session reputation."""
    throttler = await open_throttler_held_until_reclaim(monkeypatch)
    http_client = AsyncMock(spec=IHttpClient, active=True)
    url = 'https://throttled.placeholder.com/page'
    http_client.send_request.side_effect = [mock_response(429, url), mock_response(200, url)]
    failed_request_handler = AsyncMock()
    session_pool = SessionPool(max_pool_size=1)
    crawler = HttpCrawler(
        http_client=http_client,
        request_manager=throttler,
        session_pool=session_pool,
        max_request_retries=0,
        **crawler_kwargs,
    )
    crawler.failed_request_handler(failed_request_handler)
    handled: list[HttpCrawlingContext] = []

    @crawler.router.default_handler
    async def handler(context: HttpCrawlingContext) -> None:
        handled.append(context)

    async with session_pool:
        await crawler.run([url])

    assert [context.http_response.status_code for context in handled] == [200]
    failed_request_handler.assert_not_called()
    request = handled[0].request
    assert request.retry_count == 0
    session = cast('Session', handled[0].session)
    assert session.error_score == 0
    assert session.is_usable


@pytest.mark.parametrize(
    ('body', 'content_type', 'expected_html'),
    [
        pytest.param(b'<p>\xc3\xa9t\xc3\xa9</p>', 'text/html', '<p>\u00e9t\u00e9</p>', id='undeclared-utf-8'),
        pytest.param(
            b'<p>\xe9t\xe9</p>', 'text/html; charset=iso-8859-1', '<p>\u00e9t\u00e9</p>', id='charset-in-header'
        ),
        pytest.param(
            b'<meta charset="windows-1252"><p>\xe9t\xe9</p>',
            'text/html',
            '<meta charset="windows-1252"><p>\u00e9t\u00e9</p>',
            id='charset-in-meta',
        ),
        pytest.param(b'\xef\xbb\xbf<p>hi</p>', 'text/html', '<p>hi</p>', id='utf-8-bom'),
        pytest.param(b'<p>\xe9t\xe9</p>', 'text/html', '<p>\ufffdt\ufffd</p>', id='undeclared-latin-1-html'),
        pytest.param(b'<a>\xe9t\xe9</a>', 'application/xml', '<a>\ufffdt\ufffd</a>', id='undeclared-latin-1-xml'),
        pytest.param(b'\x89PNG\r\n\x1a\n\x00\xff\xfe', 'image/png', None, id='binary'),
        pytest.param(b'%PDF-1.7\n\xe2\xe3\xcf\xd3', 'application/pdf; charset=utf-8', None, id='binary-with-charset'),
        pytest.param(b'\xff\xfe\x00\xd8\x00\xdc', 'application/octet-stream', None, id='binary-with-bom-bytes'),
    ],
)
async def test_get_snapshot_decodes_the_page_charset(body: bytes, content_type: str, expected_html: str | None) -> None:
    """The HTML snapshot is decoded with the page charset, and a non-markup body that is not text gives no HTML."""
    http_client = AsyncMock(spec=IHttpClient)
    http_client.send_request.return_value = Mock(
        spec=HttpResponse,
        status_code=200,
        headers={'content-type': content_type},
        url='https://example.com/',
        read=AsyncMock(return_value=body),
    )
    snapshots = []

    async def request_handler(context: HttpCrawlingContext) -> None:
        snapshots.append(await context.get_snapshot())

    crawler = HttpCrawler(http_client=http_client, request_handler=request_handler)
    await crawler.run(['https://example.com/'])

    assert len(snapshots) == 1
    assert snapshots[0].html == expected_html


async def test_tandem_429_deferred(monkeypatch: pytest.MonkeyPatch) -> None:
    """A 429 reaches a throttler wrapped in a `RequestManagerTandem`, so the request is deferred without a retry."""
    throttler = await open_throttler_held_until_reclaim(monkeypatch)
    http_client = AsyncMock(spec=IHttpClient, active=True)
    url = 'https://throttled.placeholder.com/page'
    http_client.send_request.side_effect = [mock_response(429, url), mock_response(200, url)]
    failed_request_handler = AsyncMock()
    crawler = HttpCrawler(
        http_client=http_client,
        request_manager=RequestManagerTandem(RequestList([url]), throttler),
        max_request_retries=0,
    )
    crawler.failed_request_handler(failed_request_handler)
    handler = AsyncMock()
    crawler.router.default_handler(handler)

    await crawler.run()

    handler.assert_awaited_once()
    context = handler.call_args.args[0]
    assert context.http_response.status_code == 200
    failed_request_handler.assert_not_called()
    assert context.request.retry_count == 0
    assert throttler._domain_states['throttled.placeholder.com'].consecutive_429_count == 1


async def test_429_reported_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """A 429 is reported to the request manager once, not again when the crawler defers the request."""
    throttler = await open_throttler_held_until_reclaim(monkeypatch)
    record_pacing_signal = Mock(wraps=throttler.record_pacing_signal)
    monkeypatch.setattr(throttler, 'record_pacing_signal', record_pacing_signal)
    http_client = AsyncMock(spec=IHttpClient, active=True)
    url = 'https://throttled.placeholder.com/page'
    http_client.send_request.side_effect = [mock_response(429, url), mock_response(200, url)]
    crawler = HttpCrawler(http_client=http_client, request_manager=throttler)
    crawler.router.default_handler(AsyncMock())

    await crawler.run([url])

    record_pacing_signal.assert_called_once_with(RateLimitedSignal(url))


async def test_session_error_handlers_get_crawler_context() -> None:
    """For a `SessionError` from the request handler, the error handlers get the crawler's own context."""
    url = 'https://a.placeholder.com'
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.side_effect = [mock_response(200, url) for _ in range(2)]
    error_handler = AsyncMock(return_value=None)
    failed_request_handler = AsyncMock()
    crawler = HttpCrawler(
        http_client=http_client,
        max_request_retries=1,
        request_handler=AsyncMock(side_effect=SessionError('blocked')),
    )
    crawler.error_handler(error_handler)
    crawler.failed_request_handler(failed_request_handler)

    await crawler.run([url])

    assert isinstance(error_handler.call_args.args[0], HttpCrawlingContext)
    assert isinstance(failed_request_handler.call_args.args[0], HttpCrawlingContext)


async def test_error_handlers_get_open_response() -> None:
    """After an error status code, both error handlers get a context with the response, which is still open."""
    url = 'https://a.placeholder.com'
    responses = [mock_response(500, url) for _ in range(2)]
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.side_effect = responses
    crawler = HttpCrawler(http_client=http_client, max_request_retries=1)
    handler_call = Mock()

    async def record_call(context: BasicCrawlingContext, _error: Exception) -> None:
        response = cast('HttpCrawlingContext', context).http_response
        handler_call(response, closed=cast('Mock', response).aclose.called)

    crawler.error_handler(record_call)
    crawler.failed_request_handler(record_call)

    await crawler.run([url])

    assert handler_call.call_args_list == [call(response, closed=False) for response in responses]


@pytest.mark.parametrize(
    ('snapshot_timeout', 'internal_timeout', 'expected_timeout'),
    [
        pytest.param(timedelta(milliseconds=100), timedelta(seconds=5), 0.1, id='snapshot-timeout'),
        pytest.param(timedelta(minutes=1), timedelta(seconds=2), 1.0, id='half-of-internal-timeout'),
    ],
)
async def test_hung_error_body_fails_request(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    snapshot_timeout: timedelta,
    internal_timeout: timedelta,
    expected_timeout: float,
) -> None:
    """An error response whose body never arrives fails its request once the error snapshot is given up."""
    url = 'https://a.placeholder.com'
    response = mock_response(500, url)
    response.read.side_effect = asyncio.Event().wait
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.return_value = response
    monkeypatch.setattr(ErrorTracker, '_SNAPSHOT_TIMEOUT', snapshot_timeout)
    crawler = HttpCrawler(
        configure_logging=False,
        http_client=http_client,
        configuration=Configuration(internal_timeout=internal_timeout),
        max_request_retries=0,
        statistics=Statistics.with_default_state(save_error_snapshots=True),
    )

    stats = await crawler.run([url])

    assert stats.requests_failed == 1
    response.read.assert_awaited_once()
    assert f'Capturing the snapshot timed out after {expected_timeout} seconds' in caplog.text


def test_lock_time_counts_navigation() -> None:
    """Test that the expected processing time adds the navigation timeout to the longest request handler timeout."""
    crawler = HttpCrawler(navigation_timeout=timedelta(minutes=1))

    @crawler.router.handler('SLOW', request_handler_timeout=timedelta(minutes=3))
    async def slow_handler(_context: HttpCrawlingContext) -> None:
        pass

    assert crawler._get_expected_processing_time() == timedelta(minutes=5)
