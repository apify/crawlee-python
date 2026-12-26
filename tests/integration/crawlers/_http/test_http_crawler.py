from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, cast
from unittest.mock import AsyncMock, Mock
from urllib.parse import parse_qs, urlencode

import pytest

from crawlee import ConcurrencySettings, CrawlingRequest, Request, RequestState, SkippedReason
from crawlee.crawlers import HttpCrawler
from crawlee.errors import PersistentRateLimitError
from crawlee.request_loaders import ThrottlingRequestManager, _throttling_request_manager
from crawlee.sessions import CookieParam, SessionPool
from crawlee.statistics import Statistics
from crawlee.storages import RequestQueue
from tests.integration.server_endpoints import HELLO_WORLD

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from yarl import URL

    from crawlee._types import BasicCrawlingContext
    from crawlee.crawlers import HttpCrawlingContext
    from crawlee.http_clients import BaseHttpClient

# Payload, e.g. data for a form submission.


# Payload, e.g. data for a form submission.


# Payload, e.g. data for a form submission.
PAYLOAD = {
    'custname': 'John Doe',
    'custtel': '1234567890',
    'custemail': 'johndoe@example.com',
    'size': 'large',
    'topping': '["bacon", "cheese", "mushroom"]',
    'delivery': '13:00',
    'comments': 'Please ring the doorbell upon arrival.',
}


@pytest.fixture
async def mock_request_handler() -> Callable[[HttpCrawlingContext], Awaitable[None]] | AsyncMock:
    return AsyncMock()


@pytest.fixture
async def crawler(
    http_client: BaseHttpClient, mock_request_handler: Callable[[HttpCrawlingContext], Awaitable[None]]
) -> HttpCrawler:
    return HttpCrawler(http_client=http_client, request_handler=mock_request_handler)


async def test_fetches_html(
    crawler: HttpCrawler,
    mock_request_handler: AsyncMock,
    server_url: URL,
) -> None:
    await crawler.add_requests([str(server_url)])
    await crawler.run()

    mock_request_handler.assert_called_once()
    assert mock_request_handler.call_args[0][0].request.url == str(server_url)


async def test_handles_redirects(crawler: HttpCrawler, mock_request_handler: AsyncMock, server_url: URL) -> None:
    redirect_target = str(server_url)
    redirect_url = str(server_url.with_path('redirect').with_query(url=redirect_target))
    await crawler.add_requests([redirect_url])
    await crawler.run()

    mock_request_handler.assert_called_once()
    assert mock_request_handler.call_args[0][0].request.loaded_url == redirect_target
    assert mock_request_handler.call_args[0][0].request.url == redirect_url


@pytest.mark.parametrize(
    ('additional_http_error_status_codes', 'ignore_http_error_status_codes', 'expected_number_error'),
    [
        # error without retry for all 4xx statuses
        pytest.param([], [], 1, id='default-behavior'),
        # make retry for codes in `additional_http_error_status_codes` list
        pytest.param([402], [], 3, id='additional-status-codes'),
        # take as successful status codes from the `ignore_http_error_status_codes` list
        pytest.param([], [402], 0, id='ignore-error-status-codes'),
        # check precedence for `additional_http_error_status_codes`
        pytest.param([402], [402], 3, id='additional-and-ignore'),
    ],
)
async def test_handles_client_errors(
    additional_http_error_status_codes: list[int],
    ignore_http_error_status_codes: list[int],
    expected_number_error: int,
    mock_request_handler: AsyncMock,
    server_url: URL,
) -> None:
    crawler = HttpCrawler(
        request_handler=mock_request_handler,
        additional_http_error_status_codes=additional_http_error_status_codes,
        ignore_http_error_status_codes=ignore_http_error_status_codes,
        max_request_retries=2,
    )

    await crawler.add_requests([str(server_url / 'status/402')])
    await crawler.run()

    assert crawler.statistics.error_tracker.total == expected_number_error

    # Request handler should not be called for error status codes.
    if expected_number_error:
        mock_request_handler.assert_not_called()
    else:
        mock_request_handler.assert_called()


@pytest.mark.parametrize(
    ('ignore_http_error_status_codes', 'expected_number_error'),
    [
        # change session and retry for no block 4xx statuses
        pytest.param([], 4, id='default-behavior'),
        # take as successful status codes from the `ignore_http_error_status_codes` list
        pytest.param([403], 0, id='ignore-error-status-codes'),
    ],
)
async def test_handles_session_block_errors(
    *,
    ignore_http_error_status_codes: list[int],
    expected_number_error: int,
    mock_request_handler: AsyncMock,
    server_url: URL,
) -> None:
    crawler = HttpCrawler(
        request_handler=mock_request_handler,
        ignore_http_error_status_codes=ignore_http_error_status_codes,
        max_request_retries=3,
    )

    await crawler.add_requests([str(server_url / 'status/403')])
    await crawler.run()

    assert crawler.statistics.error_tracker.total == expected_number_error

    # Request handler should not be called for error status codes.
    if expected_number_error:
        mock_request_handler.assert_not_called()
    else:
        mock_request_handler.assert_called()


async def test_handles_server_error(crawler: HttpCrawler, mock_request_handler: AsyncMock, server_url: URL) -> None:
    await crawler.add_requests([str(server_url / 'status/500')])
    await crawler.run()

    mock_request_handler.assert_not_called()


async def test_stores_cookies(http_client: BaseHttpClient, server_url: URL) -> None:
    visit = Mock()
    track_session_usage = Mock()

    async with SessionPool(max_pool_size=1) as session_pool:
        crawler = HttpCrawler(
            # /cookies/set might redirect us to a page that we can't access - no problem, we only care about cookies
            ignore_http_error_status_codes=[401],
            session_pool=session_pool,
            http_client=http_client,
        )

        @crawler.router.default_handler
        async def handler(context: HttpCrawlingContext) -> None:
            visit(context.request.url)
            track_session_usage(context.session.id)

        await crawler.run(
            [
                str(server_url.with_path('set_cookies').extend_query(a=1)),
                str(server_url.with_path('set_cookies').extend_query(b=2)),
                str(server_url.with_path('set_cookies').extend_query(c=3)),
            ]
        )

        visited = {call[0][0] for call in visit.call_args_list}
        assert len(visited) == 3

        session_ids = {call[0][0] for call in track_session_usage.call_args_list}
        assert len(session_ids) == 1

        session = await session_pool.get_session(session_ids.pop())
        assert session is not None
        assert {cookie['name']: cookie['value'] for cookie in session.cookies.get_cookies_as_dicts()} == {
            'a': '1',
            'b': '2',
            'c': '3',
        }


@pytest.mark.flaky(
    reruns=3,
    reason='Transient transport errors in CI can consume retry budget without registering a status code.',
)
async def test_http_status_statistics(crawler: HttpCrawler, server_url: URL) -> None:
    await crawler.add_requests([str(server_url.with_path('status/500').with_query(id=i)) for i in range(10)])
    await crawler.add_requests([str(server_url.with_path('status/402').with_query(id=i)) for i in range(10)])
    await crawler.add_requests([str(server_url.with_path('status/403').with_query(id=i)) for i in range(10)])
    await crawler.add_requests([str(server_url.with_query(id=i)) for i in range(10)])

    await crawler.run()
    assert crawler.statistics.state.requests_with_status_code == {
        '200': 10,
        '403': 40,  # block errors change session and retry
        '402': 10,  # client errors are not retried by default
        '500': 40,  # server errors are retried by default
    }


async def test_sending_payload_as_raw_data(http_client: BaseHttpClient, server_url: URL) -> None:
    crawler = HttpCrawler(http_client=http_client)
    responses = []

    @crawler.router.default_handler
    async def request_handler(context: HttpCrawlingContext) -> None:
        response = json.loads(await context.http_response.read())
        # The post endpoint returns the provided payload in the response.
        responses.append(response)

    encoded_payload = urlencode(PAYLOAD).encode()
    request = Request.from_url(
        url=str(server_url / 'post'),
        method='POST',
        payload=encoded_payload,
    )

    await crawler.run([request])

    assert len(responses) == 1, 'Request handler should be called exactly once.'
    assert responses[0]['data'].encode() == encoded_payload, 'Response payload data does not match the sent payload.'

    # The reconstructed payload data should match the original payload. We have to flatten the values, because
    # parse_qs returns a list of values for each key.
    response_data = {k: v[0] if len(v) == 1 else v for k, v in parse_qs(responses[0]['data']).items()}
    assert response_data == PAYLOAD, 'The reconstructed payload data does not match the sent payload.'

    assert responses[0]['json'] is None, 'Response JSON data should be empty when only raw data is sent.'
    assert responses[0]['form'] == {}, 'Response form data should be empty when only raw data is sent.'


async def test_sending_payload_as_form_data(http_client: BaseHttpClient, server_url: URL) -> None:
    crawler = HttpCrawler(http_client=http_client)
    responses = []

    @crawler.router.default_handler
    async def request_handler(context: HttpCrawlingContext) -> None:
        response = json.loads(await context.http_response.read())
        # The /post endpoint returns the provided payload in the response.
        responses.append(response)

    request = Request.from_url(
        url=str(server_url / 'post'),
        method='POST',
        headers={'content-type': 'application/x-www-form-urlencoded'},
        payload=urlencode(PAYLOAD).encode(),
    )

    await crawler.run([request])

    assert len(responses) == 1, 'Request handler should be called exactly once.'
    assert responses[0]['form'] == PAYLOAD, 'Form data in response does not match the sent payload.'

    assert responses[0]['json'] is None, 'Response JSON data should be empty when only form data is sent.'
    assert responses[0]['data'] == '', 'Response raw data should be empty when only form data is sent.'


async def test_sending_payload_as_json(http_client: BaseHttpClient, server_url: URL) -> None:
    crawler = HttpCrawler(http_client=http_client)
    responses = []

    @crawler.router.default_handler
    async def request_handler(context: HttpCrawlingContext) -> None:
        response = json.loads(await context.http_response.read())
        # The /post endpoint returns the provided payload in the response.
        responses.append(response)

    json_payload = json.dumps(PAYLOAD).encode()
    request = Request.from_url(
        url=str(server_url / 'post'),
        method='POST',
        payload=json_payload,
        headers={'content-type': 'application/json'},
    )

    await crawler.run([request])

    assert len(responses) == 1, 'Request handler should be called exactly once.'
    assert responses[0]['data'].encode() == json_payload, 'Response raw JSON data does not match the sent payload.'
    assert responses[0]['json'] == PAYLOAD, 'Response JSON data does not match the sent payload.'

    assert responses[0]['form'] == {}, 'Response form data should be empty when only JSON data is sent.'


async def test_sending_url_query_params(http_client: BaseHttpClient, server_url: URL) -> None:
    crawler = HttpCrawler(http_client=http_client)
    responses = []

    @crawler.router.default_handler
    async def request_handler(context: HttpCrawlingContext) -> None:
        response = json.loads(await context.http_response.read())
        # The /get endpoint returns the provided query parameters in the response.
        responses.append(response)

    base_url = server_url / 'get'
    query_params = {'param1': 'value1', 'param2': 'value2'}
    request = Request.from_url(url=str(base_url.extend_query(query_params)))

    await crawler.run([request])

    assert len(responses) == 1, 'Request handler should be called exactly once.'

    response_args = responses[0]['args']
    assert response_args == query_params, 'Reconstructed query params must match the original query params.'


async def test_http_crawler_pre_navigation_hook_execution(server_url: URL) -> None:
    """Test that pre-navigation hooks are executed."""
    crawler = HttpCrawler(request_handler=AsyncMock())

    call_mock = AsyncMock()

    # Register pre navigation hook.
    @crawler.pre_navigation_hook
    async def pre_nav_hook(context: BasicCrawlingContext) -> None:
        await call_mock(context.request.loaded_url)

    await crawler.run([str(server_url)])

    # `pre_navigation_hook` is called before the request is made, so the loaded URL should be None.
    call_mock.assert_called_once_with(None)


async def test_http_crawler_post_navigation_hook_execution(server_url: URL) -> None:
    """Test that post-navigation hooks are executed."""
    crawler = HttpCrawler(request_handler=AsyncMock())

    call_mock = AsyncMock()

    # Register post navigation hook.
    @crawler.post_navigation_hook
    async def post_nav_hook(context: HttpCrawlingContext) -> None:
        await call_mock(context.request.loaded_url)

    await crawler.run([str(server_url)])

    # `post_navigation_hook` is called after the request is made, so the loaded URL should be the result URL.
    call_mock.assert_called_once_with(str(server_url))


@pytest.mark.parametrize(
    ('hook_type', 'navigation_timeout'),
    [
        # A pre-navigation hook extends the budget before the HTTP request starts, so a tight budget is enough.
        pytest.param('pre', timedelta(seconds=0.5), id='pre-navigation-hook'),
        # A post-navigation hook can extend the budget only after the HTTP request finishes, so the budget leaves
        # room for a slow request on a loaded runner.
        pytest.param('post', timedelta(seconds=2), id='post-navigation-hook'),
    ],
)
async def test_extend_timeout_from_nav_hook(
    server_url: URL, hook_type: Literal['pre', 'post'], navigation_timeout: timedelta
) -> None:
    """Test that `extend_timeout` from a navigation hook lets the navigation phase run past its timeout."""
    crawler = HttpCrawler(request_handler=AsyncMock(), navigation_timeout=navigation_timeout, max_request_retries=0)

    failed_request_handler = AsyncMock()
    crawler.failed_request_handler(failed_request_handler)

    async def slow_hook(context: BasicCrawlingContext) -> None:
        await context.extend_timeout(timedelta(seconds=10))
        await asyncio.sleep(navigation_timeout.total_seconds() + 0.5)

    if hook_type == 'pre':
        crawler.pre_navigation_hook(slow_hook)
    else:
        crawler.post_navigation_hook(slow_hook)

    stats = await crawler.run([str(server_url)])

    failed_request_handler.assert_not_called()
    assert stats.requests_succeeded == 1


async def test_extension_reaches_slow_body(http_client: BaseHttpClient, server_url: URL) -> None:
    """Test that `extend_timeout` from a post-navigation hook gives a body that arrives late more time."""
    crawler = HttpCrawler(
        http_client=http_client,
        request_handler=AsyncMock(),
        # The hook can extend the budget only after the response headers arrive, so the budget leaves room for a slow
        # connection on a loaded runner. The body takes 4 seconds, which is still longer than the budget.
        navigation_timeout=timedelta(seconds=3),
        max_request_retries=0,
    )

    @crawler.post_navigation_hook
    async def extend(context: BasicCrawlingContext) -> None:
        await context.extend_timeout(timedelta(seconds=10))

    # `curl_cffi` returns the response only with the first chunk of the body, so it arrives within the timeout.
    stats = await crawler.run([str((server_url / 'slow_body').with_query(chunks=8, delay=0.5))])

    assert stats.requests_succeeded == 1


async def test_nav_timeout_bounds_slow_body(http_client: BaseHttpClient, server_url: URL) -> None:
    """Test that the navigation timeout bounds reading a body that arrives late."""
    request_handler = AsyncMock()
    failed_request_handler = AsyncMock()
    crawler = HttpCrawler(
        http_client=http_client,
        request_handler=request_handler,
        navigation_timeout=timedelta(seconds=1),
        max_request_retries=0,
    )
    crawler.failed_request_handler(failed_request_handler)

    await crawler.run([str((server_url / 'slow_body').with_query(chunks=3, delay=0.5))])

    request_handler.assert_not_called()
    failed_request_handler.assert_called_once()
    assert isinstance(failed_request_handler.call_args.args[1], TimeoutError)


async def test_http_crawler_navigation_hooks_order(server_url: URL) -> None:
    """Test that post-navigation hooks are executed in correct order."""
    execution_order = []

    crawler = HttpCrawler()

    # Register final context handler.
    @crawler.router.default_handler
    async def default_request_handler(_context: HttpCrawlingContext) -> None:
        execution_order.append('final handler')

    # Register pre navigation hook.
    @crawler.pre_navigation_hook
    async def pre_nav_hook_1(_context: BasicCrawlingContext) -> None:
        execution_order.append('pre-navigation-hook 1')

    # Register pre navigation hook.
    @crawler.pre_navigation_hook
    async def pre_nav_hook(_context: BasicCrawlingContext) -> None:
        execution_order.append('pre-navigation-hook 2')

    # Register post navigation hook.
    @crawler.post_navigation_hook
    async def post_nav_hook_1(_context: HttpCrawlingContext) -> None:
        execution_order.append('post-navigation-hook 1')

    # Register post navigation hook.
    @crawler.post_navigation_hook
    async def post_nav_hook_2(_context: HttpCrawlingContext) -> None:
        execution_order.append('post-navigation-hook 2')

    await crawler.run([str(server_url)])

    assert execution_order == [
        'pre-navigation-hook 1',
        'pre-navigation-hook 2',
        'post-navigation-hook 1',
        'post-navigation-hook 2',
        'final handler',
    ]


async def test_isolation_cookies(http_client: BaseHttpClient, server_url: URL) -> None:
    """Test isolation cookies for Session with curl"""
    sessions_ids: list[str] = []
    sessions_cookies: dict[str, dict[str, str]] = {}
    response_cookies: dict[str, dict[str, str]] = {}

    session_pool = SessionPool(
        max_pool_size=1,
        create_session_settings={
            'max_error_score': 50,
        },
    )
    crawler = HttpCrawler(
        session_pool=session_pool,
        http_client=http_client,
        max_request_retries=10,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
    )

    @crawler.router.default_handler
    async def handler(context: HttpCrawlingContext) -> None:
        sessions_ids.append(context.session.id)

        if context.request.unique_key not in {'1', '2'}:
            return

        sessions_cookies[context.session.id] = {
            cookie['name']: cookie['value'] for cookie in context.session.cookies.get_cookies_as_dicts()
        }
        response_data = json.loads(await context.http_response.read())
        response_cookies[context.session.id] = response_data.get('cookies')

        if context.request.user_data.get('retire_session'):
            context.session.retire()

    async with session_pool:
        await crawler.run(
            [
                # The first request sets the cookie in the session
                str(server_url.with_path('set_cookies').extend_query(a=1)),
                # With the second request, we check the cookies in the session and set retire
                Request.from_url(
                    str(server_url.with_path('/cookies')), unique_key='1', user_data={'retire_session': True}
                ),
                # The third request is made with a new session to make sure it does not use another session's cookies
                Request.from_url(str(server_url.with_path('/cookies')), unique_key='2'),
            ]
        )

    assert len(sessions_cookies) == 2
    assert len(response_cookies) == 2

    assert sessions_ids[0] == sessions_ids[1]

    cookie_session_id = sessions_ids[0]
    clean_session_id = sessions_ids[2]

    assert cookie_session_id != clean_session_id

    # The initiated cookies must match in both the response and the session store
    assert sessions_cookies[cookie_session_id] == response_cookies[cookie_session_id] == {'a': '1'}

    # For a clean session, the cookie should not be in the session store or in the response
    # This way we can be sure that no cookies are being leaked through the http client
    assert sessions_cookies[clean_session_id] == response_cookies[clean_session_id] == {}


async def test_store_complex_cookies(server_url: URL) -> None:
    visit = Mock()
    track_session_usage = Mock()
    async with SessionPool(max_pool_size=1) as session_pool:
        crawler = HttpCrawler(session_pool=session_pool)

        @crawler.router.default_handler
        async def handler(context: HttpCrawlingContext) -> None:
            visit(context.request.url)
            track_session_usage(context.session.id)

        await crawler.run([str(server_url / 'set_complex_cookies')])

        visited = {call[0][0] for call in visit.call_args_list}
        assert len(visited) == 1

        session_ids = {call[0][0] for call in track_session_usage.call_args_list}
        assert len(session_ids) == 1

        session = await session_pool.get_session(session_ids.pop())
        assert session is not None

        session_cookies_dict = {cookie['name']: cookie for cookie in session.cookies.get_cookies_as_dicts()}

        assert len(session_cookies_dict) == 6

        # cookie string: 'basic=1; Path=/; HttpOnly; SameSite=Lax'
        assert session_cookies_dict['basic'] == {
            'name': 'basic',
            'value': '1',
            'domain': server_url.host,
            'path': '/',
            'secure': False,
            'http_only': True,
            'same_site': 'Lax',
        }

        # cookie string: 'withpath=2; Path=/html; SameSite=None'
        assert session_cookies_dict['withpath'] == {
            'name': 'withpath',
            'value': '2',
            'domain': server_url.host,
            'path': '/html',
            'secure': False,
            'http_only': False,
            'same_site': 'None',
        }

        # cookie string: 'strict=3; Path=/; SameSite=Strict'
        assert session_cookies_dict['strict'] == {
            'name': 'strict',
            'value': '3',
            'domain': server_url.host,
            'path': '/',
            'secure': False,
            'http_only': False,
            'same_site': 'Strict',
        }

        # cookie string: 'secure=4; Path=/; HttpOnly; Secure; SameSite=Strict'
        assert session_cookies_dict['secure'] == {
            'name': 'secure',
            'value': '4',
            'domain': server_url.host,
            'path': '/',
            'secure': True,
            'http_only': True,
            'same_site': 'Strict',
        }

        # cookie string: 'short=5; Path=/;'
        assert session_cookies_dict['short'] == {
            'name': 'short',
            'value': '5',
            'domain': server_url.host,
            'path': '/',
            'secure': False,
            'http_only': False,
        }

        # Some clients may ignore `.` at the beginning of the domain
        # https://www.rfc-editor.org/rfc/rfc6265#section-4.1.2.3
        assert session_cookies_dict['domain'] == {
            'name': 'domain',
            'value': '6',
            'domain': {server_url.host},
            'path': '/',
            'secure': False,
            'http_only': False,
        } or {
            'name': 'domain',
            'value': '6',
            'domain': f'.{server_url.host}',
            'path': '/',
            'secure': False,
            'http_only': False,
        }


async def test_save_response_cookies_disabled(server_url: URL) -> None:
    """Test that `save_response_cookies=False` keeps the response cookies out of the session, but sends its cookies."""
    preset_cookie = CookieParam(name='preset', value='1', domain=server_url.host or '')
    session_pool = SessionPool(max_pool_size=1, create_session_settings={'cookies': [preset_cookie]})
    crawler = HttpCrawler(session_pool=session_pool, save_response_cookies=False)
    handler_call = Mock()

    @crawler.router.default_handler
    async def handler(context: HttpCrawlingContext) -> None:
        session_cookies = context.session.cookies.get_cookies_as_dicts()
        handler_call(
            sent_cookies=json.loads(await context.http_response.read())['cookies'],
            session_cookies={cookie['name'] for cookie in session_cookies},
        )

    # The cookie set by the redirecting response is still sent to the redirect target.
    async with session_pool:
        await crawler.run([str(server_url.with_path('set_cookies').extend_query(a=1))])

    handler_call.assert_called_once_with(sent_cookies={'preset': '1', 'a': '1'}, session_cookies={'preset'})


async def test_context_send_request_saves_cookies(server_url: URL) -> None:
    """Test that `context.send_request` stores response cookies in the session with `save_response_cookies=False`."""
    session_pool = SessionPool(max_pool_size=1)
    crawler = HttpCrawler(session_pool=session_pool, save_response_cookies=False)
    handler_call = Mock()

    @crawler.router.default_handler
    async def handler(context: HttpCrawlingContext) -> None:
        await context.send_request(str(server_url.with_path('set_cookies').extend_query(b=2)))
        session_cookies = context.session.cookies.get_cookies_as_dicts()
        handler_call(session_cookies={cookie['name'] for cookie in session_cookies})

    async with session_pool:
        await crawler.run([str(server_url / 'cookies')])

    handler_call.assert_called_once_with(session_cookies={'b'})


async def test_debug_logs_follow_request_lifecycle(server_url: URL, caplog: pytest.LogCaptureFixture) -> None:
    """At DEBUG, the crawler logs each step of a request with the request context and the response status code."""
    crawler = HttpCrawler()
    url = str(server_url)

    @crawler.router.default_handler
    async def handler(context: HttpCrawlingContext) -> None:
        await context.push_data({'url': context.request.url})

    with caplog.at_level(logging.DEBUG, logger=crawler.log.name):
        await crawler.run([url])

    lifecycle = [record for record in caplog.records if getattr(record, 'url', None) == url]
    assert [record.getMessage() for record in lifecycle] == [
        'Processing request',
        'Received a response',
        'Committed the request handler result',
        'Request handled',
    ]
    assert cast('Any', lifecycle[1]).status_code == 200
    assert all(cast('Any', record).retry_count == 0 for record in lifecycle)


async def test_get_snapshot(server_url: URL) -> None:
    crawler = HttpCrawler()

    snapshot = None

    @crawler.router.default_handler
    async def request_handler(context: HttpCrawlingContext) -> None:
        nonlocal snapshot
        snapshot = await context.get_snapshot()

    await crawler.run([str(server_url)])

    assert snapshot is not None
    assert snapshot.html is not None
    assert snapshot.html == HELLO_WORLD.decode('utf8')


async def test_error_snapshot_through_statistics(server_url: URL) -> None:
    statistics = Statistics.with_default_state(save_error_snapshots=True)
    crawler = HttpCrawler(statistics=statistics)

    @crawler.router.default_handler
    async def request_handler(context: HttpCrawlingContext) -> None:
        raise RuntimeError(rf'Exception /\ with file name unfriendly symbols in {context.request.url}')

    await crawler.run([str(server_url)])

    kvs = await crawler.get_key_value_store()
    kvs_content = {}
    async for key_info in kvs.iterate_keys():
        # Skip any non-error snapshot keys, e.g. CRAWLEE_REQUEST_QUEUE_STATE_.
        if 'ERROR_SNAPSHOT' not in key_info.key:
            continue
        kvs_content[key_info.key] = await kvs.get_value(key_info.key)

    # One error, three time retried.
    content_key = next(iter(kvs_content))
    assert crawler.statistics.error_tracker.total == 4
    assert crawler.statistics.error_tracker.unique_error_count == 1
    assert len(kvs_content) == 1
    assert content_key.endswith('.html')
    assert kvs_content[content_key] == HELLO_WORLD.decode('utf8')


async def test_request_state(server_url: URL) -> None:
    queue = await RequestQueue.open(alias='http_request_state')
    crawler = HttpCrawler(request_manager=queue)

    success_request = Request.from_url(str(server_url))
    assert CrawlingRequest.from_request(success_request).state == RequestState.UNPROCESSED

    error_request = Request.from_url(str(server_url / 'error'), user_data={'cause_error': True})

    requests_states: dict[str, dict[str, RequestState]] = {success_request.unique_key: {}, error_request.unique_key: {}}

    @crawler.pre_navigation_hook
    async def pre_navigation_hook(context: BasicCrawlingContext) -> None:
        requests_states[context.request.unique_key]['pre_navigation'] = context.request.state

    @crawler.router.default_handler
    async def request_handler(context: HttpCrawlingContext) -> None:
        if context.request.user_data.get('cause_error'):
            raise ValueError('Caused error as requested')
        requests_states[context.request.unique_key]['request_handler'] = context.request.state

    @crawler.error_handler
    async def error_handler(context: BasicCrawlingContext, _error: Exception) -> None:
        requests_states[context.request.unique_key]['error_handler'] = context.request.state

    @crawler.failed_request_handler
    async def failed_request_handler(context: BasicCrawlingContext, _error: Exception) -> None:
        requests_states[context.request.unique_key]['failed_request_handler'] = context.request.state

    await crawler.run([success_request, error_request])

    handled_success_request = await queue.get_request(success_request.unique_key)

    assert handled_success_request is not None
    assert CrawlingRequest.from_request(handled_success_request).state == RequestState.DONE

    assert requests_states[success_request.unique_key] == {
        'pre_navigation': RequestState.BEFORE_NAV,
        'request_handler': RequestState.REQUEST_HANDLER,
    }

    handled_error_request = await queue.get_request(error_request.unique_key)
    assert handled_error_request is not None
    assert CrawlingRequest.from_request(handled_error_request).state == RequestState.ERROR

    assert requests_states[error_request.unique_key] == {
        'pre_navigation': RequestState.BEFORE_NAV,
        'error_handler': RequestState.ERROR_HANDLER,
        'failed_request_handler': RequestState.ERROR,
    }

    await queue.drop()


@pytest.mark.parametrize(
    'retry_on_blocked',
    [
        pytest.param(True, id='retry-on-blocked'),
        pytest.param(False, id='no-retry-on-blocked'),
    ],
)
async def test_persistent_429_raises_after_stall(
    server_url: URL,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    *,
    retry_on_blocked: bool,
) -> None:
    """A domain that rate-limits every request for longer than `max_domain_stall` ends the run with an error."""
    # The throttler runs on a stopped clock that moves one backoff forward on each stall check. The crawler checks for
    # a stall only while idle, so a backoff can't run out before the crawler decides to defer a 429. The stall window
    # sits between one and two backoffs, so the domain counts as stalled on the check after its second 429.
    backoff = timedelta(minutes=1)
    clock = Mock()
    clock.now.return_value = datetime.now(UTC)
    monkeypatch.setattr(_throttling_request_manager, 'datetime', clock)
    throttler = ThrottlingRequestManager(
        await RequestQueue.open(alias='throttle-429-inner'),
        domains=[server_url.host or ''],
        request_manager_opener=RequestQueue.open,
        base_delay=backoff,
        max_delay=backoff,
        max_domain_stall=backoff * 1.5,
    )
    failed_request_handler = AsyncMock()
    crawler = HttpCrawler(
        request_handler=AsyncMock(),
        request_manager=throttler,
        retry_on_blocked=retry_on_blocked,
        max_request_retries=0,
    )
    crawler.failed_request_handler(failed_request_handler)
    is_finished = cast('Any', crawler)._BasicCrawler__is_finished_function

    async def is_finished_after_backoff() -> bool:
        clock.now.return_value += backoff
        return await is_finished()

    monkeypatch.setattr(crawler, '_BasicCrawler__is_finished_function', is_finished_after_backoff)

    with caplog.at_level(logging.ERROR), pytest.raises(PersistentRateLimitError, match='Giving up: '):
        await crawler.run([str(server_url / 'status/429')])

    assert any(record.levelno == logging.ERROR and record.exc_info for record in caplog.records)
    assert (await throttler.check_readiness()).status != 'finished'
    failed_request_handler.assert_not_called()

    # A failed run keeps the queue, and the stall clock still runs, so a re-run gives up again.
    with pytest.raises(PersistentRateLimitError):
        await crawler.run()


async def test_navigation_timeout_cancels_request(http_client: BaseHttpClient, server_url: URL) -> None:
    """Test that the navigation timeout cancels a request whose response doesn't arrive in time."""
    failed_request_handler = AsyncMock()
    crawler = HttpCrawler(
        http_client=http_client, navigation_timeout=timedelta(milliseconds=300), max_request_retries=0
    )
    crawler.failed_request_handler(failed_request_handler)
    started = time.monotonic()

    await crawler.run([str((server_url / 'slow').with_query(delay=5))])

    assert time.monotonic() - started < 5
    failed_request_handler.assert_called_once()
    assert isinstance(failed_request_handler.call_args.args[1], TimeoutError)


@pytest.mark.parametrize(
    ('ignore_tls_errors', 'expected_handled'),
    [
        pytest.param(False, False, id='verified'),
        pytest.param(True, True, id='ignored'),
    ],
)
async def test_ignore_tls_errors(
    *, http_client: BaseHttpClient, https_server_url: URL, ignore_tls_errors: bool, expected_handled: bool
) -> None:
    """Test that a self-signed certificate fails the navigation, unless the crawler has `ignore_tls_errors`."""
    crawler = HttpCrawler(http_client=http_client, ignore_tls_errors=ignore_tls_errors, max_request_retries=0)
    handler_call = Mock()

    @crawler.router.default_handler
    async def handler(context: HttpCrawlingContext) -> None:
        handler_call(status_code=context.http_response.status_code)

    stats = await crawler.run([str(https_server_url)])

    assert handler_call.call_count == int(expected_handled)
    if expected_handled:
        handler_call.assert_called_once_with(status_code=200)
    assert stats.requests_failed == int(not expected_handled)


async def test_ignore_tls_errors_not_applied_to_send_request(server_url: URL, https_server_url: URL) -> None:
    """Test that `context.send_request` still verifies the certificate when the crawler has `ignore_tls_errors`."""
    crawler = HttpCrawler(ignore_tls_errors=True, max_request_retries=0)
    handler_call = Mock()

    @crawler.router.default_handler
    async def handler(context: HttpCrawlingContext) -> None:
        with pytest.raises(Exception):  # noqa: B017, PT011  # Each HTTP client raises its own TLS error.
            await context.send_request(str(https_server_url))
        response = await context.send_request(str(https_server_url), ignore_tls_errors=True)
        handler_call(status_code=response.status_code)
        await response.aclose()

    stats = await crawler.run([str(server_url)])

    handler_call.assert_called_once_with(status_code=200)
    assert stats.requests_failed == 0


async def test_ignore_tls_errors_applies_to_robots_txt(http_client: BaseHttpClient, https_server_url: URL) -> None:
    """Test that `ignore_tls_errors` lets the crawler read robots.txt behind a self-signed certificate."""
    crawler = HttpCrawler(
        http_client=http_client, ignore_tls_errors=True, respect_robots_txt_file=True, max_request_retries=0
    )
    visit = Mock()
    skip = Mock()

    @crawler.router.default_handler
    async def handler(context: HttpCrawlingContext) -> None:
        visit(context.request.url)

    @crawler.on_skipped_request
    async def skipped_hook(request: Request, reason: SkippedReason) -> None:
        skip(request.url, reason)

    await crawler.run([str(https_server_url / 'page_1'), str(https_server_url / 'base_page')])

    visit.assert_called_once_with(str(https_server_url / 'base_page'))
    skip.assert_called_once_with(str(https_server_url / 'page_1'), 'robots_txt')
