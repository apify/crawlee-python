from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import sys
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Literal, cast
from unittest import mock
from unittest.mock import AsyncMock, Mock

import pytest
from playwright.async_api import Error as PlaywrightError

from crawlee import (
    ConcurrencySettings,
    CrawlingRequest,
    Glob,
    HttpHeaders,
    Request,
    RequestState,
    RequestTransformAction,
    SkippedReason,
)
from crawlee.browsers import BrowserPool, PlaywrightBrowserPlugin
from crawlee.crawlers import (
    PlaywrightCrawler,
    PlaywrightCrawlingContext,
)
from crawlee.errors import ProxyError, SessionError
from crawlee.fingerprint_suite import (
    DefaultFingerprintGenerator,
    FingerprintGenerator,
    HeaderGeneratorOptions,
    ScreenOptions,
)
from crawlee.fingerprint_suite._browserforge_adapter import get_available_header_values
from crawlee.fingerprint_suite._consts import BROWSER_TYPE_HEADER_KEYWORD
from crawlee.fingerprint_suite._header_generator import fingerprint_browser_type_from_playwright_browser_type
from crawlee.http_clients import ImpitHttpClient
from crawlee.proxy_configuration import ProxyConfiguration
from crawlee.sessions import CookieParam, Session, SessionCookies, SessionPool
from crawlee.statistics import Statistics
from crawlee.statistics._error_snapshotter import ErrorSnapshotter
from crawlee.storages import RequestQueue
from tests._utils import open_throttler_held_until_reclaim
from tests.integration.server_endpoints import GENERIC_RESPONSE, HELLO_WORLD

if TYPE_CHECKING:
    from pathlib import Path

    from playwright.async_api import Request as PlaywrightRequest
    from yarl import URL

    from crawlee._request import RequestOptions
    from crawlee._types import HttpMethod, HttpPayload
    from crawlee.browsers._types import BrowserType
    from crawlee.crawlers import (
        BasicCrawlingContext,
        PlaywrightPostNavCrawlingContext,
        PlaywrightPreNavCrawlingContext,
    )


@pytest.mark.parametrize(
    ('method', 'path', 'payload'),
    [
        pytest.param('GET', 'get', None, id='get-request'),
        pytest.param('POST', 'post', None, id='post-request'),
        pytest.param('POST', 'post', b'Hello, world!', id='post-request-with-payload'),
    ],
)
async def test_basic_request(method: HttpMethod, path: str, payload: HttpPayload, server_url: URL) -> None:
    requests = [Request.from_url(str(server_url / path), method=method, payload=payload)]
    crawler = PlaywrightCrawler()
    result: dict = {}

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        assert context.page is not None
        result['request_url'] = context.request.url
        result['page_url'] = context.page.url
        result['page_content'] = await context.page.content()

    await crawler.run(requests)
    assert result.get('request_url') == result.get('page_url') == requests[0].url
    assert (payload.decode() if payload else '') in result.get('page_content', '')


async def test_enqueue_links(redirect_server_url: URL, server_url: URL) -> None:
    redirect_target = str(server_url / 'start_enqueue')
    redirect_url = str(redirect_server_url.with_path('redirect').with_query(url=redirect_target))
    requests = [redirect_url]
    crawler = PlaywrightCrawler()
    visit = mock.Mock()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        visit(context.request.url)
        await context.enqueue_links()

    await crawler.run(requests)

    expected_visit_calls = [
        mock.call(redirect_url),
        mock.call(str(server_url / 'sub_index')),
        mock.call(str(server_url / 'page_1')),
        mock.call(str(server_url / 'page_2')),
        mock.call(str(server_url / 'page_3')),
        mock.call(str(server_url / 'page_4')),
        mock.call(str(server_url / 'base_page')),
        mock.call(str(server_url / 'base_subpath/page_5')),
    ]
    assert visit.mock_calls[0] == expected_visit_calls[0]
    visit.assert_has_calls(expected_visit_calls, any_order=True)


async def test_enqueue_non_href_links(redirect_server_url: URL, server_url: URL) -> None:
    redirect_target = str(server_url / 'start_enqueue_non_href')
    redirect_url = str(redirect_server_url.with_path('redirect').with_query(url=redirect_target))
    requests = [redirect_url]
    crawler = PlaywrightCrawler()
    visit = mock.Mock()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        visit(context.request.url)
        await context.enqueue_links(selector='img', attribute='src')

    await crawler.run(requests)

    expected_visit_calls = [
        mock.call(redirect_url),
        mock.call(str(server_url / 'base_subpath/image_1')),
        mock.call(str(server_url / 'image_2')),
    ]
    visit.assert_has_calls(expected_visit_calls, any_order=True)


async def test_enqueue_links_with_incompatible_kwargs_raises_error(server_url: URL) -> None:
    """Call `enqueue_links` with arguments that can't be used together."""
    crawler = PlaywrightCrawler(max_request_retries=1)
    exceptions = []

    @crawler.pre_navigation_hook
    async def some_hook(context: PlaywrightPreNavCrawlingContext) -> None:
        await context.page.route('**/*', lambda route: route.fulfill(status=200))

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        # The overloads reject this combination statically, so build the call dynamically to reach the runtime guard.
        kwargs: dict[str, Any] = {'requests': [Request.from_url('https://www.whatever.com')], 'selector': 'a'}
        try:
            await context.enqueue_links(**kwargs)
        except Exception as e:
            exceptions.append(e)

    await crawler.run([str(server_url)])

    assert len(exceptions) == 1
    assert type(exceptions[0]) is ValueError


async def test_enqueue_links_with_transform_request_function(server_url: URL) -> None:
    crawler = PlaywrightCrawler()
    visit = mock.Mock()
    headers = []

    def test_transform_request_function(request: RequestOptions) -> RequestOptions | RequestTransformAction:
        if request['url'] == str(server_url / 'sub_index'):
            request['headers'] = HttpHeaders({'transform-header': 'my-header'})
            return request
        return 'skip'

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        visit(context.request.url)
        headers.append(context.request.headers)
        await context.enqueue_links(transform_request_function=test_transform_request_function)

    await crawler.run([str(server_url / 'start_enqueue')])

    expected_visit_calls = [
        mock.call(str(server_url / 'start_enqueue')),
        mock.call(str(server_url / 'sub_index')),
    ]
    visit.assert_has_calls(expected_visit_calls, any_order=True)

    # all urls added to `enqueue_links` must have a custom header
    assert headers[1]['transform-header'] == 'my-header'


async def test_nonexistent_url_invokes_error_handler() -> None:
    crawler = PlaywrightCrawler(max_request_retries=3, request_handler=mock.AsyncMock())

    error_handler = mock.AsyncMock(return_value=None)
    crawler.error_handler(error_handler)

    failed_handler = mock.AsyncMock(return_value=None)
    crawler.failed_request_handler(failed_handler)

    await crawler.run(['https://this-does-not-exist-22343434.com'])
    assert error_handler.call_count == 3
    assert failed_handler.call_count == 1


async def test_redirect_handling(server_url: URL, redirect_server_url: URL) -> None:
    # Set up a dummy crawler that tracks visited URLs
    crawler = PlaywrightCrawler()
    handled_urls = set[str]()

    redirect_target = str(server_url / 'start_enqueue')
    redirect_url = str(redirect_server_url.with_path('redirect').with_query(url=redirect_target))

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        handled_urls.add(context.request.loaded_url or '')

    # Request with redirects
    # Ensure that the request uses the same origin strategy - `redirect_target` will be considered out of scope
    request = Request.from_url(url=redirect_url, enqueue_strategy='same-origin')

    # No URLs should be visited in the run
    await crawler.run([request])
    assert handled_urls == set()


@pytest.mark.parametrize(
    'fingerprint_generator',
    [
        pytest.param(None, id='no-fingerprint-generator'),
        pytest.param(
            DefaultFingerprintGenerator(header_options=HeaderGeneratorOptions(browsers=['chrome'])),
            id='explicit-fingerprint-generator',
        ),
        pytest.param('default', id='default-fingerprint-generator'),
    ],
)
async def test_chromium_headless_headers(
    header_network: dict, fingerprint_generator: FingerprintGenerator | Literal['default'] | None, server_url: URL
) -> None:
    browser_type: BrowserType = 'chromium'
    crawler = PlaywrightCrawler(headless=True, browser_type=browser_type, fingerprint_generator=fingerprint_generator)
    headers = dict[str, str]()
    page_values = dict[str, Any]()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        response = await context.response.text()
        response_headers = json.loads(response)

        for key, val in response_headers.items():
            headers[key] = val

        page_values.update(
            await context.page.evaluate(
                """async () => {
                    const code = 'postMessage([navigator.userAgent, navigator.userAgentData.brands])';
                    const worker = new Worker(URL.createObjectURL(new Blob([code])));
                    const [workerUserAgent, workerBrands] = await new Promise((resolve) => {
                        worker.onmessage = (event) => resolve(event.data);
                    });
                    return {
                        userAgent: navigator.userAgent,
                        webdriver: navigator.webdriver,
                        brands: navigator.userAgentData.brands,
                        workerUserAgent,
                        workerBrands,
                    };
                }"""
            )
        )

    await crawler.run([str(server_url / 'headers')])

    user_agent = headers.get('user-agent')
    assert user_agent in get_available_header_values(header_network, {'user-agent', 'User-Agent'}), user_agent
    assert any(
        keyword in user_agent
        for keyword in BROWSER_TYPE_HEADER_KEYWORD[fingerprint_browser_type_from_playwright_browser_type(browser_type)]
    ), user_agent

    assert headers.get('sec-ch-ua') in get_available_header_values(header_network, 'sec-ch-ua')
    assert headers.get('sec-ch-ua-mobile') in get_available_header_values(header_network, 'sec-ch-ua-mobile')
    assert headers.get('sec-ch-ua-platform') in get_available_header_values(header_network, 'sec-ch-ua-platform')

    assert 'headless' not in headers['sec-ch-ua'].lower()
    assert 'headless' not in headers['user-agent'].lower()

    # Scripts on the page see the same browser as the headers.
    assert page_values['webdriver'] is False
    assert page_values['userAgent'] == headers['user-agent']

    # The generated headers and `navigator` values of a fingerprint can have different brands. The scripts of
    # a fingerprint run only in the page, not in its workers.
    if fingerprint_generator is None:
        header_brands = re.findall(r'"([^"]*)";\s*v="([^"]*)"', headers['sec-ch-ua'])
        assert [(brand['brand'], brand['version']) for brand in page_values['brands']] == header_brands
        assert page_values['workerUserAgent'] == headers['user-agent']
        assert page_values['workerBrands'] == page_values['brands']


@pytest.mark.run_alone
async def test_firefox_headless_headers(header_network: dict, server_url: URL) -> None:
    browser_type: BrowserType = 'firefox'
    crawler = PlaywrightCrawler(headless=True, browser_type=browser_type)
    headers = dict[str, str]()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        response = await context.response.text()
        response_headers = json.loads(response)

        for key, val in response_headers.items():
            headers[key] = val

    await crawler.run([str(server_url / 'headers')])

    assert 'user-agent' in headers
    assert 'sec-ch-ua' not in headers
    assert 'sec-ch-ua-mobile' not in headers
    assert 'sec-ch-ua-platform' not in headers

    assert 'headless' not in headers['user-agent'].lower()

    user_agent = headers.get('user-agent')
    assert user_agent in get_available_header_values(header_network, {'user-agent', 'User-Agent'})
    assert any(
        keyword in user_agent
        for keyword in BROWSER_TYPE_HEADER_KEYWORD[fingerprint_browser_type_from_playwright_browser_type(browser_type)]
    )


@pytest.mark.parametrize(
    'browser_type',
    [
        pytest.param('chromium', id='chromium'),
        pytest.param('firefox', id='firefox'),
    ],
)
async def test_custom_headers(browser_type: BrowserType, server_url: URL) -> None:
    crawler = PlaywrightCrawler(browser_type=browser_type)
    response_headers = dict[str, str]()
    request_headers = {'Power-Header': 'ring', 'Library': 'storm', 'My-Test-Header': 'fuzz'}

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        response = await context.response.text()
        context_response_headers = json.loads(response)
        for key, val in context_response_headers.items():
            response_headers[key] = val

    await crawler.run([Request.from_url(str(server_url / 'headers'), headers=request_headers)])

    assert response_headers.get('power-header') == request_headers['Power-Header']
    assert response_headers.get('library') == request_headers['Library']
    assert response_headers.get('my-test-header') == request_headers['My-Test-Header']


async def test_custom_headers_not_sent_with_cross_origin_requests(server_url: URL, redirect_server_url: URL) -> None:
    """Request headers are sent with the main navigation only, not with cross-origin requests made by the page."""
    crawler = PlaywrightCrawler()

    subresource_url = str(redirect_server_url / 'headers')
    page_html = f'<html><body><img src="{subresource_url}"></body></html>'
    start_url = str((server_url / 'echo_content').with_query(content=page_html))

    navigation_headers = dict[str, str]()
    subresource_headers = dict[str, str]()

    @crawler.pre_navigation_hook
    async def capture_subresource_headers(context: PlaywrightPreNavCrawlingContext) -> None:
        def capture(request: PlaywrightRequest) -> None:
            if request.url == subresource_url:
                subresource_headers.update(request.headers)

        context.page.on('request', capture)

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        await context.page.wait_for_load_state()
        navigation_headers.update(await context.response.request.all_headers())

    await crawler.run([Request.from_url(start_url, headers={'authorization': 'Bearer secret-token'})])

    assert navigation_headers.get('authorization') == 'Bearer secret-token'
    # Custom headers are merged into the browser-generated ones, not replacing them.
    assert 'user-agent' in navigation_headers
    assert subresource_headers
    assert 'authorization' not in subresource_headers


async def test_custom_headers_sent_when_browser_normalizes_url(server_url: URL) -> None:
    """Custom headers are applied even when the browser normalizes the request URL (e.g. adds the root path)."""
    crawler = PlaywrightCrawler()
    navigation_headers = dict[str, str]()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        navigation_headers.update(await context.response.request.all_headers())

    # A bare origin without the trailing slash; the browser requests `/`.
    bare_url = f'http://{server_url.host}:{server_url.port}'
    await crawler.run([Request.from_url(bare_url, headers={'authorization': 'Bearer secret-token'})])

    assert navigation_headers.get('authorization') == 'Bearer secret-token'


_SKIP_WEBKIT_ON_LINUX = pytest.mark.skipif(
    sys.platform == 'linux', reason='The Linux CI runners lack the system libraries that WebKit needs'
)


@pytest.mark.parametrize(
    ('browser_type', 'cross_origin', 'expected_authorization'),
    [
        pytest.param('chromium', False, 'Bearer secret-token', id='chromium-same-origin'),
        pytest.param('chromium', True, 'Bearer secret-token', id='chromium-cross-origin'),
        pytest.param('firefox', False, 'Bearer secret-token', id='firefox-same-origin'),
        pytest.param('firefox', True, 'Bearer secret-token', id='firefox-cross-origin'),
        pytest.param('webkit', False, 'Bearer secret-token', id='webkit-same-origin', marks=_SKIP_WEBKIT_ON_LINUX),
        pytest.param('webkit', True, None, id='webkit-cross-origin', marks=_SKIP_WEBKIT_ON_LINUX),
    ],
)
async def test_custom_headers_sent_on_redirect(
    *,
    browser_type: BrowserType,
    cross_origin: bool,
    expected_authorization: str | None,
    server_url: URL,
    redirect_server_url: URL,
) -> None:
    """Redirect targets get the custom headers, except that WebKit drops `Authorization` on another origin."""
    crawler = PlaywrightCrawler(browser_type=browser_type)
    received_headers = dict[str, str]()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        # The `/headers` endpoint echoes what the server actually received after the redirect hop.
        received_headers.update(json.loads(await context.response.text()))

    target_url = str(server_url / 'headers')
    redirecting_server_url = redirect_server_url if cross_origin else server_url
    start_url = str((redirecting_server_url / 'redirect').with_query(url=target_url))
    request_headers = {'Authorization': 'Bearer secret-token', 'X-Custom-Header': 'custom-value'}
    await crawler.run([Request.from_url(start_url, headers=request_headers)])

    assert received_headers.get('x-custom-header') == 'custom-value'
    assert received_headers.get('authorization') == expected_authorization


@pytest.mark.parametrize(
    'browser_type',
    [
        pytest.param('chromium', id='chromium'),
        pytest.param('firefox', id='firefox'),
    ],
)
@pytest.mark.parametrize(
    ('service_workers', 'expected_authorization'),
    [
        pytest.param('allow', None, id='service-workers-allowed'),
        pytest.param('block', 'Bearer secret-token', id='service-workers-blocked'),
    ],
)
async def test_custom_headers_on_page_controlled_by_service_worker(
    browser_type: BrowserType,
    service_workers: Literal['allow', 'block'],
    expected_authorization: str | None,
    server_url: URL,
) -> None:
    """Custom headers miss the navigation of a page under a service worker, unless service workers are blocked."""
    # The service worker answers the same-origin requests of its pages, as an offline cache does.
    service_worker = (
        "self.addEventListener('fetch', (event) => {"
        ' if (new URL(event.request.url).origin === self.location.origin) event.respondWith(fetch(event.request));'
        ' });'
    )
    worker_url = str((server_url / 'echo_content').with_query(content=service_worker, c_type='text/javascript'))
    # A blocked registration resolves without a registration object, and then no service worker ever gets ready.
    register_script = (
        f'navigator.serviceWorker.register({json.dumps(worker_url)})'
        '.then((registration) => registration && navigator.serviceWorker.ready)'
        '.then(() => { window.ready = true })'
    )
    start_url = str((server_url / 'echo_content').with_query(content=f'<script>{register_script}</script>'))

    crawler = PlaywrightCrawler(
        browser_type=browser_type,
        browser_new_context_options={'service_workers': service_workers},
    )
    received_headers = dict[str, str]()

    @crawler.router.default_handler
    async def register_handler(context: PlaywrightCrawlingContext) -> None:
        await context.page.wait_for_function('() => window.ready')
        # The next page shares the browser context, so the service worker controls it.
        request_headers = {'Authorization': 'Bearer secret-token'}
        request = Request.from_url(str(server_url / 'headers'), label='controlled', headers=request_headers)
        await context.add_requests([request])

    @crawler.router.handler('controlled')
    async def controlled_handler(context: PlaywrightCrawlingContext) -> None:
        # The `/headers` endpoint echoes what the server received with the navigation request.
        received_headers.update(json.loads(await context.response.text()))

    await crawler.run([start_url])

    assert received_headers
    assert received_headers.get('authorization') == expected_authorization


@pytest.mark.parametrize(
    ('browser_type', 'page_navigates'),
    [
        pytest.param('chromium', False, id='chromium-handler-navigates'),
        pytest.param('chromium', True, id='chromium-page-navigates'),
        pytest.param('firefox', False, id='firefox-handler-navigates'),
        pytest.param('firefox', True, id='firefox-page-navigates'),
    ],
)
async def test_custom_headers_not_sent_with_later_navigation(
    *, browser_type: BrowserType, page_navigates: bool, server_url: URL, redirect_server_url: URL
) -> None:
    """Custom headers that missed the navigation request aren't sent with a later navigation of the page."""
    # The service worker answers the same-origin requests of its pages, so Playwright doesn't route them.
    service_worker = (
        "self.addEventListener('fetch', (event) => {"
        ' if (new URL(event.request.url).origin === self.location.origin) event.respondWith(fetch(event.request));'
        ' });'
    )
    worker_url = str((server_url / 'echo_content').with_query(content=service_worker, c_type='text/javascript'))
    register_script = (
        f'navigator.serviceWorker.register({json.dumps(worker_url)})'
        '.then(() => navigator.serviceWorker.ready)'
        '.then(() => { window.ready = true })'
    )
    start_url = str((server_url / 'echo_content').with_query(content=f'<script>{register_script}</script>'))

    # The `/headers` endpoint on the other origin echoes what it received with the later navigation.
    other_origin_url = str(redirect_server_url / 'headers')
    if page_navigates:
        # The page starts the later navigation by itself, while `Page.goto` still waits for it to load.
        redirect_script = f'location.href = {json.dumps(other_origin_url)}'
        controlled_url = str((server_url / 'echo_content').with_query(content=f'<script>{redirect_script}</script>'))
    else:
        controlled_url = str(server_url / 'headers')

    crawler = PlaywrightCrawler(browser_type=browser_type)
    controlled_navigation_headers = dict[str, str]()
    later_navigation_headers = dict[str, str]()

    @crawler.router.default_handler
    async def register_handler(context: PlaywrightCrawlingContext) -> None:
        await context.page.wait_for_function('() => window.ready')
        # The next page shares the browser context, so the service worker answers its navigation request.
        request_headers = {'Authorization': 'Bearer secret-token'}
        await context.add_requests([Request.from_url(controlled_url, label='controlled', headers=request_headers)])

    @crawler.router.handler('controlled')
    async def controlled_handler(context: PlaywrightCrawlingContext) -> None:
        controlled_navigation_headers.update(await context.response.request.all_headers())

        if page_navigates:
            await context.page.wait_for_url(other_origin_url)
        else:
            await context.page.goto(other_origin_url)

        later_navigation_headers.update(json.loads(await context.page.inner_text('body')))

    await crawler.run([start_url])

    # The service worker answered the navigation request, so it skipped the route and went without the headers.
    assert controlled_navigation_headers
    assert 'authorization' not in controlled_navigation_headers

    assert later_navigation_headers
    assert 'authorization' not in later_navigation_headers


async def test_pre_navigation_hook() -> None:
    crawler = PlaywrightCrawler(request_handler=mock.AsyncMock())
    visit = mock.Mock()

    @crawler.pre_navigation_hook
    async def some_hook(context: PlaywrightPreNavCrawlingContext) -> None:
        visit()
        await context.page.route('**/*', lambda route: route.fulfill(status=200))

    await crawler.run(['https://test.com', 'https://test.io'])

    assert visit.call_count == 2


async def test_proxy_set() -> None:
    # Configure crawler with proxy settings
    proxy_value = 'http://1111:1111'
    crawler = PlaywrightCrawler(proxy_configuration=ProxyConfiguration(proxy_urls=[proxy_value]))

    handler_data = {}

    mock_handler = mock.AsyncMock(return_value=None)
    crawler.router.default_handler(mock_handler)

    # Use pre_navigation_hook to verify proxy and configure playwright route
    @crawler.pre_navigation_hook
    async def some_hook(context: PlaywrightPreNavCrawlingContext) -> None:
        if context.proxy_info:
            # Store information about the used proxy
            handler_data['proxy'] = context.proxy_info.url

        # Emulate server response to prevent Playwright from making real requests
        await context.page.route('**/*', lambda route: route.fulfill(status=200))

    await crawler.run(['https://test.com'])

    assert handler_data.get('proxy') == proxy_value


@pytest.mark.parametrize(
    ('browser_type', 'expected_error_code'),
    [
        pytest.param('chromium', 'ERR_TUNNEL_CONNECTION_FAILED', id='chromium'),
        pytest.param('firefox', 'NS_ERROR_PROXY_BAD_GATEWAY', id='firefox'),
    ],
)
async def test_proxy_error_rotates_session(browser_type: BrowserType, expected_error_code: str) -> None:
    """A navigation that fails on the proxy raises `ProxyError` and retries with a new session."""

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        # The proxy refuses every `CONNECT` tunnel.
        with contextlib.suppress(asyncio.IncompleteReadError, ConnectionError):
            await reader.readuntil(b'\r\n\r\n')
            writer.write(b'HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n')
            await writer.drain()
        writer.close()

    server = await asyncio.start_server(handle, '127.0.0.1', 0)
    port = server.sockets[0].getsockname()[1]
    crawler = PlaywrightCrawler(
        browser_type=browser_type,
        proxy_configuration=ProxyConfiguration(proxy_urls=[f'http://127.0.0.1:{port}']),
        max_request_retries=1,
    )
    request_handler = AsyncMock()
    crawler.router.default_handler(request_handler)
    session_ids: list[str] = []
    failed = Mock()

    @crawler.error_handler
    async def error_handler(context: BasicCrawlingContext, _error: Exception) -> None:
        session_ids.append(context.session.id)

    @crawler.failed_request_handler
    async def failed_request_handler(context: BasicCrawlingContext, error: Exception) -> None:
        session_ids.append(context.session.id)
        failed(context.request.retry_count, error)

    # An HTTPS target makes the browser open a `CONNECT` tunnel. The host isn't a loopback address, which the browser
    # would reach without the proxy.
    async with server:
        await crawler.run(['https://crawlee.test/'])

    request_handler.assert_not_called()
    failed.assert_called_once()
    retry_count, error = failed.call_args.args
    assert isinstance(error, ProxyError)
    assert expected_error_code in str(error)
    assert retry_count == 1
    assert len(session_ids) == 2
    assert session_ids[0] != session_ids[1]


@pytest.mark.parametrize(
    'browser_type',
    [
        pytest.param('chromium', id='chromium'),
        pytest.param('firefox', id='firefox'),
    ],
)
async def test_navigation_error_without_proxy_is_not_proxy_error(browser_type: BrowserType) -> None:
    """A navigation that fails without a proxy raises Playwright's `Error`, not `ProxyError`."""

    async def handle(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        # The server closes every connection without a response.
        writer.close()

    server = await asyncio.start_server(handle, '127.0.0.1', 0)
    port = server.sockets[0].getsockname()[1]
    crawler = PlaywrightCrawler(browser_type=browser_type, max_request_retries=1)
    request_handler = AsyncMock()
    crawler.router.default_handler(request_handler)
    failed = Mock()

    @crawler.failed_request_handler
    async def failed_request_handler(context: BasicCrawlingContext, error: Exception) -> None:
        failed(context.request.retry_count, error)

    async with server:
        await crawler.run([f'http://127.0.0.1:{port}/'])

    request_handler.assert_not_called()
    failed.assert_called_once()
    retry_count, error = failed.call_args.args
    assert isinstance(error, PlaywrightError)
    assert retry_count == 1


@pytest.mark.run_alone
@pytest.mark.parametrize(
    'use_incognito_pages',
    [
        pytest.param(False, id='without-use-incognito-pages'),
        pytest.param(True, id='with-use-incognito-pages'),
    ],
)
async def test_isolation_cookies(*, use_incognito_pages: bool, server_url: URL) -> None:
    sessions_ids: list[str] = []
    sessions: dict[str, Session] = {}
    response_cookies: dict[str, dict[str, str]] = {}

    async with (
        BrowserPool(
            plugins=[PlaywrightBrowserPlugin(use_incognito_pages=use_incognito_pages)],
            browser_inactive_threshold=timedelta(minutes=10),
        ) as browser_pool,
        SessionPool(max_pool_size=1) as session_pool,
    ):
        crawler = PlaywrightCrawler(
            session_pool=session_pool,
            concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
            browser_pool=browser_pool,
        )

        @crawler.router.default_handler
        async def handler(context: PlaywrightCrawlingContext) -> None:
            sessions_ids.append(context.session.id)
            sessions[context.session.id] = cast('Session', context.session)
            response_data = json.loads(await context.response.text())
            response_cookies[context.session.id] = response_data.get('cookies')

            if context.request.unique_key == '1':
                # With the second request, we check the cookies in the session and set retire
                await context.add_requests(
                    [
                        Request.from_url(
                            str(server_url.with_path('/cookies')), unique_key='2', user_data={'retire_session': True}
                        )
                    ]
                )
                return

            if context.request.user_data.get('retire_session'):
                context.session.retire()

            if context.request.unique_key == '2':
                # The third request is made with a new session to make sure it does not use another session's cookies
                await context.add_requests([Request.from_url(str(server_url.with_path('/cookies')), unique_key='3')])

        await crawler.run(
            [
                # The first request sets the cookie in the session
                Request.from_url(str(server_url.with_path('set_cookies').extend_query(a=1)), unique_key='1'),
            ]
        )

    assert len(response_cookies) == 2
    assert len(sessions) == 2

    assert sessions_ids[0] == sessions_ids[1]

    sessions_cookies = {
        sessions_id: {
            cookie['name']: cookie['value'] for cookie in sessions[sessions_id].cookies.get_cookies_as_dicts()
        }
        for sessions_id in sessions_ids
    }

    assert len(sessions_cookies) == 2

    cookie_session_id = sessions_ids[0]
    clean_session_id = sessions_ids[2]

    assert cookie_session_id != clean_session_id

    # When using `use_incognito_pages` there should be full cookie isolation
    if use_incognito_pages:
        # The initiated cookies must match in both the response and the session store
        assert sessions_cookies[cookie_session_id] == response_cookies[cookie_session_id] == {'a': '1'}

        # For a clean session, the cookie should not be in the session store or in the response
        # This way we can be sure that no cookies are being leaked through the http client
        assert sessions_cookies[clean_session_id] == response_cookies[clean_session_id] == {}
    # Without `use_incognito_pages` we will have access to the session cookie,
    # but there will be a cookie leak via PlaywrightContext
    else:
        # The initiated cookies must match in both the response and the session store
        assert sessions_cookies[cookie_session_id] == response_cookies[cookie_session_id] == {'a': '1'}

        # PlaywrightContext makes cookies shared by all sessions that work with it.
        # So in this case a clean session contains the same cookies
        assert sessions_cookies[clean_session_id] == {'a': '1'}
        assert response_cookies[clean_session_id] == {'a': '1'}


async def test_save_cookies_after_handler_processing(server_url: URL) -> None:
    """Test that cookies are saved correctly."""
    async with SessionPool(max_pool_size=1) as session_pool:
        crawler = PlaywrightCrawler(session_pool=session_pool)

        session_ids = []

        @crawler.router.default_handler
        async def request_handler(context: PlaywrightCrawlingContext) -> None:
            # Simulate cookies installed from an external source in the browser
            await context.page.context.add_cookies([{'name': 'check', 'value': 'test', 'url': str(server_url)}])

            session_ids.append(context.session.id)

        await crawler.run([str(server_url)])

        assert len(session_ids) == 1

        check_session = await session_pool.get_session()

        assert check_session.id == session_ids[0]
        session_cookies = {cookie['name']: cookie['value'] for cookie in check_session.cookies.get_cookies_as_dicts()}

        assert session_cookies == {'check': 'test'}


async def test_save_response_cookies_disabled(server_url: URL) -> None:
    """Test that `save_response_cookies=False` keeps the cookies of the page out of the session."""
    async with SessionPool(max_pool_size=1) as session_pool:
        crawler = PlaywrightCrawler(session_pool=session_pool, save_response_cookies=False)
        handler_call = Mock()

        @crawler.router.default_handler
        async def request_handler(context: PlaywrightCrawlingContext) -> None:
            await context.page.context.add_cookies([{'name': 'check', 'value': 'test', 'url': str(server_url)}])
            handler_call(
                session_id=context.session.id,
                page_cookies={cookie['name'] for cookie in await context.page.context.cookies()},
            )

        await crawler.run([str(server_url.with_path('set_cookies').extend_query(a=1))])

        session = await session_pool.get_session()

        handler_call.assert_called_once_with(session_id=session.id, page_cookies={'a', 'check'})
        assert session.cookies.get_cookies_as_dicts() == []


async def test_send_request_sends_page_cookies(server_url: URL) -> None:
    """Test that `context.send_request` sends the cookies set by the navigation and by the page in the handler."""
    crawler = PlaywrightCrawler()
    sent_cookies: dict[str, str] = {}

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        await context.page.context.add_cookies([{'name': 'check', 'value': 'test', 'url': str(server_url)}])
        # The redirect sets a cookie, so its second request carries a `Cookie` header.
        response = await context.send_request(str(server_url.with_path('set_cookies').extend_query(b=2)))
        sent_cookies.update(json.loads(await response.read())['cookies'])

    await crawler.run([str(server_url.with_path('set_cookies').extend_query(a=1))])

    assert sent_cookies == {'a': '1', 'b': '2', 'check': 'test'}


async def test_send_request_merges_cookie_header_with_page_cookies(server_url: URL) -> None:
    """Test that `context.send_request` merges the `Cookie` header with the page cookies and the header wins."""
    crawler = PlaywrightCrawler()
    sent_cookies: list[list[str]] = []

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        await context.page.context.add_cookies(
            [
                {'name': 'manual', 'value': 'from_page', 'url': str(server_url)},
                {'name': 'from_page', 'value': '1', 'url': str(server_url)},
            ]
        )
        response = await context.send_request(str(server_url / 'headers'), headers={'cookie': 'manual=value'})
        cookie_header = json.loads(await response.read())['cookie']
        sent_cookies.append(sorted(cookie_header.split('; ')))

    await crawler.run([str(server_url)])

    assert sent_cookies == [['from_page=1', 'manual=value']]


async def test_send_request_skips_cookies_deleted_by_page(server_url: URL) -> None:
    """Test that `context.send_request` doesn't send a session cookie that the page deleted in the handler."""
    session_pool = SessionPool(max_pool_size=1)
    crawler = PlaywrightCrawler(session_pool=session_pool)
    sent_cookies: list[dict[str, str]] = []

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        await context.add_requests([Request.from_url(str(server_url / 'cookies'), label='second')])

    @crawler.router.handler('second')
    async def second_handler(context: PlaywrightCrawlingContext) -> None:
        await context.page.context.clear_cookies(name='a')
        response = await context.send_request(str(server_url / 'cookies'))
        sent_cookies.append(json.loads(await response.read())['cookies'])

    async with session_pool:
        await crawler.run([str(server_url.with_path('set_cookies').extend_query(a=1))])

    assert sent_cookies == [{}]


async def test_send_request_cookies_argument_replaces_page_cookies(server_url: URL) -> None:
    """Test that `context.send_request` with `cookies` sends none of the cookies of the browser context."""
    crawler = PlaywrightCrawler()
    sent_cookies: list[dict[str, str]] = []

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        cookies = SessionCookies([CookieParam(name='from_argument', value='1', domain=server_url.host or '')])
        matching = await context.send_request(str(server_url / 'cookies'), cookies=cookies)
        sent_cookies.append(json.loads(await matching.read())['cookies'])
        empty = await context.send_request(str(server_url / 'cookies'), cookies=SessionCookies())
        sent_cookies.append(json.loads(await empty.read())['cookies'])

    await crawler.run([str(server_url.with_path('set_cookies').extend_query(a=1))])

    assert sent_cookies == [{'from_argument': '1'}, {}]


async def test_read_write_cookies(server_url: URL) -> None:
    """Test that cookies are reloaded correctly."""
    async with SessionPool(max_pool_size=1) as session_pool:
        crawler = PlaywrightCrawler(session_pool=session_pool)

        playwright_cookies = []
        session_cookies = []

        # Check that no errors occur when reading and writing cookies.
        @crawler.router.default_handler
        async def request_handler(context: PlaywrightCrawlingContext) -> None:
            cookies = await context.page.context.cookies()
            playwright_cookies.extend(cookies)

            context.session.cookies.set_cookies_from_playwright_format(cookies)
            session_cookies.extend(context.session.cookies.get_cookies_as_dicts())

        await crawler.run([str(server_url / 'set_complex_cookies')])

        # Check that the cookie was received with `partitionKey`
        assert any('partitionKey' in cookie for cookie in playwright_cookies)

        assert len(playwright_cookies) == len(session_cookies)


async def test_session_cookie_without_domain_is_sent_on_navigation(server_url: URL) -> None:
    """A session cookie stored without a domain is sent with the navigation request."""
    sent_cookies: list[dict[str, str]] = []
    sessions: list[Session] = []

    async with SessionPool(
        max_pool_size=1, create_session_settings={'cookies': {'consent': 'accepted'}}
    ) as session_pool:
        crawler = PlaywrightCrawler(session_pool=session_pool, max_request_retries=0)

        @crawler.router.default_handler
        async def request_handler(context: PlaywrightCrawlingContext) -> None:
            sessions.append(cast('Session', context.session))
            sent_cookies.append((await context.response.json())['cookies'])

        await crawler.run([str(server_url / 'cookies')])

    assert sent_cookies == [{'consent': 'accepted'}]
    # The browser stores the cookie under the request host, which must not add a second cookie to the session.
    assert len(sessions) == 1
    assert len(sessions[0].cookies) == 1


@pytest.mark.parametrize(
    ('cookie_header', 'expected_cookies'),
    [
        pytest.param('theme=dark; lang=en', {'consent': 'accepted', 'theme': 'dark', 'lang': 'en'}, id='new-cookies'),
        pytest.param('consent=declined', {'consent': 'declined'}, id='same-name-as-session-cookie'),
        pytest.param('__Host-id=1; theme=dark', {'consent': 'accepted', 'theme': 'dark'}, id='rejected-cookie'),
    ],
)
async def test_cookie_header_is_sent_with_session_cookies(
    server_url: URL, cookie_header: str, expected_cookies: dict[str, str]
) -> None:
    """Cookies from a `Cookie` header are sent with the session cookies, also on later requests of the page."""
    async with SessionPool(
        max_pool_size=1, create_session_settings={'cookies': {'consent': 'accepted'}}
    ) as session_pool:
        crawler = PlaywrightCrawler(session_pool=session_pool, max_request_retries=0)
        sent_cookies: list[dict[str, str]] = []
        session_cookies: list[SessionCookies] = []

        @crawler.router.default_handler
        async def request_handler(context: PlaywrightCrawlingContext) -> None:
            session_cookies.append(context.session.cookies)
            sent_cookies.append((await context.response.json())['cookies'])
            sent_cookies.append(
                await context.page.evaluate("async () => (await (await fetch('/cookies')).json()).cookies")
            )

        await crawler.run([Request.from_url(str(server_url / 'cookies'), headers={'Cookie': cookie_header})])

        assert sent_cookies == [expected_cookies, expected_cookies]
        assert len(session_cookies) == 1
        cookies = {cookie['name']: cookie['value'] for cookie in session_cookies[0].get_cookies_as_dicts()}
        assert cookies == {'consent': 'accepted'}


@pytest.mark.parametrize(
    'browser_type',
    [
        pytest.param('chromium', id='chromium'),
        pytest.param('firefox', id='firefox'),
        pytest.param('webkit', id='webkit', marks=_SKIP_WEBKIT_ON_LINUX),
    ],
)
async def test_cookie_header_does_not_leak_to_other_requests(server_url: URL, browser_type: BrowserType) -> None:
    """Cookies from a `Cookie` header are gone from the shared browser context when their request finishes."""
    crawler = PlaywrightCrawler(
        browser_type=browser_type,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        max_request_retries=0,
    )
    sent_cookies: list[dict[str, str]] = []
    session_cookies: list[dict[str, str]] = []

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        sent_cookies.append((await context.response.json())['cookies'])
        session_cookies.append(
            {cookie['name']: cookie['value'] for cookie in context.session.cookies.get_cookies_as_dicts()}
        )
        if len(sent_cookies) == 1:
            # A cookie that the page changed is kept, like any other cookie that the page sets.
            await context.page.evaluate("document.cookie = 'theme=light; path=/'")
            await context.add_requests([str(server_url / 'cookies')])

    await crawler.run(
        [Request.from_url(str(server_url / 'cookies'), headers={'Cookie': 'auth=secret; theme=dark'}, unique_key='1')]
    )

    assert sent_cookies == [{'auth': 'secret', 'theme': 'dark'}, {'theme': 'light'}]
    assert session_cookies[0] == {}
    assert 'auth' not in session_cookies[1]


async def test_cookie_header_shared_by_concurrent_requests(server_url: URL) -> None:
    """A request that finishes does not remove a cookie that a concurrent request with the same header still uses."""
    crawler = PlaywrightCrawler(
        concurrency_settings=ConcurrencySettings(desired_concurrency=2, max_concurrency=2), max_request_retries=0
    )
    second_page_open = asyncio.Event()
    first_page_closed = asyncio.Event()
    sent_cookies: list[dict[str, str]] = []

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        if context.request.unique_key == '1':
            context.page.on('close', lambda _: first_page_closed.set())
            await asyncio.wait_for(second_page_open.wait(), timeout=30)
            return

        second_page_open.set()
        await asyncio.wait_for(first_page_closed.wait(), timeout=30)
        sent_cookies.append(await context.page.evaluate("async () => (await (await fetch('/cookies')).json()).cookies"))

    await crawler.run(
        [
            Request.from_url(str(server_url / 'cookies'), headers={'Cookie': 'auth=secret'}, unique_key=unique_key)
            for unique_key in ('1', '2')
        ]
    )

    assert sent_cookies == [{'auth': 'secret'}]


async def test_cookie_header_stays_set_while_concurrent_request_starts(
    server_url: URL, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A request with the same header doesn't replace or remove the header cookie of a request in progress."""
    crawler = PlaywrightCrawler(
        concurrency_settings=ConcurrencySettings(desired_concurrency=2, max_concurrency=2), max_request_retries=0
    )
    first_page_open = asyncio.Event()
    second_page_open = asyncio.Event()
    sent_cookies: list[dict[str, str]] = []
    auth_cookies: list[list[str]] = []

    @crawler.pre_navigation_hook
    async def set_session_cookie(context: PlaywrightPreNavCrawlingContext) -> None:
        context.session.cookies.set('auth', 'session')
        if context.request.unique_key == '2':
            await asyncio.wait_for(first_page_open.wait(), timeout=30)

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        sent_cookies.append((await context.response.json())['cookies'])
        if context.request.unique_key == '2':
            second_page_open.set()
            return

        browser_context = context.page.context
        add_cookies = browser_context.add_cookies

        async def add_and_record_cookies(cookies: Any) -> None:
            await add_cookies(cookies)
            auth_cookies.append([c['value'] for c in await browser_context.cookies() if c['name'] == 'auth'])

        # The first request could send its cookies at any time, so they are checked after each change by the second one.
        with monkeypatch.context() as patch:
            patch.setattr(browser_context, 'add_cookies', add_and_record_cookies)
            first_page_open.set()
            await asyncio.wait_for(second_page_open.wait(), timeout=30)

    await crawler.run(
        [
            Request.from_url(str(server_url / 'cookies'), headers={'Cookie': 'auth=header'}, unique_key=unique_key)
            for unique_key in ('1', '2')
        ]
    )

    assert sent_cookies == [{'auth': 'header'}, {'auth': 'header'}]
    assert auth_cookies
    assert all(values == ['header'] for values in auth_cookies)


@pytest.mark.parametrize('redirected', [pytest.param(False, id='direct'), pytest.param(True, id='redirect')])
@pytest.mark.parametrize(
    'session_cookie',
    [
        pytest.param(CookieParam(name='auth', value='session', domain='.app.localhost'), id='domain'),
        pytest.param(CookieParam(name='auth', value='session', domain='web.app.localhost', path='/cookies'), id='path'),
    ],
)
async def test_cookie_header_wins_over_session_cookie_of_other_scope(
    server_url: URL, session_cookie: CookieParam, *, redirected: bool
) -> None:
    """Only the header cookie is sent when the session cookie of the same name has another domain or path."""
    base_url = server_url.with_host('web.app.localhost')
    url = str(base_url / 'cookies')
    if redirected:
        # The session cookie may not match the URL of the request, only the one that it redirects to.
        url = str((base_url / 'redirect').with_query(url=url))
    raw_headers: list[str] = []
    session_cookies: list[dict[str, str]] = []

    async with SessionPool(max_pool_size=1, create_session_settings={'cookies': [session_cookie]}) as session_pool:
        crawler = PlaywrightCrawler(
            session_pool=session_pool,
            concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
            max_request_retries=0,
        )

        @crawler.router.default_handler
        async def request_handler(context: PlaywrightCrawlingContext) -> None:
            raw_headers.append((await context.response.request.all_headers()).get('cookie', ''))
            session_cookies.append({cookie['name']: cookie['value'] for cookie in context.session.cookies})

        # The first request leaves the session cookie in the browser context that all the requests share.
        await crawler.run(
            [
                Request.from_url(url, unique_key='1'),
                Request.from_url(url, headers={'Cookie': 'auth=header'}, unique_key='2'),
                Request.from_url(url, unique_key='3'),
            ]
        )

    # The session keeps its own cookie, so the next request without the header sends it again.
    assert raw_headers == ['auth=session', 'auth=header', 'auth=session']
    assert session_cookies == [{'auth': 'session'}] * 3


async def test_cookie_header_survives_failure_of_concurrent_request(server_url: URL) -> None:
    """A request that fails before its header cookies are set doesn't remove those of another request."""
    crawler = PlaywrightCrawler(
        concurrency_settings=ConcurrencySettings(desired_concurrency=2, max_concurrency=2), max_request_retries=0
    )
    first_page_open = asyncio.Event()
    second_page_closed = asyncio.Event()
    sent_cookies: list[dict[str, str]] = []

    @crawler.pre_navigation_hook
    async def fail_second_request(context: PlaywrightPreNavCrawlingContext) -> None:
        if context.request.unique_key == '2':
            await asyncio.wait_for(first_page_open.wait(), timeout=30)
            context.page.on('close', lambda _: second_page_closed.set())
            # The browser rejects this cookie, since it isn't secure.
            context.session.cookies.set('__Host-id', '1')

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        first_page_open.set()
        await asyncio.wait_for(second_page_closed.wait(), timeout=30)
        sent_cookies.append(await context.page.evaluate("async () => (await (await fetch('/cookies')).json()).cookies"))

    statistics = await crawler.run(
        [
            Request.from_url(str(server_url / 'cookies'), headers={'Cookie': 'auth=secret'}, unique_key=unique_key)
            for unique_key in ('1', '2')
        ]
    )

    assert statistics.requests_failed == 1
    assert sent_cookies == [{'auth': 'secret'}]


async def test_cookie_header_set_again_with_other_attributes_is_kept(server_url: URL) -> None:
    """A header cookie that the server sets again with new attributes is saved to the session."""
    crawler = PlaywrightCrawler(max_request_retries=0)
    session_cookies: list[CookieParam] = []
    browser_cookies: list[dict[str, Any]] = []

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        if context.request.unique_key == '1':
            session_cookies.extend(context.session.cookies.get_cookies_as_dicts())
            await context.add_requests([Request.from_url(str(server_url), unique_key='2')])
        else:
            browser_cookies.extend(dict(cookie) for cookie in await context.page.context.cookies())

    # The server sets `auth` with `HttpOnly`, and `theme` the same as the header does.
    url = str((server_url / 'set_cookies').with_query({'auth': 'secret; HttpOnly', 'theme': 'dark'}))
    await crawler.run([Request.from_url(url, headers={'Cookie': 'auth=secret; theme=dark'}, unique_key='1')])

    assert [(cookie['name'], cookie.get('http_only')) for cookie in session_cookies] == [('auth', True)]
    assert [(cookie['name'], cookie['httpOnly']) for cookie in browser_cookies] == [('auth', True)]


async def test_custom_fingerprint_uses_generator_options(server_url: URL) -> None:
    min_width = 300
    max_width = 600
    min_height = 500
    max_height = 1200

    fingerprint_generator = DefaultFingerprintGenerator(
        header_options=HeaderGeneratorOptions(browsers=['firefox'], operating_systems=['android']),
        screen_options=ScreenOptions(
            min_width=min_width, max_width=max_width, min_height=min_height, max_height=max_height
        ),
    )

    crawler = PlaywrightCrawler(headless=True, fingerprint_generator=fingerprint_generator)

    fingerprints = dict[str, Any]()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        for relevant_key in (
            'window.navigator.userAgent',
            'window.navigator.userAgentData',
            'window.screen.height',
            'window.screen.width',
        ):
            fingerprints[relevant_key] = await context.page.evaluate(f'()=>{relevant_key}')

    await crawler.run([str(server_url)])

    assert 'Firefox' in fingerprints['window.navigator.userAgent']
    assert fingerprints['window.navigator.userAgentData']['platform'] == 'Android'
    assert min_width <= int(fingerprints['window.screen.width']) <= max_width
    assert min_height <= int(fingerprints['window.screen.height']) <= max_height


async def test_custom_fingerprint_matches_header_user_agent(server_url: URL) -> None:
    """Test that generated fingerprint and header have matching user agent."""

    crawler = PlaywrightCrawler(headless=True, fingerprint_generator=DefaultFingerprintGenerator())
    response_headers = dict[str, str]()
    fingerprints = dict[str, str]()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        response = await context.response.text()
        context_response_headers = dict(json.loads(response))

        response_headers['User-Agent'] = context_response_headers['user-agent']
        fingerprints['window.navigator.userAgent'] = await context.page.evaluate('()=>window.navigator.userAgent')

    await crawler.run([str(server_url / 'headers')])

    assert response_headers['User-Agent'] == fingerprints['window.navigator.userAgent']


async def test_ignore_http_error_status_codes(server_url: URL) -> None:
    """Test that error codes that would normally trigger session error can be ignored."""
    crawler = PlaywrightCrawler(ignore_http_error_status_codes={403})
    target_url = str(server_url / 'status/403')
    mocked_handler = Mock()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        mocked_handler(context.request.url)

    await crawler.run([target_url])

    mocked_handler.assert_called_once_with(target_url)


async def test_blocked_status_codes(server_url: URL) -> None:
    """Test that a status code in `blocked_status_codes` rotates the session and fails with a `SessionError`."""
    crawler = PlaywrightCrawler(blocked_status_codes={402}, max_request_retries=1)
    failed_request_handler = AsyncMock()
    crawler.failed_request_handler(failed_request_handler)

    await crawler.run([str(server_url / 'status/402')])

    context, error = failed_request_handler.call_args.args
    assert isinstance(error, SessionError)
    assert context.request.retry_count == 1
    assert context.session.retired


async def test_additional_http_error_status_codes(server_url: URL) -> None:
    """Test that use of `additional_http_error_status_codes` can raise error on common status code."""
    crawler = PlaywrightCrawler(additional_http_error_status_codes={200})

    mocked_handler = Mock()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        mocked_handler(context.request.url)

    await crawler.run([str(server_url)])

    mocked_handler.assert_not_called()


async def test_launch_with_user_data_dir(tmp_path: Path, server_url: URL) -> None:
    """Check that the persist context is created in the specified folder in `user_data_dir`."""
    check_path = tmp_path / 'Default'
    crawler = PlaywrightCrawler(
        headless=True, user_data_dir=tmp_path, request_handler=mock.AsyncMock(return_value=None)
    )

    assert not check_path.exists()

    await crawler.run([str(server_url)])

    assert check_path.exists()


async def test_launch_with_user_data_dir_and_fingerprint(tmp_path: Path, server_url: URL) -> None:
    """Check that the persist context works with fingerprints."""
    check_path = tmp_path / 'Default'
    fingerprints = dict[str, str]()

    crawler = PlaywrightCrawler(
        headless=True,
        user_data_dir=tmp_path,
        request_handler=mock.AsyncMock(return_value=None),
        fingerprint_generator=DefaultFingerprintGenerator(),
    )

    @crawler.pre_navigation_hook
    async def some_hook(context: PlaywrightPreNavCrawlingContext) -> None:
        fingerprints['window.navigator.userAgent'] = await context.page.evaluate('()=>window.navigator.userAgent')

    assert not check_path.exists()

    await crawler.run([str(server_url)])

    assert check_path.exists()

    assert fingerprints['window.navigator.userAgent']
    assert 'headless' not in fingerprints['window.navigator.userAgent'].lower()


@pytest.mark.run_alone
async def test_get_snapshot(server_url: URL) -> None:
    crawler = PlaywrightCrawler()

    snapshot = None

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        nonlocal snapshot
        snapshot = await context.get_snapshot()

    await crawler.run([str(server_url)])

    assert snapshot is not None
    assert snapshot.html is not None
    assert snapshot.screenshot is not None
    # Check at least jpeg start and end expected bytes. Content is not relevant for the test.
    assert snapshot.screenshot.startswith(b'\xff\xd8')
    assert snapshot.screenshot.endswith(b'\xff\xd9')
    assert snapshot.html == HELLO_WORLD.decode('utf-8')


@pytest.mark.run_alone
async def test_error_snapshot_through_statistics(server_url: URL) -> None:
    """Test correct use of error snapshotter by the Playwright crawler.

    In this test the crawler will visit 4 pages.
    - 2 x page endpoints will return the same error
    - homepage endpoint will return unique error
    - headers endpoint will return no error
    """
    max_retries = 2
    crawler = PlaywrightCrawler(
        statistics=Statistics.with_default_state(save_error_snapshots=True), max_request_retries=max_retries
    )

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        if 'page' in context.request.url:
            raise RuntimeError('page error')
        if 'headers' in context.request.url:
            return
        raise RuntimeError('home error')

    await crawler.run(
        [str(server_url), str(server_url / 'page_1'), str(server_url / 'page_2'), str(server_url / 'headers')]
    )

    kvs = await crawler.get_key_value_store()
    kvs_content = {}

    async for key_info in kvs.iterate_keys():
        # Skip any non-error snapshot keys, e.g. CRAWLEE_REQUEST_QUEUE_STATE_.
        if 'ERROR_SNAPSHOT' not in key_info.key:
            continue
        kvs_content[key_info.key] = await kvs.get_value(key_info.key)

        assert set(key_info.key).issubset(ErrorSnapshotter.ALLOWED_CHARACTERS)
        if key_info.key.endswith('.jpg'):
            # Check at least jpeg start and end expected bytes. Content is not relevant for the test.
            assert kvs_content[key_info.key].startswith(b'\xff\xd8')
            assert kvs_content[key_info.key].endswith(b'\xff\xd9')
        elif 'page' in key_info.key:
            assert kvs_content[key_info.key] == GENERIC_RESPONSE.decode('utf-8')
        else:
            assert kvs_content[key_info.key] == HELLO_WORLD.decode('utf-8')

    # Three errors twice retried errors, but only 2 unique -> 4 (2 x (html and jpg)) artifacts expected.
    assert crawler.statistics.error_tracker.total == 3 * (max_retries + 1)
    assert crawler.statistics.error_tracker.unique_error_count == 2
    assert len(list(kvs_content.keys())) == 4


async def test_respect_robots_txt(server_url: URL) -> None:
    crawler = PlaywrightCrawler(respect_robots_txt_file=True)
    visit = mock.Mock()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        visit(context.request.url)
        await context.enqueue_links()

    await crawler.run([str(server_url / 'start_enqueue')])

    expected_visit_calls = [
        mock.call(str(server_url / 'start_enqueue')),
        mock.call(str(server_url / 'sub_index')),
        mock.call(str(server_url / 'base_page')),
        mock.call(str(server_url / 'base_subpath/page_5')),
    ]
    visit.assert_has_calls(expected_visit_calls, any_order=True)


async def test_respect_robots_txt_with_problematic_links(
    server_url: URL,
    no_robots_server_url: URL,
    unreachable_url: str,
) -> None:
    """Test checks the crawler behavior with links that may cause problems when attempting to retrieve robots.txt."""
    no_robots_url = str(no_robots_server_url / 'page')
    start_url = str(
        (server_url / 'problematic_links').with_query(unreachable_url=unreachable_url, no_robots_url=no_robots_url)
    )
    visit = mock.Mock()
    fail = mock.Mock()
    crawler = PlaywrightCrawler(respect_robots_txt_file=True)

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        visit(context.request.url)
        await context.enqueue_links(strategy='all')

    @crawler.failed_request_handler
    async def error_handler(context: BasicCrawlingContext, _error: Exception) -> None:
        fail(context.request.url)

    await crawler.run([start_url])

    # Email must be skipped.
    # An origin without robots.txt is still crawled, an unavailable file means unrestricted crawling.
    expected_visit_calls = [
        mock.call(start_url),
        mock.call(no_robots_url),
    ]
    visit.assert_has_calls(expected_visit_calls, any_order=True)

    # The unreachable URL cannot be connected to.
    expected_fail_calls = [
        mock.call(unreachable_url),
    ]
    fail.assert_has_calls(expected_fail_calls, any_order=True)


async def test_on_skipped_request(server_url: URL) -> None:
    """Links disallowed by robots.txt reach the skipped request callback as requests with their label and user data."""
    crawler = PlaywrightCrawler(respect_robots_txt_file=True)
    skip = mock.Mock()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        await context.enqueue_links(label='DETAIL', user_data={'source': 'start'})

    @crawler.on_skipped_request
    async def skipped_hook(request: Request, reason: SkippedReason) -> None:
        skip(request.url, request.label, request.user_data.get('source'), reason)

    await crawler.run([str(server_url / 'start_enqueue')])

    expected_skip_calls = [
        mock.call(str(server_url / 'page_1'), 'DETAIL', 'start', 'robots_txt'),
        mock.call(str(server_url / 'page_2'), 'DETAIL', 'start', 'robots_txt'),
        mock.call(str(server_url / 'page_3'), 'DETAIL', 'start', 'robots_txt'),
        mock.call(str(server_url / 'page_4'), 'DETAIL', 'start', 'robots_txt'),
    ]
    skip.assert_has_calls(expected_skip_calls, any_order=True)


async def test_send_request(server_url: URL) -> None:
    check_data: dict[str, Any] = {}

    crawler = PlaywrightCrawler()

    @crawler.pre_navigation_hook
    async def pre_hook(context: PlaywrightPreNavCrawlingContext) -> None:
        send_request_response = await context.send_request(str(server_url / 'user-agent'))
        check_data['pre_send_request'] = dict(json.loads(await send_request_response.read()))

    @crawler.post_navigation_hook
    async def post_hook(context: PlaywrightPostNavCrawlingContext) -> None:
        send_request_response = await context.send_request(str(server_url / 'user-agent'))
        check_data['post_send_request'] = dict(json.loads(await send_request_response.read()))

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        response = await context.response.text()
        check_data['default'] = dict(json.loads(response))
        send_request_response = await context.send_request(str(server_url / 'user-agent'))
        check_data['send_request'] = dict(json.loads(await send_request_response.read()))

    await crawler.run([str(server_url / 'user-agent')])

    assert check_data['default'].get('user-agent') is not None
    assert check_data['send_request'].get('user-agent') is not None

    assert check_data['pre_send_request'] == check_data['send_request']
    assert check_data['post_send_request'] == check_data['send_request']
    assert check_data['default'] == check_data['send_request']


async def test_send_request_with_client(server_url: URL) -> None:
    """Check that the persist context works with fingerprints."""
    check_data: dict[str, Any] = {}

    http_client = ImpitHttpClient(headers={'user-agent': 'My User-Agent'})
    crawler = PlaywrightCrawler(http_client=http_client)

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        response = await context.response.text()
        check_data['default'] = dict(json.loads(response))
        send_request_response = await context.send_request(str(server_url / 'user-agent'))
        check_data['send_request'] = dict(json.loads(await send_request_response.read()))

    async with http_client:
        await crawler.run([str(server_url / 'user-agent')])

    assert check_data['default'].get('user-agent') is not None
    assert check_data['send_request']['user-agent'] == 'My User-Agent'

    assert check_data['default'] != check_data['send_request']


async def test_send_request_includes_cookies_set_during_navigation(server_url: URL) -> None:
    """A session-backed HTTP client sends cookies the browser stored during navigation."""
    http_client = ImpitHttpClient()
    crawler = PlaywrightCrawler(http_client=http_client)
    observed: dict[str, dict[str, str]] = {}

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        page_cookies = await context.page.context.cookies()
        browser_cookies = {cookie['name']: cookie['value'] for cookie in page_cookies}
        response = await context.send_request(str(server_url / 'cookies'))
        observed['browser'] = browser_cookies
        observed['sent'] = json.loads(await response.read())['cookies']

    async with http_client:
        await crawler.run([str(server_url / 'set_complex_cookies')])

    assert observed['browser'].get('basic') == '1'
    assert observed['sent'].get('basic') == '1'


async def test_send_request_cookie_update_survives_handler(server_url: URL) -> None:
    """A session cookie updated by `send_request` is not overwritten by the older browser cookie after the handler."""
    http_client = ImpitHttpClient()
    crawler = PlaywrightCrawler(http_client=http_client)
    sessions: list[Session] = []

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        assert context.session is not None
        sessions.append(cast('Session', context.session))
        await context.send_request(str(server_url.with_path('set_cookies').extend_query(token='B')))

    async with http_client:
        await crawler.run([str(server_url.with_path('set_cookies').extend_query(token='A'))])

    assert len(sessions) == 1
    assert sessions[0].cookies['token'] == 'B'


async def test_send_request_cookie_update_in_post_navigation_hook_reaches_handler(server_url: URL) -> None:
    """A session cookie updated by `send_request` in a post-navigation hook is still on the session in the handler."""
    http_client = ImpitHttpClient()
    crawler = PlaywrightCrawler(http_client=http_client)
    handler_tokens: list[str | None] = []

    @crawler.post_navigation_hook
    async def post_navigation_hook(context: PlaywrightPostNavCrawlingContext) -> None:
        await context.send_request(str(server_url.with_path('set_cookies').extend_query(token='B')))

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        assert context.session is not None
        handler_tokens.append(context.session.cookies['token'])

    async with http_client:
        await crawler.run([str(server_url.with_path('set_cookies').extend_query(token='A'))])

    assert handler_tokens == ['B']


async def test_send_request_includes_cookies_set_in_post_navigation_hook(server_url: URL) -> None:
    """A session-backed HTTP client sends cookies a post-navigation hook stored in the browser."""
    http_client = ImpitHttpClient()
    crawler = PlaywrightCrawler(http_client=http_client)
    sent_cookies: list[dict[str, str]] = []

    @crawler.post_navigation_hook
    async def post_navigation_hook(context: PlaywrightPostNavCrawlingContext) -> None:
        await context.page.context.add_cookies([{'name': 'hook', 'value': '1', 'url': str(server_url)}])

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        response = await context.send_request(str(server_url / 'cookies'))
        sent_cookies.append(json.loads(await response.read())['cookies'])

    async with http_client:
        await crawler.run([str(server_url)])

    assert len(sent_cookies) == 1
    assert sent_cookies[0].get('hook') == '1'


async def test_extract_links(server_url: URL) -> None:
    crawler = PlaywrightCrawler()
    extracted_links: list[str] = []

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        links = await context.extract_links(exclude=[Glob(f'{server_url}sub_index')])
        extracted_links.extend(request.url for request in links)

    await crawler.run([str(server_url / 'start_enqueue')])

    assert len(extracted_links) == 1
    assert extracted_links[0] == str(server_url / 'page_1')


@pytest.mark.parametrize(
    ('base', 'expected_path'),
    [
        pytest.param('{origin}/abs/', '/abs/page', id='absolute-base'),
        pytest.param('/sub/', '/sub/page', id='relative-base'),
        pytest.param('http://[bad', '/page', id='invalid-base'),
        pytest.param('mailto:a@b.c', '/page', id='non-hierarchical-base'),
    ],
)
async def test_extract_links_base_href(server_url: URL, base: str, expected_path: str) -> None:
    """Links are resolved against `<base href>`, a relative one against the page URL, and an invalid one is ignored."""
    crawler = PlaywrightCrawler()
    handler = mock.AsyncMock()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        links = await context.extract_links()
        await handler([request.url for request in links])

    page = f'<head><base href="{base.format(origin=server_url.origin())}"></head><body><a href="page">Page</a></body>'
    await crawler.run([str((server_url / 'echo_content').with_query(content=page))])

    handler.assert_awaited_once_with([str(server_url.with_path(expected_path))])


async def test_extract_links_whitespace(server_url: URL) -> None:
    """The whitespace around a link is ignored."""
    crawler = PlaywrightCrawler()
    handler = mock.AsyncMock()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        links = await context.extract_links()
        await handler([request.url for request in links])

    page = '<body><a href="  /page  ">Page</a></body>'
    await crawler.run([str((server_url / 'echo_content').with_query(content=page))])

    handler.assert_awaited_once_with([str(server_url / 'page')])


async def test_extract_non_href_links(server_url: URL) -> None:
    crawler = PlaywrightCrawler()
    extracted_links: list[str] = []

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        links = await context.extract_links(selector='li', attribute='data-href')
        extracted_links.extend(request.url for request in links)

    await crawler.run([str(server_url / 'non_href_links')])

    assert len(extracted_links) == 1
    assert extracted_links[0] == str(server_url / 'page_2')


async def test_debug_log_on_response_carries_status_code(server_url: URL, caplog: pytest.LogCaptureFixture) -> None:
    """At DEBUG, the crawler logs the received response with the request context and its status code."""
    crawler = PlaywrightCrawler(request_handler=mock.AsyncMock())
    url = str(server_url)

    with caplog.at_level(logging.DEBUG, logger=crawler.log.name):
        await crawler.run([url])

    responses = [record for record in caplog.records if record.getMessage() == 'Received a response']
    assert len(responses) == 1
    response = cast('Any', responses[0])
    assert response.url == url
    assert response.status_code == 200


async def test_reduced_logs_from_playwright_navigation_timeout(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)
    crawler = PlaywrightCrawler(configure_logging=False)
    non_existent_page = 'https://totally-non-existing-site.com/blablablba'

    # Capture all logs from the 'crawlee' logger at INFO level or higher
    with caplog.at_level(logging.INFO, logger='crawlee'):
        await crawler.run([Request.from_url(non_existent_page)])

    expected_summarized_log = (
        f'Retrying request to {non_existent_page} due to: Page.goto: net::ERR_NAME_NOT_RESOLVED at {non_existent_page}'
    )

    # Find the Playwright specific error message in the logs
    found_playwright_message = False
    for record in caplog.records:
        if record.message and expected_summarized_log in record.message:
            full_message = (record.message or '') + (record.exc_text or '')
            assert '\n' not in full_message
            found_playwright_message = True
            break

    assert found_playwright_message, 'Expected log message about request handler error was not found.'


@pytest.mark.parametrize(
    ('queue_name', 'queue_alias', 'by_id'),
    [
        pytest.param('named-queue', None, False, id='with-rq-name'),
        pytest.param(None, 'alias-queue', False, id='with-rq-alias'),
        pytest.param('id-queue', None, True, id='with-rq-id'),
    ],
)
async def test_enqueue_links_with_rq_param(
    server_url: URL, queue_name: str | None, queue_alias: str | None, *, by_id: bool
) -> None:
    crawler = PlaywrightCrawler()
    rq = await RequestQueue.open(name=queue_name, alias=queue_alias)
    if by_id:
        queue_name = None
        queue_id = rq.id
    else:
        queue_id = None
    visit_urls: set[str] = set()

    @crawler.router.default_handler
    async def handler(context: PlaywrightCrawlingContext) -> None:
        visit_urls.add(context.request.url)
        await context.enqueue_links(rq_id=queue_id, rq_name=queue_name, rq_alias=queue_alias)

    await crawler.run([str(server_url / 'start_enqueue')])

    requests_from_queue: list[str] = []
    while request := await rq.fetch_next_request():
        requests_from_queue.append(request.url)

    assert set(requests_from_queue) == {str(server_url / 'page_1'), str(server_url / 'sub_index')}
    assert visit_urls == {str(server_url / 'start_enqueue')}

    await rq.drop()


@pytest.mark.parametrize(
    ('queue_name', 'queue_alias', 'by_id'),
    [
        pytest.param('named-queue', None, False, id='with-rq-name'),
        pytest.param(None, 'alias-queue', False, id='with-rq-alias'),
        pytest.param('id-queue', None, True, id='with-rq-id'),
    ],
)
async def test_enqueue_links_requests_with_rq_param(
    server_url: URL, queue_name: str | None, queue_alias: str | None, *, by_id: bool
) -> None:
    crawler = PlaywrightCrawler()
    rq = await RequestQueue.open(name=queue_name, alias=queue_alias)
    if by_id:
        queue_name = None
        queue_id = rq.id
    else:
        queue_id = None
    visit_urls: set[str] = set()

    check_requests: list[str] = [
        'https://a.placeholder.com',
        'https://b.placeholder.com',
        'https://c.placeholder.com',
    ]

    @crawler.router.default_handler
    async def handler(context: PlaywrightCrawlingContext) -> None:
        visit_urls.add(context.request.url)
        await context.enqueue_links(
            requests=check_requests, rq_id=queue_id, rq_name=queue_name, rq_alias=queue_alias, strategy='all'
        )

    await crawler.run([str(server_url / 'start_enqueue')])

    requests_from_queue: list[str] = []
    while request := await rq.fetch_next_request():
        requests_from_queue.append(request.url)

    assert set(requests_from_queue) == set(check_requests)
    assert visit_urls == {str(server_url / 'start_enqueue')}

    await rq.drop()


@pytest.mark.parametrize(
    ('queue_id', 'queue_name', 'queue_alias'),
    [
        pytest.param('named-queue', 'alias-queue', None, id='rq-name-and-rq-alias'),
        pytest.param('named-queue', None, 'id-queue', id='rq-name-and-rq-id'),
        pytest.param(None, 'alias-queue', 'id-queue', id='rq-alias-and-rq-id'),
        pytest.param('named-queue', 'alias-queue', 'id-queue', id='rq-name-and-rq-alias-and-rq-id'),
    ],
)
async def test_enqueue_links_error_with_multi_params(
    server_url: URL, queue_id: str | None, queue_name: str | None, queue_alias: str | None
) -> None:
    crawler = PlaywrightCrawler()

    @crawler.router.default_handler
    async def handler(context: PlaywrightCrawlingContext) -> None:
        with pytest.raises(ValueError, match='Cannot use both `rq_name` and `rq_alias`'):
            await context.enqueue_links(rq_id=queue_id, rq_name=queue_name, rq_alias=queue_alias)

    await crawler.run([str(server_url / 'start_enqueue')])


async def test_navigation_timeout_on_slow_page_load(server_url: URL) -> None:
    crawler = PlaywrightCrawler(
        navigation_timeout=timedelta(seconds=1),
        max_request_retries=0,
    )

    request_handler = AsyncMock()
    crawler.router.default_handler(request_handler)

    failed_request_handler = AsyncMock()
    crawler.failed_request_handler(failed_request_handler)

    result = await crawler.run([str((server_url / 'slow').with_query(delay=2))])

    assert result.requests_failed == 1
    assert result.requests_succeeded == 0

    assert request_handler.call_count == 0

    assert failed_request_handler.call_count == 1
    assert isinstance(failed_request_handler.call_args[0][1], TimeoutError)


async def test_navigation_timeout_applies_to_hooks(server_url: URL) -> None:
    crawler = PlaywrightCrawler(
        navigation_timeout=timedelta(seconds=0.5),
        max_request_retries=0,
    )

    request_handler = AsyncMock()
    crawler.router.default_handler(request_handler)
    crawler.pre_navigation_hook(lambda _: asyncio.sleep(1))

    # Pre-navigation hook takes 1 second (exceeds navigation timeout), so the URL will not be handled
    result = await crawler.run([str(server_url)])

    assert result.requests_failed == 1
    assert result.requests_succeeded == 0
    assert request_handler.call_count == 0


@pytest.mark.parametrize(
    ('hook_type', 'navigation_timeout'),
    [
        # A pre-navigation hook extends the budget before `goto` starts, so a tight budget is enough.
        pytest.param('pre', timedelta(seconds=1), id='pre-navigation-hook'),
        # A post-navigation hook can extend the budget only after `goto` finishes, so the budget leaves room for a
        # slow `goto` on a loaded runner.
        pytest.param('post', timedelta(seconds=5), id='post-navigation-hook'),
    ],
)
async def test_extend_timeout_from_nav_hook(
    server_url: URL, hook_type: Literal['pre', 'post'], navigation_timeout: timedelta
) -> None:
    """Test that `extend_timeout` from a navigation hook lets the navigation phase run past its timeout."""
    crawler = PlaywrightCrawler(navigation_timeout=navigation_timeout, max_request_retries=0)

    request_handler = AsyncMock()
    crawler.router.default_handler(request_handler)

    failed_request_handler = AsyncMock()
    crawler.failed_request_handler(failed_request_handler)

    async def slow_hook(context: BasicCrawlingContext) -> None:
        await context.extend_timeout(timedelta(seconds=10))
        await asyncio.sleep(navigation_timeout.total_seconds() + 0.5)

    if hook_type == 'pre':
        crawler.pre_navigation_hook(slow_hook)
    else:
        crawler.post_navigation_hook(slow_hook)

    result = await crawler.run([str(server_url)])

    failed_request_handler.assert_not_called()
    assert result.requests_succeeded == 1
    assert request_handler.call_count == 1


async def test_slow_navigation_does_not_count_toward_handler_timeout(server_url: URL) -> None:
    crawler = PlaywrightCrawler(request_handler_timeout=timedelta(seconds=0.5))

    request_handler = AsyncMock()
    crawler.router.default_handler(request_handler)

    # Navigation takes 1 second (exceeds handler timeout), but should still succeed
    result = await crawler.run([str((server_url / 'slow').with_query(delay=1))])

    assert result.requests_failed == 0
    assert result.requests_succeeded == 1
    assert request_handler.call_count == 1


async def test_request_state(server_url: URL) -> None:
    queue = await RequestQueue.open(alias='playwright_request_state')
    crawler = PlaywrightCrawler(request_manager=queue)

    success_request = Request.from_url(str(server_url))
    assert CrawlingRequest.from_request(success_request).state == RequestState.UNPROCESSED

    error_request = Request.from_url(str(server_url / 'error'), user_data={'cause_error': True})

    requests_states: dict[str, dict[str, RequestState]] = {success_request.unique_key: {}, error_request.unique_key: {}}

    @crawler.pre_navigation_hook
    async def pre_navigation_hook(context: PlaywrightPreNavCrawlingContext) -> None:
        requests_states[context.request.unique_key]['pre_navigation'] = context.request.state

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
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


async def test_enqueue_links_with_limit(server_url: URL) -> None:
    start_url = str(server_url / 'sub_index')
    requests = [start_url]

    crawler = PlaywrightCrawler()
    visit = mock.Mock()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        visit(context.request.url)
        await context.enqueue_links(limit=1)

    await crawler.run(requests)

    # Only one link should be enqueued from sub_index due to the limit
    expected_visit_calls = [
        mock.call(start_url),
        mock.call(str(server_url / 'page_3')),
    ]
    visit.assert_has_calls(expected_visit_calls, any_order=True)


async def test_enqueue_links_limit_applied_after_transform(server_url: URL) -> None:
    """Requests skipped by `transform_request_function` don't count towards the `limit` of `enqueue_links`."""
    crawler = PlaywrightCrawler()
    visit = mock.Mock()

    def skip_page_3(request_options: RequestOptions) -> RequestOptions | RequestTransformAction:
        if request_options['url'].endswith('/page_3'):
            return 'skip'
        return 'unchanged'

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        await context.enqueue_links(limit=1, transform_request_function=skip_page_3, label='child')

    @crawler.router.handler('child')
    async def child_handler(context: PlaywrightCrawlingContext) -> None:
        visit(context.request.url)

    await crawler.run([str(server_url / 'sub_index')])

    visited = {call.args[0] for call in visit.call_args_list}
    assert visited == {str(server_url / 'page_2')}


async def test_playwright_crawler_pre_navigation_hook_execution(server_url: URL) -> None:
    """Test that pre-navigation hooks are executed."""
    crawler = PlaywrightCrawler(request_handler=AsyncMock())

    call_mock = AsyncMock()

    # Register pre navigation hook.
    @crawler.pre_navigation_hook
    async def pre_nav_hook(context: PlaywrightPreNavCrawlingContext) -> None:
        await call_mock(context.page.url)

    await crawler.run([str(server_url)])

    # `pre_navigation_hook` is called before the request is made, so the loaded URL should be 'about:blank'.
    call_mock.assert_called_once_with('about:blank')


async def test_playwright_crawler_post_navigation_hook_execution(server_url: URL) -> None:
    """Test that post-navigation hooks are executed."""
    crawler = PlaywrightCrawler(request_handler=AsyncMock())

    call_mock = AsyncMock()

    # Register post navigation hook.
    @crawler.post_navigation_hook
    async def post_nav_hook(context: PlaywrightPostNavCrawlingContext) -> None:
        await call_mock(context.page.url)

    await crawler.run([str(server_url)])

    # `post_navigation_hook` is called after the request is made, so the loaded URL should be the result URL.
    call_mock.assert_called_once_with(str(server_url))


async def test_playwright_navigation_hooks_order(server_url: URL) -> None:
    """Test that post-navigation hooks are executed in correct order."""
    execution_order = []

    crawler = PlaywrightCrawler()

    #  Register final context handler.
    @crawler.router.default_handler
    async def default_request_handler(_context: PlaywrightCrawlingContext) -> None:
        execution_order.append('final handler')

    #  Register pre navigation hook.
    @crawler.pre_navigation_hook
    async def pre_nav_hook_1(_context: PlaywrightPreNavCrawlingContext) -> None:
        execution_order.append('pre-navigation-hook 1')

    #  Register pre navigation hook.
    @crawler.pre_navigation_hook
    async def pre_nav_hook(_context: PlaywrightPreNavCrawlingContext) -> None:
        execution_order.append('pre-navigation-hook 2')

    #  Register post navigation hook.
    @crawler.post_navigation_hook
    async def post_nav_hook_1(_context: PlaywrightPostNavCrawlingContext) -> None:
        execution_order.append('post-navigation-hook 1')

    #  Register post navigation hook.
    @crawler.post_navigation_hook
    async def post_nav_hook_2(_context: PlaywrightPostNavCrawlingContext) -> None:
        execution_order.append('post-navigation-hook 2')

    await crawler.run([str(server_url)])

    assert execution_order == [
        'pre-navigation-hook 1',
        'pre-navigation-hook 2',
        'post-navigation-hook 1',
        'post-navigation-hook 2',
        'final handler',
    ]


async def test_error_handler_can_access_page(server_url: URL) -> None:
    """Test that the error handler can access the Page object via PlaywrightCrawlingContext."""

    crawler = PlaywrightCrawler(max_request_retries=2)

    request_handler = mock.AsyncMock(side_effect=RuntimeError('Intentional crash'))
    crawler.router.default_handler(request_handler)

    error_handler_calls: list[str] = []

    @crawler.error_handler
    async def error_handler(context: BasicCrawlingContext | PlaywrightCrawlingContext, _error: Exception) -> None:
        if isinstance(context, PlaywrightCrawlingContext):
            error_handler_calls.append(await context.page.content())

    failed_handler_calls: list[str] = []

    @crawler.failed_request_handler
    async def failed_handler(context: BasicCrawlingContext | PlaywrightCrawlingContext, _error: Exception) -> None:
        if isinstance(context, PlaywrightCrawlingContext):
            failed_handler_calls.append(await context.page.content())

    await crawler.run([str(server_url / 'hello-world')])

    # Each handler records page content only when it received a `PlaywrightCrawlingContext`. On CI (notably Windows
    # under `xdist` load) navigation can spuriously fail with `net::ERR_NO_BUFFER_SPACE` before the page is created,
    # yielding a `BasicCrawlingContext` that never reached the page.
    #
    # The error handler runs on every retry, so at least one attempt must have reached the page, and every attempt that
    # did must expose its HTML.
    assert set(error_handler_calls) == {HELLO_WORLD.decode()}
    # The failed-request handler runs only on the final attempt, which may itself be a non-navigated one, so an empty
    # result is legitimate here. Any content it did record must still be the page HTML.
    assert set(failed_handler_calls) <= {HELLO_WORLD.decode()}


async def test_throttled_429_is_deferred(monkeypatch: pytest.MonkeyPatch) -> None:
    """A throttled 429 is retried later without spending a retry or session reputation."""
    url = 'https://throttled.placeholder.com/page'
    throttler = await open_throttler_held_until_reclaim(monkeypatch)
    record_pacing_signal = Mock(wraps=throttler.record_pacing_signal)
    monkeypatch.setattr(throttler, 'record_pacing_signal', record_pacing_signal)
    failed_request_handler = AsyncMock()
    session_pool = SessionPool(max_pool_size=1)
    crawler = PlaywrightCrawler(
        request_manager=throttler,
        session_pool=session_pool,
        max_request_retries=0,
    )
    crawler.failed_request_handler(failed_request_handler)
    statuses = [429, 200]
    handled: list[PlaywrightCrawlingContext] = []

    @crawler.pre_navigation_hook
    async def fulfill_with_next_status(context: PlaywrightPreNavCrawlingContext) -> None:
        status = statuses.pop(0)
        await context.page.route(url, lambda route: route.fulfill(status=status, body='<html></html>'))

    @crawler.router.default_handler
    async def handler(context: PlaywrightCrawlingContext) -> None:
        handled.append(context)

    async with session_pool:
        await crawler.run([url])

    assert [context.response.status for context in handled] == [200]
    failed_request_handler.assert_not_called()
    record_pacing_signal.assert_called_once()
    assert handled[0].request.retry_count == 0
    session = cast('Session', handled[0].session)
    assert session.error_score == 0
