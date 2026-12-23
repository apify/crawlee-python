from __future__ import annotations

import asyncio
import json
import logging
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, Mock

import pytest
from playwright.async_api import Error as PlaywrightError
from playwright.async_api import Page

from crawlee import ConcurrencySettings, CrawlingRequest, Glob, Request
from crawlee.crawlers import PlaywrightCrawler
from crawlee.request_loaders import AddRequestsResult
from crawlee.storages import RequestQueue
from tests.integration import server

if TYPE_CHECKING:
    from yarl import URL

    from crawlee import RequestTransformAction
    from crawlee._request import RequestOptions
    from crawlee.crawlers import PlaywrightCrawlingContext, PlaywrightPreNavCrawlingContext


def _page_url(server_url: URL, body: str) -> str:
    """Get the URL of a page with the given body."""
    return str((server_url / 'echo_content').with_query(content=f'<html><body>{body}</body></html>'))


async def _crawl_clicked(
    server_url: URL, body: str, *, selector: str = '.link', crawler: PlaywrightCrawler | None = None, **kwargs: Any
) -> dict[str, tuple[Request, str]]:
    """Click the elements of a page with the given body and crawl the enqueued requests.

    Checks that the clicked page stays open at its URL and that it leaves no popup behind. Returns the enqueued requests
    and the text of their pages by the path and the query of their URLs.
    """
    crawler = crawler or PlaywrightCrawler()
    page_url = _page_url(server_url, body)
    results = dict[str, tuple[Request, str]]()
    clicked = Mock()

    @crawler.router.default_handler
    async def click_handler(context: PlaywrightCrawlingContext) -> None:
        open_pages = context.page.context.pages
        await context.enqueue_links_by_clicking_elements(selector=selector, label='CLICKED', **kwargs)
        assert context.page.url.split('#')[0] == page_url
        assert context.page.context.pages == open_pages
        clicked()

    @crawler.router.handler('CLICKED')
    async def clicked_handler(context: PlaywrightCrawlingContext) -> None:
        key = context.request.url.removeprefix(str(server_url).rstrip('/'))
        assert key not in results
        results[key] = (context.request, await context.page.inner_text('body'))

    stats = await crawler.run([page_url])

    clicked.assert_called_once_with()
    assert stats.requests_failed == 0
    return results


@pytest.mark.parametrize(
    'body',
    [
        pytest.param('<a class="link" href="/page_x">x</a>', id='href'),
        pytest.param('<div class="link" onclick="location.href = `/page_x`">x</div>', id='location'),
        pytest.param(
            '<div class="link" onclick="setTimeout(() => { location.href = `/page_x` }, 300)">x</div>',
            id='delayed-location',
        ),
        pytest.param('<div class="link" onclick="history.pushState({}, ``, `/page_x`)">x</div>', id='push-state'),
        pytest.param('<div class="link" onclick="history.replaceState({}, ``, `page_x`)">x</div>', id='replace-state'),
        pytest.param('<div class="link" onclick="window.open(`/page_x`)">x</div>', id='popup'),
        pytest.param('<a class="link" href="/page_x" target="_blank" rel="noopener">x</a>', id='noopener-popup'),
        pytest.param(
            '<div class="link" onclick="const w = window.open(); setTimeout(() => { w.location = `/page_x` }, 200)">x'
            '</div>',
            id='popup-navigated-later',
        ),
        pytest.param(
            '<div style="display: none"><span class="link" onclick="location.href = `/page_x`"></span></div>'
            '<div class="link" onclick="location.href = `/page_x`" style="width: 0; height: 0"></div>',
            id='element-without-size',
        ),
    ],
)
async def test_enqueues_navigation(server_url: URL, body: str) -> None:
    """Test that each way of navigating from a click handler is enqueued, and that the page stays where it is."""
    results = await _crawl_clicked(server_url, body, click_options={'timeout': 1000})

    assert list(results) == ['/page_x']
    assert results['/page_x'][0].method == 'GET'
    assert not results['/page_x'][0].headers


async def test_enqueues_all_elements(server_url: URL) -> None:
    """Test that a navigation of one element does not prevent the next ones from being clicked."""
    links = [
        '<div class="link" onclick="location.href = `/a`">a</div>',
        '<div class="link" onclick="window.open(`/b`)">b</div>',
        '<div class="link" onclick="history.pushState({}, ``, `/c`)">c</div>',
        '<div class="link">nothing</div>',
        '<div class="link" onclick="history.back()">back</div>',
        '<div class="link" onclick="location.href = `mailto:a@example.com`">mail</div>',
        '<a class="link" href="/d">d</a>',
        '<a class="link" href="/d">the same d</a>',
        '<a href="/not-clicked">e</a>',
    ]

    results = await _crawl_clicked(server_url, ''.join(links))

    assert set(results) == {'/a', '/b', '/c', '/d'}


@pytest.mark.parametrize('target', [pytest.param('_self', id='same-page'), pytest.param('_blank', id='popup')])
async def test_enqueues_form_submissions(server_url: URL, target: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that forms with the same URL are enqueued with their method, headers and payload, and sent only once."""
    post_endpoint = AsyncMock(side_effect=server.post_echo)
    monkeypatch.setattr(server, 'post_echo', post_endpoint)
    forms = [
        f'<form method="post" action="/post" target="{target}"><input name="id" value="{i}"><button class="link">'
        '</button></form>'
        for i in range(2)
    ]
    crawler = PlaywrightCrawler()
    handled = list[tuple[Request, dict]]()

    @crawler.router.default_handler
    async def click_handler(context: PlaywrightCrawlingContext) -> None:
        await context.enqueue_links_by_clicking_elements(selector='.link', label='CLICKED')

    @crawler.router.handler('CLICKED')
    async def clicked_handler(context: PlaywrightCrawlingContext) -> None:
        handled.append((context.request, json.loads(await context.page.inner_text('pre'))))

    await crawler.run([_page_url(server_url, ''.join(forms))])

    assert sorted((request.method, request.payload, page['form']['id']) for request, page in handled) == [
        ('POST', b'id=0', '0'),
        ('POST', b'id=1', '1'),
    ]
    assert post_endpoint.await_count == 2
    for request, _ in handled:
        assert request.headers['content-type'] == 'application/x-www-form-urlencoded'
        assert not {'user-agent', 'accept-language', 'cookie'} & set(request.headers)
        assert not [name for name in request.headers if name.startswith('sec-ch-')]


async def test_deduplicates_multipart_form_of_several_pages(server_url: URL) -> None:
    """Test that a multipart form which is on several pages is enqueued once for each content."""
    crawler = PlaywrightCrawler()
    requests = list[Request]()

    @crawler.router.default_handler
    async def click_handler(context: PlaywrightCrawlingContext) -> None:
        await context.enqueue_links_by_clicking_elements(selector='.link', label='CLICKED')

    @crawler.router.handler('CLICKED')
    async def clicked_handler(context: PlaywrightCrawlingContext) -> None:
        requests.append(context.request)

    forms = ''.join(
        f'<form method="post" action="/post" enctype="multipart/form-data"><input name="id" value="{i}">'
        '<button class="link"></button></form>'
        for i in range(2)
    )
    stats = await crawler.run([_page_url(server_url, f'{forms}{page}') for page in range(3)])

    assert stats.requests_failed == 0
    assert len(requests) == 2
    payloads = list[bytes]()
    for request in requests:
        boundary = request.headers['content-type'].removeprefix('multipart/form-data; boundary=').encode()
        assert request.payload is not None
        assert request.payload.startswith(b'--' + boundary + b'\r\n')
        assert request.payload.rstrip().endswith(b'--' + boundary + b'--')
        payloads.append(request.payload.split(b'\r\n')[3])
    assert sorted(payloads) == [b'0', b'1']


async def test_deduplicates_form_by_url_only(server_url: URL) -> None:
    """Test that a form with a different payload on each page can be deduplicated by its URL."""
    crawler = PlaywrightCrawler()
    clicked = Mock()

    def transform(options: RequestOptions) -> RequestOptions:
        options['use_extended_unique_key'] = False
        return options

    @crawler.router.default_handler
    async def click_handler(context: PlaywrightCrawlingContext) -> None:
        await context.enqueue_links_by_clicking_elements(
            selector='.link', label='CLICKED', transform_request_function=transform
        )

    @crawler.router.handler('CLICKED')
    async def clicked_handler(_: PlaywrightCrawlingContext) -> None:
        clicked()

    form = '<form method="post" action="/post"><input name="token" value="{}"><button class="link"></button></form>'
    stats = await crawler.run([_page_url(server_url, form.format(page)) for page in range(3)])

    assert stats.requests_failed == 0
    clicked.assert_called_once_with()


async def test_filters_and_request_options(server_url: URL) -> None:
    """Test that the clicked links can be filtered and customized in the same way as with `enqueue_links`."""
    links = [f'<div class="link" onclick="location.href = `{url}`"></div>' for url in ('/a/1', '/a/2', '/a/3', '/a/4')]
    links += ['<div class="link" onclick="location.href = `/b/1`"></div>']
    links += ['<div class="link" onclick="location.href = `https://other.placeholder.com/a/1`"></div>']

    def transform(options: RequestOptions) -> RequestOptions | RequestTransformAction:
        if options['url'].endswith('/a/2'):
            return 'skip'
        if options['url'].endswith('/a/3'):
            options['user_data'] = {'key': 'changed'}
            return options
        return 'unchanged'

    results = await _crawl_clicked(
        server_url,
        ''.join(links),
        include=[Glob('http*://**/a/*')],
        exclude=[Glob('http://**/4')],
        user_data={'key': 'value'},
        transform_request_function=transform,
    )

    assert {path: request.user_data['key'] for path, (request, _) in results.items()} == {
        '/a/1': 'value',
        '/a/3': 'changed',
    }


async def test_transform_after_filters(server_url: URL) -> None:
    """A request changed by `transform_request_function` isn't filtered again and keeps the strategy it got there."""

    def transform(options: RequestOptions) -> RequestOptions:
        options['url'] = options['url'].replace('/a/', '/b/')
        options['enqueue_strategy'] = 'same-domain'
        return options

    results = await _crawl_clicked(
        server_url,
        '<div class="link" onclick="location.href = `/a/1`"></div>',
        include=[Glob('http*://**/a/*')],
        transform_request_function=transform,
    )

    assert set(results) == {'/b/1'}
    assert CrawlingRequest.from_request(results['/b/1'][0]).enqueue_strategy == 'same-domain'


async def test_limit(server_url: URL) -> None:
    """Test that at most `limit` new requests are enqueued, so a request already in the queue doesn't count."""
    links = [f'<div class="link" onclick="location.href = `/{i}`"></div>' for i in range(4)]
    # One page at a time, so the queued request isn't open in the browser while the elements are clicked.
    crawler = PlaywrightCrawler(concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1))
    await crawler.add_requests([Request.from_url(str(server_url / '0'), label='CLICKED')])

    results = await _crawl_clicked(server_url, ''.join(links), crawler=crawler, limit=2)

    assert set(results) == {'/0', '/1', '/2'}


async def test_respects_robots_txt(server_url: URL) -> None:
    """Test that a link disallowed by robots.txt is reported as skipped."""
    crawler = PlaywrightCrawler(respect_robots_txt_file=True)
    skipped = Mock()

    @crawler.on_skipped_request
    async def skipped_handler(request: Request, reason: str) -> None:
        skipped(request.url, reason)

    links = [f'<div class="link" onclick="location.href = `{url}`"></div>' for url in ('/page_1', '/allowed')]
    results = await _crawl_clicked(server_url, ''.join(links), crawler=crawler)

    assert set(results) == {'/allowed'}
    skipped.assert_called_once_with(str(server_url / 'page_1'), 'robots_txt')


async def test_enqueues_to_other_queue(server_url: URL) -> None:
    """Test that the clicked links can be added to another request queue."""
    body = '<div class="link" onclick="location.href = `/a`"></div>'

    assert await _crawl_clicked(server_url, body, rq_alias='clicked') == {}

    queue = await RequestQueue.open(alias='clicked')
    request = await queue.fetch_next_request()
    assert request is not None
    assert request.url == str(server_url / 'a')


async def test_concurrent_pages_do_not_mix(server_url: URL) -> None:
    """Test that a page which clicks its elements does not catch the navigations of the pages in the same context."""
    crawler = PlaywrightCrawler(concurrency_settings=ConcurrencySettings(desired_concurrency=4, max_concurrency=4))
    parents = list[tuple[str, int]]()

    @crawler.router.default_handler
    async def click_handler(context: PlaywrightCrawlingContext) -> None:
        await context.enqueue_links_by_clicking_elements(
            selector='.link', label='CLICKED', user_data={'page': context.request.user_data['page']}
        )

    @crawler.router.handler('CLICKED')
    async def clicked_handler(context: PlaywrightCrawlingContext) -> None:
        page = context.request.user_data['page']
        assert isinstance(page, int)
        parents.append((context.request.url.rsplit('/', 1)[-1], page))

    def page_request(page: int) -> Request:
        body = (
            f'<div class="link" onclick="location.href = `/location_{page}`"></div>'
            f'<div class="link" onclick="window.open(`/popup_{page}`)"></div>'
        )
        return Request.from_url(_page_url(server_url, body), user_data={'page': page})

    stats = await crawler.run([page_request(page) for page in range(4)])

    assert stats.requests_failed == 0
    assert sorted(parents) == sorted((f'{kind}_{page}', page) for page in range(4) for kind in ('location', 'popup'))


async def test_page_usable_after_clicking(server_url: URL) -> None:
    """Test that the routing, the History API and the routes of the user work as before once the clicking is done."""
    crawler = PlaywrightCrawler()
    user_route = Mock()
    final_urls = list[str]()

    @crawler.pre_navigation_hook
    async def route_hook(context: PlaywrightPreNavCrawlingContext) -> None:
        async def handle_route(route: Any) -> None:
            user_route()
            await route.fulfill(body='routed')

        await context.page.route('**/data', handle_route)

    @crawler.router.default_handler
    async def handler(context: PlaywrightCrawlingContext) -> None:
        page = context.page
        object.__setattr__(context, 'add_requests', AsyncMock(return_value=AddRequestsResult()))
        await page.evaluate('() => { window.calls = []; history.pushState = (...args) => calls.push(args[2]); }')
        await context.enqueue_links_by_clicking_elements(selector='.link', limit=0)

        await page.evaluate('() => history.pushState({}, "", "/custom")')
        assert await page.evaluate('() => calls') == ['/custom']
        await page.evaluate('() => history.replaceState({}, "", "/replaced")')
        final_urls.append(page.url)
        await page.goto(str(server_url / 'get'))
        final_urls.append(page.url)

    body = '<div class="link" onclick="fetch(`/data`); history.pushState({}, ``, `/a`)"></div>'
    stats = await crawler.run([_page_url(server_url, body)])

    assert stats.requests_failed == 0
    user_route.assert_called_once_with()
    assert final_urls == [str(server_url / 'replaced'), str(server_url / 'get')]


async def test_max_wait_on_busy_page(server_url: URL) -> None:
    """Test that a page which never becomes idle is waited for only until the maximum time."""
    body = (
        '<div class="link" onclick="location.href = `/a`"></div><script>setInterval(() => fetch(`/get`), 100)</script>'
    )
    crawler = PlaywrightCrawler(request_handler_timeout=timedelta(seconds=10), max_request_retries=0)

    results = await _crawl_clicked(
        server_url,
        body,
        crawler=crawler,
        max_wait_for_page_idle=timedelta(seconds=1.5),
        wait_for_page_idle=timedelta(seconds=1),
    )

    assert set(results) == {'/a'}


async def test_warns_about_removed_elements(server_url: URL, caplog: pytest.LogCaptureFixture) -> None:
    """Test that elements removed by an earlier click are reported and don't fail the request."""
    body = (
        '<div class="link" onclick="document.body.innerHTML = ``; location.href = `/a`"></div>'
        '<div class="link" onclick="location.href = `/b`"></div>'
    )

    with caplog.at_level(logging.WARNING):
        results = await _crawl_clicked(server_url, body)

    assert set(results) == {'/a'}
    assert '1 of 2 elements matching ".link" were removed from the page' in caplog.text


async def test_warns_about_removed_elements_once(server_url: URL, caplog: pytest.LogCaptureFixture) -> None:
    """Test that the warning about removed elements is not repeated for every request."""
    crawler = PlaywrightCrawler()

    @crawler.router.default_handler
    async def handler(context: PlaywrightCrawlingContext) -> None:
        await context.enqueue_links_by_clicking_elements(selector='.link', limit=0)

    links = '<div class="link" onclick="document.body.innerHTML = ``"></div><div class="link"></div>'

    with caplog.at_level(logging.WARNING):
        stats = await crawler.run([_page_url(server_url, f'{links}{i}') for i in range(2)])

    assert stats.requests_failed == 0
    assert caplog.text.count('were removed from the page') == 1


async def test_unclickable_elements_do_not_exhaust_handler_timeout(server_url: URL) -> None:
    """Test that elements which can't be clicked are skipped quickly without any `click_options`."""
    body = (
        '<div style="display: none"><span class="link"></span><span class="link"></span></div>'
        '<div class="link" onclick="location.href = `/a`"></div>'
    )
    crawler = PlaywrightCrawler(request_handler_timeout=timedelta(seconds=15), max_request_retries=0)

    results = await _crawl_clicked(server_url, body, crawler=crawler)

    assert set(results) == {'/a'}


async def test_closes_popups_opened_late(server_url: URL) -> None:
    """Test that a popup which opens after the page was considered idle is closed when the request ends."""
    # One page at a time, so that the second request starts after the first one ends.
    crawler = PlaywrightCrawler(concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1))
    late_popups = list[Page]()

    @crawler.router.default_handler
    async def handler(context: PlaywrightCrawlingContext) -> None:
        async with context.page.expect_popup() as popup_info:
            await context.enqueue_links_by_clicking_elements(
                selector='.link', label='LAST', wait_for_page_idle=timedelta(seconds=0.2)
            )
            await context.add_requests([Request.from_url(str(server_url / 'last'), label='LAST')])
        popup = await popup_info.value
        assert not popup.is_closed()
        late_popups.append(popup)

    @crawler.router.handler('LAST')
    async def last_handler(context: PlaywrightCrawlingContext) -> None:
        assert context.request.url == str(server_url / 'last')
        assert [popup.is_closed() for popup in late_popups] == [True]

    body = '<div class="link" onclick="setTimeout(() => window.open(`/late`), 1500)"></div>'
    stats = await crawler.run([_page_url(server_url, body)])

    assert stats.requests_failed == 0
    assert len(late_popups) == 1


async def test_popups_of_other_pages_are_kept(server_url: URL) -> None:
    """Test that clicking on one page does not break a popup that another page of the same context opens meanwhile."""
    crawler = PlaywrightCrawler()
    popup_texts = list[str]()

    @crawler.router.default_handler
    async def handler(context: PlaywrightCrawlingContext) -> None:
        other_page = await context.page.context.new_page()
        await other_page.goto(str(server_url / 'get'))

        async def open_popup() -> None:
            await asyncio.sleep(0.5)
            async with other_page.expect_popup() as popup_info:
                await other_page.evaluate('() => { window.open(`/page_1`) }')
            popup = await popup_info.value
            popup_texts.append(await popup.inner_text('body'))
            await popup.close()

        await asyncio.gather(
            context.enqueue_links_by_clicking_elements(selector='.link', wait_for_page_idle=timedelta(seconds=2)),
            open_popup(),
        )
        await other_page.close()

    stats = await crawler.run([_page_url(server_url, '<div class="link"></div>')])

    assert stats.requests_failed == 0
    assert len(popup_texts) == 1
    assert popup_texts[0]


async def test_removes_context_route_when_page_route_fails(server_url: URL, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that the route of the browser context is removed when routing the page fails."""
    crawler = PlaywrightCrawler(max_request_retries=0)
    context_unroute = AsyncMock()
    handled = Mock()

    @crawler.router.default_handler
    async def handler(context: PlaywrightCrawlingContext) -> None:
        browser_context = context.page.context
        context_unroute.side_effect = browser_context.unroute
        monkeypatch.setattr(browser_context, 'unroute', context_unroute)
        monkeypatch.setattr(context.page, 'route', AsyncMock(side_effect=PlaywrightError('Page closed')))

        with pytest.raises(PlaywrightError, match='Page closed'):
            await context.enqueue_links_by_clicking_elements(selector='.link')
        handled()

    stats = await crawler.run([_page_url(server_url, '<div class="link"></div>')])

    assert stats.requests_failed == 0
    handled.assert_called_once()
    context_unroute.assert_awaited_once()


async def test_no_matching_element(server_url: URL) -> None:
    """Test that nothing is enqueued when no element matches the selector."""
    assert await _crawl_clicked(server_url, '<a href="/a">a</a>') == {}
