from __future__ import annotations

import asyncio
from contextlib import suppress
from typing import TYPE_CHECKING

from crawlee.storages import KeyValueStore

if TYPE_CHECKING:
    from datetime import timedelta

    from playwright.async_api import Download, Page, Route
    from playwright.async_api import Request as PlaywrightRequest

    from crawlee._types import HttpHeaders, HttpMethod, HttpPayload

_DEFAULT_BLOCK_REQUEST_URL_PATTERNS = [
    '.css',
    '.webp',
    '.jpg',
    '.jpeg',
    '.png',
    '.svg',
    '.gif',
    '.woff',
    '.pdf',
    '.zip',
]

_MIN_SCREENSHOT_QUALITY = 0
_MAX_SCREENSHOT_QUALITY = 100


class DownloadCollector:
    """Collects the downloads that a page starts."""

    def __init__(self, page: Page) -> None:
        self._downloads: list[Download] = []
        self._download_started = asyncio.Event()
        page.on('download', self._handle_download)

    def list_downloads(self) -> list[Download]:
        """Get the downloads started so far, in the order they started."""
        return list(self._downloads)

    async def wait_for_download(self, timeout: timedelta) -> Download | None:
        """Wait until the page starts a download and return the latest one, or `None` if the timeout expires first."""
        with suppress(TimeoutError):
            await asyncio.wait_for(self._download_started.wait(), timeout.total_seconds())
        return self._downloads[-1] if self._downloads else None

    def _handle_download(self, download: Download) -> None:
        self._downloads.append(download)
        self._download_started.set()


class NavigationRequestInterceptor:
    """One-shot page route that applies a custom method, headers, and payload to the main-frame navigation request.

    Scoping the overrides to the navigation request is the point: applying headers page-wide via
    `Page.set_extra_http_headers` would leak sensitive values like `Authorization` to every subresource request
    the page makes, including cross-origin ones. The navigation request is matched by its role (a main-frame
    navigation) rather than by its URL, because the browser normalizes URLs (adds the root path, strips
    fragments), so a URL comparison can silently miss. Redirect hops bypass routing and inherit the overrides.

    Custom headers are merged into the headers the browser would send on its own (e.g. `User-Agent` or
    fingerprint headers), with the custom ones winning.

    The navigation request doesn't always reach the route. A service worker, for example, answers it without routing.
    The page still reports such a request, so the route applies the overrides only to the first main-frame navigation
    request that the page reports, and to no other request. Call `stop` once the navigation ends, so that on a page that
    reported no navigation request, a later navigation isn't taken for it.
    """

    def __init__(
        self,
        page: Page,
        *,
        method: HttpMethod = 'GET',
        headers: HttpHeaders | dict[str, str] | None = None,
        payload: HttpPayload | None = None,
    ) -> None:
        self._page = page
        self._method = method
        self._headers = headers
        self._payload = payload
        self._active = True
        self._navigation_request: PlaywrightRequest | None = None

    async def register(self) -> None:
        """Start recording the page's navigation request and routing its requests through this interceptor.

        The route's predicate stops matching once the overrides are applied, once another main-frame navigation request
        reaches the route, or once `stop` is called. Any later request (subresources, XHRs, client-side navigations)
        then skips the handler entirely.
        """
        self._page.on('request', self._record_navigation_request)
        await self._page.route(lambda _: self._active, self._handle_route)

    def stop(self) -> None:
        """Stop applying the overrides, whether the navigation request reached the route or not."""
        self._active = False
        self._page.remove_listener('request', self._record_navigation_request)

    def _is_main_frame_navigation(self, request: PlaywrightRequest) -> bool:
        return request.is_navigation_request() and request.frame == self._page.main_frame

    def _record_navigation_request(self, request: PlaywrightRequest) -> None:
        if self._navigation_request is None and self._is_main_frame_navigation(request):
            self._navigation_request = request

    async def _handle_route(self, route: Route, request: PlaywrightRequest) -> None:
        if not self._active or not self._is_main_frame_navigation(request):
            await route.fallback()
            return

        self._active = False

        # The page reports every request before it routes it, so the navigation request is the first one it reported.
        # Any other request belongs to a later navigation, after a navigation request that skipped routing.
        if request is not self._navigation_request:
            await route.fallback()
            return

        merged_headers = {**request.headers, **dict(self._headers)} if self._headers else None
        await route.continue_(method=self._method, headers=merged_headers, post_data=self._payload)


async def infinite_scroll(page: Page) -> None:
    """Scroll to the bottom of a page, handling loading of additional items."""
    scrolled_distance = 0
    finished = False

    match_count = 0
    match_count_threshold = 4

    old_request_count = 0
    new_request_count = 0

    def track_request(request: PlaywrightRequest) -> None:
        if request.resource_type in ['xhr', 'fetch', 'websocket', 'other']:
            nonlocal new_request_count
            new_request_count += 1

    page.on('request', track_request)

    async def scroll() -> None:
        body_scroll_height = await page.evaluate('() => document.body.scrollHeight')

        delta = body_scroll_height or 10000
        await page.mouse.wheel(delta_x=0, delta_y=delta)

        nonlocal scrolled_distance
        scrolled_distance += delta

    async def check_finished() -> None:
        nonlocal old_request_count, new_request_count, match_count, finished

        while True:
            if old_request_count == new_request_count:
                match_count += 1

                if match_count >= match_count_threshold:
                    finished = True
                    return
            else:
                match_count = 0
                old_request_count = new_request_count

            await asyncio.sleep(1)

    check_task = asyncio.create_task(check_finished(), name='infinite_scroll_check_finished_task')

    try:
        while not finished:
            await scroll()
            await page.wait_for_timeout(250)
    finally:
        if not check_task.done():
            check_task.cancel()
        with suppress(asyncio.CancelledError):
            await check_task


async def block_requests(
    page: Page, *, url_patterns: list[str] | None = None, extra_url_patterns: list[str] | None = None
) -> None:
    """Blocks network requests matching specified URL patterns.

    Args:
        page: Playwright Page object to block requests on.
        url_patterns: List of URL patterns to block. If None, uses default patterns.
        extra_url_patterns: Additional URL patterns to append to the main patterns list.
    """
    url_patterns = list(url_patterns or _DEFAULT_BLOCK_REQUEST_URL_PATTERNS)
    url_patterns.extend(extra_url_patterns or [])

    browser_type = page.context.browser.browser_type.name if page.context.browser else 'undefined'

    if browser_type == 'chromium':
        client = await page.context.new_cdp_session(page)

        await client.send('Network.enable')
        await client.send('Network.setBlockedURLs', {'urls': url_patterns})
    else:
        extensions = [pattern.strip('*.') for pattern in url_patterns if pattern.startswith(('*.', '.'))]
        specific_files = [pattern for pattern in url_patterns if not pattern.startswith(('*.', '.'))]

        if extensions:
            await page.route(f'**/*.{{{",".join(extensions)}}}*', lambda route, _: route.abort())

        if specific_files:
            await page.route(f'**/{{{",".join(specific_files)}}}*', lambda route, _: route.abort())


async def save_snapshot(
    page: Page,
    *,
    key: str = 'SNAPSHOT',
    screenshot_quality: int = 50,
    save_screenshot: bool = True,
    save_html: bool = True,
    kvs_name: str | None = None,
) -> None:
    """Save a snapshot of the current page to the key-value store.

    It stores a full-page JPEG screenshot as `<key>.jpg` and the HTML content as `<key>.html`.

    Args:
        page: Playwright `Page` object to snapshot.
        key: Key under which the snapshot is saved in the key-value store.
        screenshot_quality: Quality of the JPEG screenshot, between 0 and 100.
        save_screenshot: Whether to save a screenshot of the page.
        save_html: Whether to save the HTML content of the page.
        kvs_name: Name of the key-value store to save the snapshot to. If None, the default store is used.

    Raises:
        ValueError: If `screenshot_quality` is not between 0 and 100, `key` is empty or neither
            `save_screenshot` nor `save_html` is True.
    """
    if not key:
        raise ValueError('The snapshot key must not be empty.')
    if not _MIN_SCREENSHOT_QUALITY <= screenshot_quality <= _MAX_SCREENSHOT_QUALITY:
        raise ValueError('The screenshot quality must be between 0 and 100.')
    if not save_screenshot and not save_html:
        raise ValueError('At least one of save_screenshot or save_html must be True.')

    kvs = await KeyValueStore.open(name=kvs_name)

    try:
        if save_screenshot:
            screenshot = await page.screenshot(
                full_page=True, quality=screenshot_quality, type='jpeg', animations='disabled'
            )
            await kvs.set_value(f'{key}.jpg', screenshot, content_type='image/jpeg')

        if save_html:
            html = await page.content()
            await kvs.set_value(f'{key}.html', html, content_type='text/html')
    except Exception as exc:
        raise ValueError(f'save_snapshot with key {key} failed.') from exc
