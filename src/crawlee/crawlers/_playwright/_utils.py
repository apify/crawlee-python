from __future__ import annotations

import asyncio
import inspect
from contextlib import suppress
from time import monotonic
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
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


async def infinite_scroll(
    page: Page, *, stop_scroll_callback: Callable[[], bool | Awaitable[bool]] | None = None
) -> None:
    """Load additional items until the page settles or the callback returns `True`."""
    idle_timeout_seconds = 4
    idle_since = monotonic()
    request_count = 0

    def track_request(request: PlaywrightRequest) -> None:
        nonlocal idle_since, request_count
        if request.resource_type in ['xhr', 'fetch', 'websocket', 'other']:
            request_count += 1
            idle_since = monotonic()

    async def wait_until_idle() -> None:
        # Count quiet checks so a delayed event loop cannot consume the entire idle period in one check.
        previous_count = 0
        quiet_checks = 0
        while True:
            if previous_count == request_count:
                quiet_checks += 1
                if quiet_checks == idle_timeout_seconds:
                    return
            else:
                previous_count = request_count
                quiet_checks = 0
            await asyncio.sleep(1)

    page.on('request', track_request)
    idle_task = asyncio.create_task(wait_until_idle()) if stop_scroll_callback is None else None
    try:
        while True:
            if idle_task is not None and idle_task.done():
                break
            if stop_scroll_callback is not None and monotonic() - idle_since >= idle_timeout_seconds:
                break

            body_scroll_height = await page.evaluate('() => document.body.scrollHeight')
            await page.mouse.wheel(delta_x=0, delta_y=body_scroll_height or 10000)
            await page.wait_for_timeout(250)
            if stop_scroll_callback is not None:
                callback_started = monotonic()
                should_stop = stop_scroll_callback()
                if inspect.isawaitable(should_stop):
                    should_stop = await should_stop
                if should_stop:
                    break
                # Exclude callback time from the idle interval, including when a request starts during the callback.
                idle_since += monotonic() - max(callback_started, idle_since)
    finally:
        page.remove_listener('request', track_request)
        if idle_task is not None:
            idle_task.cancel()
            with suppress(asyncio.CancelledError):
                await idle_task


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
