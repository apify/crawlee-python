from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urljoin

from playwright.async_api import Error as PlaywrightError
from playwright.async_api import Page
from playwright.async_api import Request as PlaywrightRequest

from crawlee._request import RequestOptions
from crawlee._utils.crypto import compute_short_hash

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import timedelta

    from playwright.async_api import ElementHandle, Frame, JSHandle, Route

    from crawlee._types import DeferredCleanupCallback, HttpMethod
    from crawlee._utils.log import LoggerOnce

    from ._types import ClickOptions

_STARTING_Z_INDEX = 2147400000

_DEFAULT_CLICK_TIMEOUT_MILLIS = 2000
"""Playwright's own default of 30 seconds would let a few unclickable elements use up the request handler timeout."""

_BROWSER_IDENTITY_HEADERS = {'accept-language', 'user-agent'}
"""Headers that describe the browser. The browser that opens the enqueued request later sends its own."""

# The methods are overridden on the `history` object itself, so a script that keeps a reference to it is covered too.
_CAPTURE_HISTORY_NAVIGATION = """() => {
    const methods = ['pushState', 'replaceState', 'go', 'back', 'forward'];
    const originals = methods.map((name) => [name, Object.getOwnPropertyDescriptor(history, name)]);
    const urls = [];
    const capture = (state, title, url) => {
        if (url === undefined || url === null) return;
        try {
            urls.push(new URL(url, document.baseURI).href);
        } catch {}
    };
    for (const name of methods) {
        const value = name.endsWith('State') ? capture : () => {};
        Object.defineProperty(history, name, { value, configurable: true, writable: true });
    }
    const restore = () => {
        for (const [name, descriptor] of originals) {
            if (descriptor) Object.defineProperty(history, name, descriptor);
            else delete history[name];
        }
        return urls;
    };
    return { restore };
}"""

_MAKE_ELEMENT_CLICKABLE = """(element, zIndex) => {
    Object.assign(element.style, {
        visibility: 'visible', display: 'block', position: 'fixed', zIndex: String(zIndex), left: '0', top: '0',
    });
    const { width, height } = element.getBoundingClientRect();
    if (!height) element.style.height = '10px';
    if (!width) element.style.width = '10px';
}"""


class ClickNavigationInterceptor:
    """Clicks elements of a page and collects the navigations they trigger, without leaving the page.

    It collects:
        - Navigation requests of the page, which are aborted.
        - Popups, which are closed. Their navigation requests don't reach the server.
        - URLs passed to the History API, whose methods are replaced while the elements are clicked.

    The first navigation request of a popup is sent before the popup exists, so only a route of the whole browser
    context can handle it. Other pages of the crawler can share the context, and their requests are passed on, except
    for the first request of a popup that this page could have opened: one without a `referer`, or with a `referer`
    equal to a URL of this page or to its origin. While the elements are clicked, such a popup of another page gets an
    empty page.

    A popup that opens after the clicking is done is closed by a deferred cleanup, when the request ends.
    """

    def __init__(
        self,
        page: Page,
        *,
        logger: logging.Logger,
        logger_once: LoggerOnce,
        register_deferred_cleanup: Callable[[DeferredCleanupCallback], None],
    ) -> None:
        self._page = page
        self._logger = logger
        self._logger_once = logger_once
        self._register_deferred_cleanup = register_deferred_cleanup
        self._is_collecting = True
        self._activity = asyncio.Event()
        self._popups = list[Page]()
        self._popup_navigation_requests = list[PlaywrightRequest]()
        self._navigations = dict[tuple[str, str, bytes | None], RequestOptions]()

    async def click_elements(
        self,
        selector: str,
        *,
        click_options: ClickOptions,
        wait_for_page_idle: timedelta,
        max_wait_for_page_idle: timedelta,
    ) -> list[RequestOptions]:
        """Click all the elements matching the selector and return the unique navigations that followed.

        Args:
            selector: A selector of the elements to click.
            click_options: Options for the Playwright's `ElementHandle.click()` method.
            wait_for_page_idle: How long the page has to be without any activity after the last click.
            max_wait_for_page_idle: The maximum time to wait for the page to become idle.
        """
        page = self._page
        history_capture: JSHandle | None = None

        # The `popup` listener is kept until the page is closed, to find the popups that open late.
        self._register_deferred_cleanup(self._close_popups)

        page.on('request', self._handle_activity)
        page.on('framenavigated', self._handle_frame_navigated)
        page.on('popup', self._handle_popup)
        page.context.on('request', self._handle_context_request)

        try:
            await page.context.route('**/*', self._handle_context_route)
            await page.route('**/*', self._handle_route)
            history_capture = await page.evaluate_handle(_CAPTURE_HISTORY_NAVIGATION)
            elements = await page.query_selector_all(selector)
            if not elements:
                self._logger.debug('No element matches "%s".', selector)
                return []
            await self._click(elements, selector, click_options)
            await self._wait_for_idle(wait_for_page_idle.total_seconds(), max_wait_for_page_idle.total_seconds())
        finally:
            page.context.remove_listener('request', self._handle_context_request)
            page.remove_listener('framenavigated', self._handle_frame_navigated)
            page.remove_listener('request', self._handle_activity)

            for popup in self._popups:
                await self._collect_popup(popup, final=True)
            self._is_collecting = False

            # Both fail when the page is closed. The history capture is also lost when the document is replaced.
            if history_capture is not None:
                with suppress(PlaywrightError):
                    for url in await history_capture.evaluate('(capture) => capture.restore()'):
                        self._add_navigation(url)
            with suppress(PlaywrightError):
                await page.unroute('**/*', self._handle_route)
            with suppress(PlaywrightError):
                await page.context.unroute('**/*', self._handle_context_route)

        return list(self._navigations.values())

    async def _click(self, elements: list[ElementHandle], selector: str, click_options: ClickOptions) -> None:
        click_options = {'timeout': _DEFAULT_CLICK_TIMEOUT_MILLIS, **click_options}
        clicked_count = 0
        detached_count = 0

        # The elements are clicked one by one, each of them placed on top of the previous ones.
        for z_index, element in enumerate(elements, start=_STARTING_Z_INDEX):
            try:
                await element.evaluate(_MAKE_ELEMENT_CLICKABLE, z_index)
                await element.click(**cast('dict[str, Any]', click_options))
                clicked_count += 1
            except PlaywrightError as exc:
                if self._page.is_closed():
                    raise
                if 'not attached to the DOM' in exc.message:
                    detached_count += 1
                self._logger.debug('Clicking an element matching "%s" failed: %s', selector, exc)

        if detached_count:
            self._logger_once.log(
                '%d of %d elements matching "%s" were removed from the page before they could be clicked, probably by '
                'a script that an earlier click triggered.',
                detached_count,
                len(elements),
                selector,
                key=f'clicked_elements_removed:{selector}',
                level=logging.WARNING,
            )
        self._logger.debug('Clicked %d of %d elements matching "%s".', clicked_count, len(elements), selector)

    async def _wait_for_idle(self, idle_secs: float, max_secs: float) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max_secs

        while (remaining_secs := deadline - loop.time()) > 0:
            self._activity.clear()
            try:
                await asyncio.wait_for(self._activity.wait(), min(idle_secs, remaining_secs))
            except TimeoutError:
                return

        self._logger.debug(
            'The page was still active %s seconds after the clicks, some links may be missing.', max_secs
        )

    async def _handle_route(self, route: Route, request: PlaywrightRequest) -> None:
        if not self._is_navigation_of(self._page, request):
            await route.fallback()
            return

        self._add_request(request)
        await route.abort('aborted')

    async def _handle_context_route(self, route: Route, request: PlaywrightRequest) -> None:
        if any(self._is_navigation_of(popup, request) for popup in self._popups):
            await route.abort('aborted')
        elif self._is_first_navigation_of_popup(request):
            # The browser doesn't report a popup whose first request is aborted, so there would be no way to tell which
            # page opened it.
            await route.fulfill(body='', content_type='text/html')
        else:
            await route.fallback()

    def _is_first_navigation_of_popup(self, request: PlaywrightRequest) -> bool:
        """Check whether a request opens a popup, leaving out the popups that another page has certainly opened."""
        if not request.is_navigation_request():
            return False
        try:
            _ = request.frame
        except PlaywrightError:
            # The browser sends the whole URL of the opener, only its origin, or nothing, depending on the referrer
            # policy and the target.
            referer = request.headers.get('referer')
            if referer is None:
                return True
            opener_urls = [frame.url.split('#')[0] for frame in self._page.frames]
            return any(referer in (url, urljoin(url, '/')) for url in opener_urls)
        return False

    def _handle_activity(self, _: PlaywrightRequest) -> None:
        self._activity.set()

    def _handle_frame_navigated(self, frame: Frame) -> None:
        if frame == self._page.main_frame:
            self._activity.set()
            self._add_navigation(frame.url)

    async def _handle_popup(self, popup: Page) -> None:
        self._popups.append(popup)
        if self._is_collecting:
            self._activity.set()
            await self._collect_popup(popup)

    async def _handle_context_request(self, request: PlaywrightRequest) -> None:
        if not request.is_navigation_request():
            return

        # The first request of a popup comes before its `popup` event.
        self._popup_navigation_requests.append(request)
        for popup in self._popups:
            if self._is_navigation_of(popup, request):
                self._activity.set()
                await self._collect_popup(popup)

    async def _collect_popup(self, popup: Page, *, final: bool = False) -> None:
        """Save the navigation of a popup and close it.

        A popup can be opened empty and navigated later, so one without a navigation is closed only when `final`.
        """
        if popup.is_closed():
            return

        request = next((r for r in self._popup_navigation_requests if self._is_navigation_of(popup, r)), None)
        if request is not None:
            self._add_request(request)
        elif final:
            self._add_navigation(popup.url)
        else:
            return

        with suppress(PlaywrightError):
            await popup.close()

    async def _close_popups(self) -> None:
        """Close the popups that are still open. In a shared context, they outlive the page that opened them."""
        for popup in self._popups:
            with suppress(PlaywrightError):
                await popup.close()

    @staticmethod
    def _is_navigation_of(page: Page, request: PlaywrightRequest) -> bool:
        if not request.is_navigation_request():
            return False
        try:
            return request.frame == page.main_frame
        except PlaywrightError:
            # The frame isn't available for a request of a service worker, and for the first request of a popup until
            # the popup is created.
            return False

    def _add_request(self, request: PlaywrightRequest) -> None:
        headers: dict[str, str] | None = None
        # The browser sends its own headers with a GET request. Storing them would make the crawler route all the
        # requests of the enqueued page, which turns off the HTTP cache.
        if request.method != 'GET':
            headers = {
                name: value
                for name, value in request.headers.items()
                if name not in _BROWSER_IDENTITY_HEADERS and not name.startswith('sec-ch-')
            }
        payload = request.post_data_buffer
        if headers and payload:
            headers, payload = self._with_stable_boundary(headers, payload)
        self._add_navigation(request.url, request.method, headers, payload)

    @staticmethod
    def _with_stable_boundary(headers: dict[str, str], payload: bytes) -> tuple[dict[str, str], bytes]:
        """Replace the boundary of a multipart form with one that depends only on the content of the form.

        The browser generates a new boundary for every submission, so the same form would get a different unique key
        each time.
        """
        content_type, separator, boundary = headers.get('content-type', '').partition('boundary=')
        if not content_type.startswith('multipart/form-data') or not boundary:
            return headers, payload

        content_hash = compute_short_hash(payload.replace(boundary.encode(), b''), length=32)
        stable_boundary = f'----CrawleeFormBoundary{content_hash}'
        return (
            {**headers, 'content-type': f'{content_type}{separator}{stable_boundary}'},
            payload.replace(boundary.encode(), stable_boundary.encode()),
        )

    def _add_navigation(
        self, url: str, method: str = 'GET', headers: dict[str, str] | None = None, payload: bytes | None = None
    ) -> None:
        options = RequestOptions(url=url, method=cast('HttpMethod', method))
        if headers:
            options['headers'] = headers
        if payload:
            options['payload'] = payload
        if method != 'GET':
            # Such requests often share the URL and differ in the payload only.
            options['use_extended_unique_key'] = True
        self._navigations.setdefault((method, url, payload), options)
