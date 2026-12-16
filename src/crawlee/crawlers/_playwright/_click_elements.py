from __future__ import annotations

import asyncio
from contextlib import suppress
from typing import TYPE_CHECKING, Any, cast

from playwright.async_api import Error as PlaywrightError
from playwright.async_api import Page
from playwright.async_api import Request as PlaywrightRequest

from crawlee._request import RequestOptions

if TYPE_CHECKING:
    from datetime import timedelta
    from logging import Logger

    from playwright.async_api import ElementHandle, Frame, JSHandle, Route

    from crawlee._types import HttpMethod

    from ._types import ClickOptions

_STARTING_Z_INDEX = 2147400000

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
        - Popups, which are closed.
        - URLs passed to the History API, whose methods are replaced while the elements are clicked.

    Pages of a crawler can share a browser context, so requests are routed for this page only. Routing them for the
    whole context would send the requests of all the other pages through this handler too.
    """

    def __init__(self, page: Page, *, logger: Logger) -> None:
        self._page = page
        self._logger = logger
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

        await page.route('**/*', self._handle_route)
        page.on('request', self._handle_activity)
        page.on('framenavigated', self._handle_frame_navigated)
        page.on('popup', self._handle_popup)
        page.context.on('request', self._handle_context_request)

        try:
            history_capture = await page.evaluate_handle(_CAPTURE_HISTORY_NAVIGATION)
            elements = await page.query_selector_all(selector)
            if not elements:
                self._logger.debug('No element matches "%s".', selector)
                return []
            await self._click(elements, selector, click_options)
            await self._wait_for_idle(wait_for_page_idle.total_seconds(), max_wait_for_page_idle.total_seconds())
        finally:
            page.context.remove_listener('request', self._handle_context_request)
            page.remove_listener('popup', self._handle_popup)
            page.remove_listener('framenavigated', self._handle_frame_navigated)
            page.remove_listener('request', self._handle_activity)

            for popup in self._popups:
                await self._collect_popup(popup, final=True)

            # Both fail when the page is closed. The history capture is also lost when the document is replaced.
            if history_capture is not None:
                with suppress(PlaywrightError):
                    for url in await history_capture.evaluate('(capture) => capture.restore()'):
                        self._add_navigation(url)
            with suppress(PlaywrightError):
                await page.unroute('**/*', self._handle_route)

        return list(self._navigations.values())

    async def _click(self, elements: list[ElementHandle], selector: str, click_options: ClickOptions) -> None:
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
            self._logger.warning(
                '%d of %d elements matching "%s" were removed from the page before they could be clicked, probably by '
                'a script that an earlier click triggered.',
                detached_count,
                len(elements),
                selector,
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

    def _handle_activity(self, _: PlaywrightRequest) -> None:
        self._activity.set()

    def _handle_frame_navigated(self, frame: Frame) -> None:
        if frame == self._page.main_frame:
            self._activity.set()
            self._add_navigation(frame.url)

    async def _handle_popup(self, popup: Page) -> None:
        self._activity.set()
        self._popups.append(popup)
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
        headers = {
            name: value
            for name, value in request.headers.items()
            if name not in _BROWSER_IDENTITY_HEADERS and not name.startswith('sec-ch-')
        }
        self._add_navigation(request.url, request.method, headers, request.post_data_buffer)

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
