# Inspiration: https://github.com/apify/crawlee/blob/v3.10.1/packages/browser-pool/src/playwright/playwright-controller.ts

from __future__ import annotations

import inspect
import re
from asyncio import Lock, wait_for
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from typing import TYPE_CHECKING, Any, cast
from weakref import WeakKeyDictionary

from browserforge.injectors.utils import InjectFunction, only_injectable_headers
from playwright.async_api import Browser, BrowserContext, CDPSession, Page, ProxySettings
from playwright.async_api import BrowserType as PlaywrightBrowserType
from playwright.async_api import Error as PlaywrightError
from typing_extensions import override

from crawlee._utils.docs import docs_group
from crawlee.browsers._browser_controller import BrowserController
from crawlee.browsers._playwright_browser import PlaywrightPersistentBrowser
from crawlee.fingerprint_suite import HeaderGenerator
from crawlee.fingerprint_suite._header_generator import fingerprint_browser_type_from_playwright_browser_type

if TYPE_CHECKING:
    from collections.abc import Mapping

    from crawlee.browsers._types import BrowserType
    from crawlee.fingerprint_suite import FingerprintGenerator
    from crawlee.proxy_configuration import ProxyInfo

from logging import getLogger

logger = getLogger(__name__)


# Client hint values that the generated headers don't carry, per `sec-ch-ua-platform`.
_PLATFORM_HINTS: dict[str, tuple[str, str]] = {
    'Windows': ('10.0.0', 'x86'),
    'macOS': ('14.0.0', 'arm'),
    'Linux': ('', 'x86'),
    'Chrome OS': ('', 'x86'),
}


def _user_agent_metadata(headers: Mapping[str, str], user_agent: str) -> dict[str, Any] | None:
    """Return the `navigator.userAgentData` values that match the client hint headers, if there are any."""
    hints = {name.lower(): value for name, value in headers.items()}
    brands = [
        {'brand': brand, 'version': version}
        for brand, version in re.findall(r'"([^"]*)";\s*v="([^"]*)"', hints.get('sec-ch-ua', ''))
    ]
    if not brands:
        return None
    match = re.search(r'(?:Chrome|Chromium|Edg)/(\d+)\.([\d.]+)', user_agent)
    full_version = f'{match.group(1)}.{match.group(2)}' if match else ''
    platform = hints.get('sec-ch-ua-platform', '').strip('"')
    platform_version, architecture = _PLATFORM_HINTS.get(platform, ('', 'x86'))
    return {
        'brands': brands,
        'fullVersionList': [
            {
                'brand': brand['brand'],
                'version': full_version
                if match and brand['version'] == match.group(1)
                else f'{brand["version"]}.0.0.0',
            }
            for brand in brands
        ],
        'fullVersion': full_version,
        'platform': platform,
        'platformVersion': platform_version,
        'architecture': architecture,
        'bitness': '64',
        'model': '',
        'mobile': hints.get('sec-ch-ua-mobile') == '?1',
    }


# Cache Playwright signatures to avoid overhead in critical path
@lru_cache(maxsize=1)
def _get_context_params_cache() -> dict[str, set[str]]:
    launch_persistent_params = set(inspect.signature(PlaywrightBrowserType.launch_persistent_context).parameters)
    new_context_params = set(inspect.signature(Browser.new_context).parameters)
    return {
        'common': launch_persistent_params & new_context_params,
        'persistent_unique': launch_persistent_params - new_context_params,
        'incognito_unique': new_context_params - launch_persistent_params,
    }


@docs_group('Browser management')
class PlaywrightBrowserController(BrowserController):
    """Controller for managing Playwright browser instances and their pages.

    It provides methods to control browser instances, manage their pages, and handle context-specific
    configurations. It enforces limits on the number of open pages and tracks their state.
    """

    AUTOMATION_LIBRARY = 'playwright'
    _DEFAULT_HEADER_GENERATOR = HeaderGenerator()

    _CONTEXT_CLOSE_TIMEOUT = timedelta(seconds=5)
    """The time limit for closing the context of an incognito page that failed to open."""

    def __init__(
        self,
        browser: Browser | PlaywrightPersistentBrowser,
        *,
        max_open_pages_per_browser: int = 20,
        use_incognito_pages: bool = False,
        header_generator: HeaderGenerator | None = _DEFAULT_HEADER_GENERATOR,
        fingerprint_generator: FingerprintGenerator | None = None,
    ) -> None:
        """Initialize a new instance.

        Args:
            browser: The browser instance to control.
            max_open_pages_per_browser: The maximum number of pages that can be open at the same time.
            use_incognito_pages: By default pages share the same browser context. If set to True each page uses its
                own context that is destroyed once the page is closed or crashes.
            header_generator: An optional `HeaderGenerator` instance used to generate and manage HTTP headers for
                requests made by the browser. By default, a predefined header generator is used. Set to `None` to
                disable automatic header modifications.
            fingerprint_generator: An optional instance of implementation of `FingerprintGenerator` that is used
                to generate browser fingerprints together with consistent headers.
        """
        if fingerprint_generator and header_generator is not self._DEFAULT_HEADER_GENERATOR:
            raise ValueError(
                'Do not use `header_generator` and `fingerprint_generator` arguments at the same time. '
                'Choose only one. `fingerprint_generator` generates headers as well.'
            )
        self._browser = browser
        self._max_open_pages_per_browser = max_open_pages_per_browser
        self._header_generator = header_generator
        self._fingerprint_generator = fingerprint_generator
        self._use_incognito_pages = use_incognito_pages

        self._browser_context: BrowserContext | None = (
            self._browser.contexts[0] if len(self._browser.contexts) > 0 else None
        )
        self._pages = list[Page]()
        self._last_page_opened_at = datetime.now(UTC)
        # `Emulation.setUserAgentOverride` parameters of the contexts with a generated Chromium user agent, and the
        # CDP sessions that keep the override applied to their pages.
        self._user_agent_overrides = WeakKeyDictionary[BrowserContext, dict[str, Any]]()
        self._user_agent_sessions = WeakKeyDictionary[Page, CDPSession]()

        self._total_opened_pages = 0
        self._opening_pages_count = 0

        self._context_creation_lock: Lock | None = None

    async def _get_context_creation_lock(self) -> Lock:
        """Get context checking and creation lock.

        It should be done with lock to prevent multiple concurrent attempts to create context, which could lead to
        memory leak as one of the two concurrently created contexts will become orphaned and not properly closed.
        """
        if self._context_creation_lock:
            return self._context_creation_lock
        self._context_creation_lock = Lock()
        return self._context_creation_lock

    @property
    @override
    def pages(self) -> list[Page]:
        return self._pages

    @property
    @override
    def total_opened_pages(self) -> int:
        return self._total_opened_pages

    @property
    @override
    def pages_count(self) -> int:
        return len(self._pages)

    @property
    @override
    def last_page_opened_at(self) -> datetime:
        return self._last_page_opened_at

    @property
    @override
    def idle_time(self) -> timedelta:
        return datetime.now(UTC) - self._last_page_opened_at

    @property
    @override
    def has_free_capacity(self) -> bool:
        return (self.pages_count + self._opening_pages_count) < self._max_open_pages_per_browser

    @override
    def _has_capacity_for_pending_pages(self, pending_pages: int) -> bool:
        # The pool still counts its reservations once their controller calls are in flight.
        occupied_slots = self.pages_count + max(pending_pages, self._opening_pages_count)
        return self.has_free_capacity and occupied_slots < self._max_open_pages_per_browser

    @property
    @override
    def is_opening_pages(self) -> bool:
        return self._opening_pages_count > 0

    @property
    @override
    def is_browser_connected(self) -> bool:
        return self._browser.is_connected()

    @property
    @override
    def browser_type(self) -> BrowserType:
        return cast('BrowserType', self._browser.browser_type.name)

    @override
    async def new_page(
        self,
        *,
        browser_new_context_options: Mapping[str, Any] | None = None,
        proxy_info: ProxyInfo | None = None,
    ) -> Page:
        """Create a new page with the given context options.

        Args:
            browser_new_context_options: Keyword arguments to pass to the browser new context method. These options
                are provided directly to Playwright's `browser.new_context` method. For more details, refer to the
                Playwright documentation: https://playwright.dev/python/docs/api/class-browser#browser-new-context.
            proxy_info: The proxy configuration to use for the new page.

        Returns:
            Page: The newly created page.

        Raises:
            ValueError: If the browser has reached the maximum number of open pages.
        """
        if not self.has_free_capacity:
            raise ValueError('Cannot open more pages in this browser.')

        self._opening_pages_count += 1

        try:
            if self._use_incognito_pages:
                # In incognito there is exactly one context per one page. Create new context for each new page.
                new_context = await self._create_browser_context(
                    browser_new_context_options=browser_new_context_options,
                    proxy_info=proxy_info,
                )
                try:
                    page = await new_context.new_page()
                    await self._apply_user_agent_override(page)
                except BaseException:
                    await self._discard_context(new_context)
                    raise
                self._override_page_close(page)
            else:
                async with await self._get_context_creation_lock():
                    if not self._browser_context:
                        self._browser_context = await self._create_browser_context(
                            browser_new_context_options=browser_new_context_options,
                            proxy_info=proxy_info,
                        )
                page = await self._browser_context.new_page()
                await self._apply_user_agent_override(page)

            # A page that closed in the meantime has already emitted its close event, so it must not be tracked.
            if not page.is_closed():
                page.on(event='close', f=self.register_page_closed)
                self._pages.append(page)

            self._last_page_opened_at = datetime.now(UTC)

            self._total_opened_pages += 1
        finally:
            self._opening_pages_count -= 1
        return page

    @override
    async def close(self, *, force: bool = False) -> None:
        """Close the browser.

        Args:
            force: Whether to force close all open pages before closing the browser.

        Raises:
            ValueError: If there are still open pages when trying to close the browser.
        """
        if self.pages_count > 0 and not force:
            raise ValueError('Cannot close the browser while there are open pages.')

        if self._browser_context:
            await self._browser_context.close()
        await self._browser.close()

    @override
    def register_page_closed(self, page: Page) -> None:
        if page in self._pages:
            self._pages.remove(page)

    def _override_page_close(self, page: Page) -> None:
        """Override the close method of an incognito page to close its context as well."""
        original_close = page.close

        async def close_with_context(*args: Any, **kwargs: Any) -> None:
            await original_close(*args, **kwargs)

            # A page closed with `run_before_unload` can stay open.
            if not page.is_closed():
                return

            try:
                await page.context.close()
            except Exception as exc:
                # For example, the browser closed at the same time, or the HAR file can't be written.
                logger.debug('Could not close the browser context of a page: %s', exc)

        # `Page.close` is a regular method, so type checkers reject reassigning it directly.
        untyped_page: Any = page
        untyped_page.close = close_with_context

    async def _discard_context(self, context: BrowserContext) -> None:
        """Close the context of a page that failed to open. A close that fails or gets stuck is only logged."""
        try:
            await wait_for(context.close(), self._CONTEXT_CLOSE_TIMEOUT.total_seconds())
        except Exception:
            logger.debug('Could not close the browser context of a page that failed to open.', exc_info=True)

    def _filter_context_options(self, options: dict[str, Any]) -> dict[str, Any]:
        """Filter browser context options based on the current mode (incognito vs persistent).

        Options that are valid only in the other mode are dropped with a warning. Unrecognized options are kept
        and passed through so that Playwright itself can raise an appropriate error.
        """
        params_cache = _get_context_params_cache()
        filtered = dict[str, Any]()

        for key, value in options.items():
            if self._use_incognito_pages and key in params_cache['persistent_unique']:
                logger.warning(
                    (
                        'Option "%s" is only supported in persistent context mode '
                        '(use_incognito_pages=False) and will be ignored.'
                    ),
                    key,
                )
            elif not self._use_incognito_pages and key in params_cache['incognito_unique']:
                logger.warning(
                    (
                        'Option "%s" is only supported in incognito context mode '
                        '(use_incognito_pages=True) and will be ignored.'
                    ),
                    key,
                )
            else:
                filtered[key] = value

        return filtered

    def _launch_options_set_user_agent(self) -> bool:
        """Whether a persistent browser has `user_agent` in its launch options, which its context then uses."""
        if not isinstance(self._browser, PlaywrightPersistentBrowser):
            return False
        return 'user_agent' in self._browser._browser_launch_options  # noqa: SLF001

    async def _create_browser_context(
        self,
        browser_new_context_options: Mapping[str, Any] | None = None,
        proxy_info: ProxyInfo | None = None,
    ) -> BrowserContext:
        """Create a new browser context with the specified proxy settings.

        Create context with fingerprints and headers using with `self._fingerprint_generator` if available.
        Create context without fingerprints, but with headers based on `self._header_generator` if available.
        Create context without headers and without fingerprints if neither `self._header_generator` nor
        `self._fingerprint_generator` is available.
        """
        browser_new_context_options = dict(browser_new_context_options) if browser_new_context_options else {}

        filtered_options = self._filter_context_options(browser_new_context_options)

        if proxy_info:
            if filtered_options.get('proxy'):
                logger.warning("browser_new_context_options['proxy'] overridden by explicit `proxy_info` argument.")

            filtered_options['proxy'] = ProxySettings(
                server=f'{proxy_info.scheme}://{proxy_info.hostname}:{proxy_info.port}',
                username=proxy_info.username,
                password=proxy_info.password,
            )

            if proxy_info.ignore_tls_errors:
                filtered_options['ignore_https_errors'] = True

        if self._fingerprint_generator:
            fingerprint = self._fingerprint_generator.generate()
            # The steps of browserforge's `AsyncNewContext` without its `page` listener, which repeats the dark color
            # scheme of the context options. When a page closes before the listener's call, Playwright raises the
            # listener's error from the next call of any page.
            context_options: dict[str, Any] = {
                'user_agent': fingerprint.navigator.userAgent,
                'color_scheme': 'dark',
                'device_scale_factor': fingerprint.screen.devicePixelRatio,
                **filtered_options,
                'viewport': {
                    'width': fingerprint.screen.width,
                    'height': fingerprint.screen.height,
                    **filtered_options.get('viewport', {}),
                },
                'extra_http_headers': {
                    'accept-language': fingerprint.headers['Accept-Language'],
                    **filtered_options.get('extra_http_headers', {}),
                },
            }
            context = await self._browser.new_context(**context_options)
            await context.set_extra_http_headers(
                only_injectable_headers(fingerprint.headers, self._browser.browser_type.name)
            )
            await context.add_init_script(InjectFunction(fingerprint))
            return context

        if self._header_generator:
            extra_http_headers = dict(
                self._header_generator.get_specific_headers(
                    header_names={
                        'Accept',
                        'Accept-Language',
                        'User-Agent',
                        'sec-ch-ua',
                        'sec-ch-ua-mobile',
                        'sec-ch-ua-platform',
                    },
                    browser_type=fingerprint_browser_type_from_playwright_browser_type(self.browser_type),
                    # The page keeps a desktop viewport and platform, so a mobile user agent would not fit it.
                    device='desktop',
                )
            )
        else:
            extra_http_headers = None

        filtered_options['extra_http_headers'] = filtered_options.get('extra_http_headers', extra_http_headers)
        headers = filtered_options['extra_http_headers'] or {}
        user_agent = next((value for name, value in headers.items() if name.lower() == 'user-agent'), None)
        metadata: dict[str, Any] | None = None

        # Scripts see the same browser as the `User-Agent` header, not `HeadlessChrome`.
        if user_agent and 'user_agent' not in filtered_options and not self._launch_options_set_user_agent():
            if self.browser_type == 'chromium':
                metadata = _user_agent_metadata(headers, user_agent)
            # The `user_agent` option doesn't cover `navigator.userAgentData`, and it empties its brands in workers.
            # With client hints, the user agent is applied to each page over CDP instead.
            if metadata is None:
                filtered_options['user_agent'] = user_agent

        context = await self._browser.new_context(**filtered_options)
        if metadata is not None:
            self._user_agent_overrides[context] = {'userAgent': user_agent, 'userAgentMetadata': metadata}
        return context

    async def _apply_user_agent_override(self, page: Page) -> None:
        """Make the user agent of a Chromium page and its dedicated workers match the generated headers."""
        override = self._user_agent_overrides.get(page.context)
        if override is None:
            return
        try:
            session = await page.context.new_cdp_session(page)
            await session.send('Emulation.setUserAgentOverride', override)
        except PlaywrightError as exc:
            # For example, the page closed right after it opened.
            logger.debug('Could not apply the generated user agent to a page: %s', exc)
            return
        # The override lasts as long as the session, so the session is kept open for the life of the page.
        self._user_agent_sessions[page] = session
