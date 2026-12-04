# Inspiration: https://github.com/apify/crawlee/tree/v3.10.1/packages/browser-pool/

from __future__ import annotations

import asyncio
import itertools
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import timedelta
from logging import getLogger
from typing import TYPE_CHECKING, Any
from weakref import WeakValueDictionary

from async_timeout import timeout as async_timeout

from crawlee._utils.context import ensure_context
from crawlee._utils.crypto import crypto_random_object_id
from crawlee._utils.docs import docs_group
from crawlee._utils.recurring_task import RecurringTask
from crawlee.browsers._browser_controller import BrowserController
from crawlee.browsers._playwright_browser_plugin import PlaywrightBrowserPlugin
from crawlee.browsers._types import BrowserType, CrawleePage

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence
    from pathlib import Path
    from types import TracebackType

    from crawlee.browsers._browser_plugin import BrowserPlugin
    from crawlee.fingerprint_suite import FingerprintGenerator
    from crawlee.proxy_configuration import ProxyInfo

logger = getLogger(__name__)


@dataclass
class _PersistentProfile:
    """Serialize browser ownership changes for one user data directory."""

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    page_closed: asyncio.Event = field(default_factory=asyncio.Event)
    plugin: BrowserPlugin | None = None
    browser: BrowserController | None = None


@docs_group('Browser management')
class BrowserPool:
    """Manage a pool of browsers and pages, handling their lifecycle and resource allocation.

    The `BrowserPool` is responsible for opening and closing browsers, managing pages within those browsers,
    and handling the overall lifecycle of these resources. It provides flexible configuration via
    constructor options, which include various hooks that allow for the insertion of custom behavior
    at different stages of the browser and page lifecycles.

    The browsers in the pool can be in one of three states: active, inactive, or closed.
    """

    _GENERATED_PAGE_ID_LENGTH = 8
    """The length of the newly generated page ID."""

    _PAGE_CLOSE_TIMEOUT = timedelta(seconds=5)
    """The time limit for closing a page, after which the pool releases the page anyway."""

    def __init__(
        self,
        plugins: Sequence[BrowserPlugin] | None = None,
        *,
        operation_timeout: timedelta = timedelta(seconds=60),
        browser_inactive_threshold: timedelta = timedelta(seconds=10),
        identify_inactive_browsers_interval: timedelta = timedelta(seconds=20),
        close_inactive_browsers_interval: timedelta = timedelta(seconds=30),
        retire_browser_after_page_count: int = 100,
    ) -> None:
        """Initialize a new instance.

        Args:
            plugins: Browser plugins serve as wrappers around various browser automation libraries,
                providing a consistent interface across different libraries.
            operation_timeout: Operations of the underlying automation libraries, such as launching a browser
                or opening a new page, can sometimes get stuck. To prevent `BrowserPool` from becoming unresponsive,
                we add a timeout to these operations.
            browser_inactive_threshold: The period of inactivity after which a browser is considered as inactive.
            identify_inactive_browsers_interval: The period of inactivity after which a browser is considered
                as retired.
            close_inactive_browsers_interval: The interval at which the pool checks for inactive browsers
                and closes them. The browser is considered as inactive if it has no active pages and has been idle
                for the specified period. The browser is considered as retired if it has no active pages and has total
                pages count greater than or equal to `retire_browser_after_page_count`.
            retire_browser_after_page_count: The maximum number of processed pages after which the browser is considered
                as retired.
        """
        self._plugins = plugins or [PlaywrightBrowserPlugin()]
        self._operation_timeout = operation_timeout
        self._browser_inactive_threshold = browser_inactive_threshold

        self._active_browsers = list[BrowserController]()
        """A list of browsers currently active and being used to open pages."""

        self._inactive_browsers = list[BrowserController]()
        """A list of browsers currently inactive and not being used to open new pages,
        but may still contain open pages."""

        self._identify_inactive_browsers_task = RecurringTask(
            self._identify_inactive_browsers,
            identify_inactive_browsers_interval,
        )

        self._close_inactive_browsers_task = RecurringTask(
            self._close_inactive_browsers,
            close_inactive_browsers_interval,
        )

        self._total_pages_count = 0
        self._retire_browser_after_page_count = retire_browser_after_page_count
        self._pages = WeakValueDictionary[str, CrawleePage]()  # Track the pages in the pool
        self._plugins_cycle = itertools.cycle(self._plugins)  # Cycle through the plugins
        self._persistent_profiles: dict[Path, _PersistentProfile] = {}

        # Hooks for custom behavior at different stages of the browser and page lifecycles.
        self._pre_launch_hooks: list[Callable[[str, BrowserPlugin], Awaitable[None]]] = []
        self._post_launch_hooks: list[Callable[[str, BrowserController], Awaitable[None]]] = []
        self._pre_page_create_hooks: list[
            Callable[[str, BrowserController, dict[str, Any], ProxyInfo | None], Awaitable[None]]
        ] = []
        self._post_page_create_hooks: list[Callable[[CrawleePage, BrowserController], Awaitable[None]]] = []
        self._pre_page_close_hooks: list[Callable[[CrawleePage, BrowserController], Awaitable[None]]] = []
        self._post_page_close_hooks: list[Callable[[str, BrowserController], Awaitable[None]]] = []

        # Flag to indicate the context state.
        self._active = False

    @classmethod
    def with_default_plugin(
        cls,
        *,
        browser_type: BrowserType | None = None,
        user_data_dir: str | Path | None = None,
        browser_launch_options: Mapping[str, Any] | None = None,
        browser_new_context_options: Mapping[str, Any] | None = None,
        headless: bool | None = None,
        fingerprint_generator: FingerprintGenerator | None = None,
        use_incognito_pages: bool | None = False,
        **kwargs: Any,
    ) -> BrowserPool:
        """Initialize a new instance with a single `PlaywrightBrowserPlugin` configured with the provided options.

        Args:
            browser_type: The type of browser to launch:
                - 'chromium', 'firefox', 'webkit': Use Playwright-managed browsers
                - 'chrome': Use your locally installed Google Chrome browser. Requires Google Chrome to be installed on
                    the system.
            user_data_dir: Path to a user data directory, which stores browser session data like cookies
                and local storage.
            browser_launch_options: Keyword arguments to pass to the browser launch method. These options are provided
                directly to Playwright's `browser_type.launch` method. For more details, refer to the Playwright
                documentation: https://playwright.dev/python/docs/api/class-browsertype#browser-type-launch.
            browser_new_context_options: Keyword arguments to pass to the browser new context method. These options
                are provided directly to Playwright's `browser.new_context` method. For more details, refer to the
                Playwright documentation: https://playwright.dev/python/docs/api/class-browser#browser-new-context.
            headless: Whether to run the browser in headless mode.
            fingerprint_generator: An optional instance of implementation of `FingerprintGenerator` that is used
                to generate browser fingerprints together with consistent headers.
            use_incognito_pages: By default pages share the same browser context. If set to True each page uses its
                own context that is destroyed once the page is closed or crashes.
            kwargs: Additional arguments for default constructor.
        """
        plugin_options: dict = defaultdict(dict)
        plugin_options['browser_launch_options'] = dict(browser_launch_options) if browser_launch_options else {}
        plugin_options['browser_new_context_options'] = browser_new_context_options or {}

        if headless is not None:
            plugin_options['browser_launch_options']['headless'] = headless

        if use_incognito_pages is not None:
            plugin_options['use_incognito_pages'] = use_incognito_pages

        if browser_type:
            plugin_options['browser_type'] = browser_type

        if user_data_dir:
            plugin_options['user_data_dir'] = user_data_dir

        plugin = PlaywrightBrowserPlugin(
            **plugin_options,
            fingerprint_generator=fingerprint_generator,
        )
        return cls(plugins=[plugin], **kwargs)

    @property
    def plugins(self) -> Sequence[BrowserPlugin]:
        """Return the browser plugins."""
        return self._plugins

    @property
    def active_browsers(self) -> Sequence[BrowserController]:
        """Return the active browsers in the pool."""
        return self._active_browsers

    @property
    def inactive_browsers(self) -> Sequence[BrowserController]:
        """Return the inactive browsers in the pool."""
        return self._inactive_browsers

    @property
    def pages(self) -> Mapping[str, CrawleePage]:
        """Return the pages in the pool."""
        return self._pages

    @property
    def total_pages_count(self) -> int:
        """Return the total number of pages opened since the browser pool was launched."""
        return self._total_pages_count

    @property
    def active(self) -> bool:
        """Indicate whether the context is active."""
        return self._active

    async def __aenter__(self) -> BrowserPool:
        """Enter the context manager and initialize all browser plugins.

        Raises:
            RuntimeError: If the context manager is already active.
        """
        if self._active:
            raise RuntimeError(f'The {self.__class__.__name__} is already active.')

        self._active = True
        # Start the recurring tasks for identifying and closing inactive browsers
        self._identify_inactive_browsers_task.start()
        self._close_inactive_browsers_task.start()

        timeout = self._operation_timeout.total_seconds()

        try:
            for plugin in self._plugins:
                await asyncio.wait_for(plugin.__aenter__(), timeout)
        except asyncio.TimeoutError:
            logger.warning(f'Initializing of the browser plugin {plugin} timed out, will be skipped.')

        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        """Exit the context manager and close all browser plugins.

        Raises:
            RuntimeError: If the context manager is not active.
        """
        if not self._active:
            raise RuntimeError(f'The {self.__class__.__name__} is not active.')

        await self._identify_inactive_browsers_task.stop()
        await self._close_inactive_browsers_task.stop()

        for browser in self._active_browsers + self._inactive_browsers:
            await browser.close(force=True)
        self._active_browsers.clear()
        self._inactive_browsers.clear()
        self._persistent_profiles.clear()

        for plugin in self._plugins:
            await plugin.__aexit__(exc_type, exc_value, exc_traceback)

        self._active = False

    @ensure_context
    async def new_page(
        self,
        *,
        page_id: str | None = None,
        browser_plugin: BrowserPlugin | None = None,
        proxy_info: ProxyInfo | None = None,
    ) -> CrawleePage:
        """Open a new page in a browser using the specified or a random browser plugin.

        Args:
            page_id: The ID to assign to the new page. If not provided, a random ID is generated.
            browser_plugin: browser_plugin: The browser plugin to use for creating the new page.
                If not provided, the next plugin in the rotation is used.
            proxy_info: The proxy configuration to use for the new page.

        Returns:
            The newly created browser page.
        """
        if page_id in self.pages:
            raise ValueError(f'Page with ID: {page_id} already exists.')

        if browser_plugin and browser_plugin not in self.plugins:
            raise ValueError('Provided browser_plugin is not one of the plugins used by BrowserPool.')

        page_id = page_id or crypto_random_object_id(self._GENERATED_PAGE_ID_LENGTH)
        plugin = browser_plugin or next(self._plugins_cycle)

        return await self._get_new_page(page_id, plugin, proxy_info)

    @ensure_context
    async def new_page_with_each_plugin(self) -> Sequence[CrawleePage]:
        """Create a new page with each browser plugin in the pool.

        This method is useful for running scripts in multiple environments simultaneously, typically for testing
        or website analysis. Each page is created using a different browser plugin, allowing you to interact
        with various browser types concurrently.

        Returns:
            A list of newly created pages, one for each plugin in the pool.
        """
        pages_coroutines = [self.new_page(browser_plugin=plugin) for plugin in self._plugins]
        return await asyncio.gather(*pages_coroutines)

    async def _get_new_page(
        self,
        page_id: str,
        plugin: BrowserPlugin,
        proxy_info: ProxyInfo | None,
    ) -> CrawleePage:
        """Initialize a new browser page using the specified plugin.

        Select a browser with available capacity or launch a new one if needed. Create a new page in the selected
        browser with the provided proxy settings.
        """
        profile_path = plugin._persistent_profile if isinstance(plugin, PlaywrightBrowserPlugin) else None  # noqa: SLF001
        profile = None
        if profile_path is not None:
            profile = self._persistent_profiles.get(profile_path)
            if profile is None:
                profile = self._persistent_profiles[profile_path] = _PersistentProfile()

        try:
            if profile is None:
                crawlee_page, browser_controller = await self._open_page(page_id, plugin, proxy_info, None)
            else:
                crawlee_page, browser_controller = await self._open_profile_page(page_id, plugin, proxy_info, profile)
        except asyncio.TimeoutError as exc:
            raise TimeoutError(f'Creating a new page with plugin {plugin} timed out.') from exc
        except RuntimeError as exc:
            raise RuntimeError('Browser pool is not initialized.') from exc

        await self._execute_hooks(self._post_page_create_hooks, crawlee_page, browser_controller)
        self._override_page_close(crawlee_page, browser_controller, profile)
        return crawlee_page

    async def _open_profile_page(
        self,
        page_id: str,
        plugin: BrowserPlugin,
        proxy_info: ProxyInfo | None,
        profile: _PersistentProfile,
    ) -> tuple[CrawleePage, BrowserController]:
        """Reserve the profile while selecting its owner and opening the page."""
        async with async_timeout(self._operation_timeout.total_seconds()):
            await profile.lock.acquire()
        try:
            return await self._open_page(page_id, plugin, proxy_info, profile)
        finally:
            profile.lock.release()

    async def _open_page(
        self,
        page_id: str,
        plugin: BrowserPlugin,
        proxy_info: ProxyInfo | None,
        profile: _PersistentProfile | None,
    ) -> tuple[CrawleePage, BrowserController]:
        """Open a page and reserve its profile until the browser is retired and closed."""
        timeout = self._operation_timeout.total_seconds()
        if profile is None:
            browser_controller = self._pick_browser_with_free_capacity(plugin)
            if browser_controller is None:
                browser_controller = await asyncio.wait_for(self._launch_new_browser(page_id, plugin), timeout)
        else:
            browser_controller = await asyncio.wait_for(self._get_profile_browser(page_id, plugin, profile), timeout)

        browser_new_context_options = dict(plugin.browser_new_context_options)
        await self._execute_hooks(
            self._pre_page_create_hooks, page_id, browser_controller, browser_new_context_options, proxy_info
        )
        page = await asyncio.wait_for(
            browser_controller.new_page(browser_new_context_options=browser_new_context_options, proxy_info=proxy_info),
            timeout,
        )
        if profile is not None:
            page.on('close', lambda _: profile.page_closed.set())

        if browser_controller.total_opened_pages >= self._retire_browser_after_page_count:
            self._retire_browser(browser_controller)

        crawlee_page = CrawleePage(id=page_id, page=page, browser_type=plugin.browser_type)
        self._pages[page_id] = crawlee_page
        self._total_pages_count += 1
        return crawlee_page, browser_controller

    async def _get_profile_browser(
        self, page_id: str, plugin: BrowserPlugin, profile: _PersistentProfile
    ) -> BrowserController:
        """Reuse an available profile owner or wait until the previous owner releases its directory."""
        browser = profile.browser
        if browser is not None:
            while True:
                if browser in self._active_browsers and profile.plugin is plugin:
                    if browser.has_free_capacity:
                        return browser
                elif not browser.pages and not browser.is_opening_pages:
                    self._retire_browser(browser)
                    await self._close_profile_browser(browser, profile)
                    break

                profile.page_closed.clear()
                await profile.page_closed.wait()

        browser = await self._launch_new_browser(page_id, plugin)
        profile.browser = browser
        profile.plugin = plugin
        return browser

    async def _close_profile_browser(self, browser: BrowserController, profile: _PersistentProfile) -> None:
        """Release profile ownership after the previous browser finishes closing."""
        await browser.close()
        self._inactive_browsers.remove(browser)
        profile.browser = None
        profile.plugin = None

    def _profile_for_browser(self, browser: BrowserController) -> _PersistentProfile | None:
        return next((profile for profile in self._persistent_profiles.values() if profile.browser is browser), None)

    def _pick_browser_with_free_capacity(
        self,
        browser_plugin: BrowserPlugin,
    ) -> BrowserController | None:
        """Pick a browser with free capacity that matches the specified plugin."""
        for browser in self._active_browsers:
            if (
                browser.has_free_capacity
                and browser.AUTOMATION_LIBRARY == browser_plugin.AUTOMATION_LIBRARY
                and self._profile_for_browser(browser) is None
            ):
                return browser

        return None

    def _retire_browser(self, browser: BrowserController) -> None:
        """Retire a browser by moving it to the inactive list."""
        if browser in self._active_browsers:
            self._active_browsers.remove(browser)
            self._inactive_browsers.append(browser)

    async def _launch_new_browser(self, page_id: str, plugin: BrowserPlugin) -> BrowserController:
        """Launch a new browser instance using the specified plugin."""
        await self._execute_hooks(self._pre_launch_hooks, page_id, plugin)
        browser = await plugin.new_browser()

        try:
            await self._execute_hooks(self._post_launch_hooks, page_id, browser)
        except BaseException:
            # Catch BaseException to also clean up on CancelledError raised by the outer
            # asyncio.wait_for(operation_timeout) wrapping this call.
            try:
                await browser.close(force=True)
            except Exception:
                logger.exception('Failed to close browser after post_launch_hook error.')
            raise

        self._active_browsers.append(browser)
        return browser

    def _identify_inactive_browsers(self) -> None:
        """Identify inactive browsers and move them to the inactive list if their idle time exceeds the threshold."""
        for browser in list(self._active_browsers):
            profile = self._profile_for_browser(browser)
            if (
                browser.idle_time >= self._browser_inactive_threshold
                and not browser.is_opening_pages
                and (profile is None or not profile.lock.locked())
            ):
                self._active_browsers.remove(browser)
                self._inactive_browsers.append(browser)

    async def _close_inactive_browsers(self) -> None:
        """Close the browsers that have no active pages and have been idle for a certain period."""
        for browser in list(self._inactive_browsers):
            if browser not in self._inactive_browsers or browser.pages or browser.is_opening_pages:
                continue
            profile = self._profile_for_browser(browser)
            if profile is None:
                await browser.close()
                self._inactive_browsers.remove(browser)
            elif not profile.lock.locked():
                async with profile.lock:
                    if profile.browser is browser and not browser.pages and not browser.is_opening_pages:
                        await self._close_profile_browser(browser, profile)

    async def _execute_hooks(self, hooks: list[Callable[..., Awaitable[None]]], *args: Any) -> None:
        """Execute the provided hooks with the given arguments."""
        for hook in hooks:
            await hook(*args)

    def _override_page_close(
        self,
        crawlee_page: CrawleePage,
        browser_controller: BrowserController,
        profile: _PersistentProfile | None = None,
    ) -> None:
        """Override the page's close method to execute pre and post close hooks and bound the close itself.

        A browser can acknowledge the close and then never destroy the page, so neither the close call nor the page's
        `close` event ever finishes. When the close does not finish within `_PAGE_CLOSE_TIMEOUT`, the page is released
        from its browser anyway, and the browser is retired, so it gets no new pages and is closed once its remaining
        pages are closed. The hooks themselves run without a time limit.
        """
        original_close = crawlee_page.page.close

        async def close_page(*args: Any, **kwargs: Any) -> None:
            timeout = self._PAGE_CLOSE_TIMEOUT.total_seconds()
            try:
                await asyncio.wait_for(original_close(*args, **kwargs), timeout)
            except asyncio.TimeoutError:
                logger.warning(
                    f'Closing the page {crawlee_page.id} did not finish within {timeout} seconds, releasing it from '
                    'the pool anyway.'
                )
                browser_controller.register_page_closed(crawlee_page.page)
                self._retire_browser(browser_controller)
                if profile is not None:
                    profile.page_closed.set()

        async def close_with_hooks(*args: Any, **kwargs: Any) -> None:
            try:
                await self._execute_hooks(self._pre_page_close_hooks, crawlee_page, browser_controller)
            finally:
                await close_page(*args, **kwargs)
            await self._execute_hooks(self._post_page_close_hooks, crawlee_page.id, browser_controller)

        # `Page.close` is a regular method, so type checkers reject reassigning it directly.
        # Install the wrapped version through an untyped reference to the page.
        page: Any = crawlee_page.page
        page.close = close_with_hooks

    def pre_launch_hook(
        self, hook: Callable[[str, BrowserPlugin], Awaitable[None]]
    ) -> Callable[[str, BrowserPlugin], Awaitable[None]]:
        """Register a hook to be called just before a new browser is launched.

        The hook receives the page ID that triggered the launch and the `BrowserPlugin` being used.
        Use it for logging, metrics, or other side effects scoped to the browser launch.
        """
        self._pre_launch_hooks.append(hook)
        return hook

    def post_launch_hook(
        self, hook: Callable[[str, BrowserController], Awaitable[None]]
    ) -> Callable[[str, BrowserController], Awaitable[None]]:
        """Register a hook to be called right after a new browser is launched.

        The hook receives the page ID that triggered the launch and the newly created `BrowserController`.
        """
        self._post_launch_hooks.append(hook)
        return hook

    def pre_page_create_hook(
        self, hook: Callable[[str, BrowserController, dict[str, Any], ProxyInfo | None], Awaitable[None]]
    ) -> Callable[[str, BrowserController, dict[str, Any], ProxyInfo | None], Awaitable[None]]:
        """Register a hook to be called just before a new page is created.

        The hook receives the page ID, `BrowserController`, `browser_new_context_options`, and `ProxyInfo`.
        Note that depending on the `BrowserController` implementation, `browser_new_context_options` may not
        apply to every page individually. For example, `PlaywrightBrowserController` with
        ``use_incognito_pages=False`` shares a single context across all pages, so the options are applied
        only when the context is first created.
        """
        self._pre_page_create_hooks.append(hook)

        return hook

    def post_page_create_hook(
        self, hook: Callable[[CrawleePage, BrowserController], Awaitable[None]]
    ) -> Callable[[CrawleePage, BrowserController], Awaitable[None]]:
        """Register a hook to be called right after a new page is created.

        The hook receives the newly created `CrawleePage` and the `BrowserController`. Use it to apply
        changes to all pages, such as injecting scripts or configuring request interception.
        """
        self._post_page_create_hooks.append(hook)

        return hook

    def pre_page_close_hook(
        self, hook: Callable[[CrawleePage, BrowserController], Awaitable[None]]
    ) -> Callable[[CrawleePage, BrowserController], Awaitable[None]]:
        """Register a hook to be called just before a page is closed.

        The hook receives the `CrawleePage` and the `BrowserController`. Use it to collect last-second data,
        such as taking a screenshot or saving page state before the page is destroyed.
        """
        self._pre_page_close_hooks.append(hook)

        return hook

    def post_page_close_hook(
        self, hook: Callable[[str, BrowserController], Awaitable[None]]
    ) -> Callable[[str, BrowserController], Awaitable[None]]:
        """Register a hook to be called right after a page is closed.

        The hook receives the page ID and the `BrowserController`. Use it for cleanup or logging
        after a page's lifecycle ends.
        """
        self._post_page_close_hooks.append(hook)

        return hook
