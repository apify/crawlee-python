# Inspiration: https://github.com/apify/crawlee/tree/v3.10.1/packages/browser-pool/

from __future__ import annotations

import asyncio
import itertools
from collections import defaultdict
from datetime import timedelta
from logging import getLogger
from pathlib import Path
from typing import TYPE_CHECKING, Any
from weakref import WeakValueDictionary

from crawlee._utils.context import ensure_context
from crawlee._utils.crypto import crypto_random_object_id
from crawlee._utils.docs import docs_group
from crawlee._utils.recurring_task import RecurringTask
from crawlee.browsers._browser_controller import BrowserController
from crawlee.browsers._playwright_browser_plugin import PlaywrightBrowserPlugin
from crawlee.browsers._types import BrowserType, CrawleePage

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Coroutine, Iterable, Mapping, Sequence
    from types import TracebackType

    from crawlee.browsers._browser_plugin import BrowserPlugin
    from crawlee.fingerprint_suite import FingerprintGenerator
    from crawlee.proxy_configuration import ProxyInfo

logger = getLogger(__name__)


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
        browser_per_proxy: bool = False,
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
            browser_per_proxy: If True, a page reuses only a browser that was opened with the same proxy URL (or with
                no proxy, when the page has none). Otherwise a new browser is launched. By default any browser with
                free capacity is reused, so with `use_incognito_pages=False` the proxy of the first page applies to
                all later pages of that browser.
        """
        self._plugins = plugins or [PlaywrightBrowserPlugin()]
        self._browser_per_proxy = browser_per_proxy
        self._browser_proxy_urls = dict[BrowserController, str | None]()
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

        self._profile_locks: dict[Path, asyncio.Lock] = {}
        self._profile_owners: dict[Path, tuple[BrowserPlugin, BrowserController]] = {}
        self._profile_pending: dict[BrowserController, int] = {}

        self._total_pages_count = 0
        self._retire_browser_after_page_count = retire_browser_after_page_count
        self._pages = WeakValueDictionary[str, CrawleePage]()  # Track the pages in the pool
        self._plugins_cycle = itertools.cycle(self._plugins)  # Cycle through the plugins
        self._entered_plugins: list[BrowserPlugin] = []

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
        """Return the open pages in the pool."""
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
                self._entered_plugins.append(plugin)
        except TimeoutError:
            logger.warning('Initializing of the browser plugin %s timed out, will be skipped.', plugin)
        except BaseException:
            try:
                await self.__aexit__(None, None, None)
            except Exception:
                logger.warning('Exiting a browser plugin failed while rolling back the pool entry.', exc_info=True)
            raise

        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        """Exit the context manager and close the browser plugins it entered.

        Raises:
            RuntimeError: If the context manager is not active.
        """
        if not self._active:
            raise RuntimeError(f'The {self.__class__.__name__} is not active.')

        # Every browser and plugin is closed even when an earlier step fails, as an inactive pool can't be exited again.
        failures: list[BaseException] = []
        try:
            try:
                await self._stop_recurring_tasks()
            finally:
                try:
                    browser_closes = (
                        browser.close(force=True) for browser in self._active_browsers + self._inactive_browsers
                    )
                    await self._run_collecting_failures(browser_closes, failures)
                finally:
                    self._active_browsers.clear()
                    self._inactive_browsers.clear()
                    self._profile_owners.clear()
                    self._profile_locks.clear()
                    self._profile_pending.clear()
                    self._browser_proxy_urls.clear()

                    try:
                        plugin_exits = (
                            plugin.__aexit__(exc_type, exc_value, exc_traceback) for plugin in self._entered_plugins
                        )
                        await self._run_collecting_failures(plugin_exits, failures)
                    finally:
                        self._entered_plugins.clear()
                        self._active = False
        except BaseException:
            # A cancellation above is raised instead, so the failures are only logged.
            for failure in failures:
                logger.warning('Closing the browser pool failed.', exc_info=failure)
            raise

        for failure in failures[1:]:
            logger.warning('Closing the browser pool failed.', exc_info=failure)
        if failures:
            raise failures[0]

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

        If a page fails to open, the pages of the other plugins are closed. The error is raised only after every plugin
        finishes.

        Returns:
            A list of newly created pages, one for each plugin in the pool.
        """
        tasks = [asyncio.create_task(self.new_page(browser_plugin=plugin)) for plugin in self._plugins]
        try:
            return await asyncio.gather(*tasks)
        except BaseException:
            # Wait for every plugin, so that no page opens after the error is raised.
            try:
                await asyncio.gather(*tasks, return_exceptions=True)
            finally:
                # A cancelled `gather` still waits for its tasks, so each one is done here.
                opened_pages = [task.result() for task in tasks if not task.cancelled() and task.exception() is None]
                await asyncio.gather(*(self._discard_page(page) for page in opened_pages))
            raise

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
        timeout = self._operation_timeout.total_seconds()
        proxy_url = proxy_info.url if proxy_info else None
        profile = plugin._persistent_profile  # noqa: SLF001
        reserved_browser: BrowserController | None = None

        try:
            if profile:
                # The same budget covers lock acquisition, draining, shutdown and allocation.
                reserved_browser = await asyncio.wait_for(
                    self._reserve_profile_browser(Path(profile), page_id, plugin, proxy_url), timeout
                )
                browser_controller = reserved_browser
            else:
                browser_controller = self._pick_browser_with_free_capacity(plugin, proxy_url)
                if not browser_controller:
                    browser_controller = await asyncio.wait_for(self._launch_new_browser(page_id, plugin), timeout)
                    self._browser_proxy_urls[browser_controller] = proxy_url
            browser_new_context_options = dict(plugin.browser_new_context_options)

            await self._execute_hooks(
                self._pre_page_create_hooks, page_id, browser_controller, browser_new_context_options, proxy_info
            )

            try:
                page = await asyncio.wait_for(
                    browser_controller.new_page(
                        browser_new_context_options=browser_new_context_options,
                        proxy_info=proxy_info,
                    ),
                    timeout,
                )
            except Exception as exc:
                if isinstance(exc, TimeoutError) or not browser_controller.is_browser_connected:
                    self._retire_browser(browser_controller)
                raise
        except TimeoutError as exc:
            raise TimeoutError(f'Creating a new page with plugin {plugin} timed out.') from exc
        finally:
            # The pool clears the counts on exit, while this call may still be running.
            if reserved_browser in self._profile_pending:
                self._profile_pending[reserved_browser] -= 1

        if browser_controller.total_opened_pages >= self._retire_browser_after_page_count:
            self._retire_browser(browser_controller)

        crawlee_page = CrawleePage(id=page_id, page=page, browser_type=plugin.browser_type)
        # A page that closed in the meantime has already emitted its close event, so it must not be tracked.
        if not page.is_closed():
            page.on('close', lambda _: self._release_page(crawlee_page))
            self._pages[page_id] = crawlee_page
        self._total_pages_count += 1

        self._override_page_close(crawlee_page, browser_controller)

        try:
            await self._execute_hooks(self._post_page_create_hooks, crawlee_page, browser_controller)
        except BaseException:
            await self._discard_page(crawlee_page)
            raise

        return crawlee_page

    def _release_page(self, crawlee_page: CrawleePage) -> None:
        """Remove a closed page from the pool, unless a newer page has taken its ID."""
        if self._pages.get(crawlee_page.id) is crawlee_page:
            del self._pages[crawlee_page.id]

    async def _discard_page(self, crawlee_page: CrawleePage) -> None:
        """Close a page that the caller never gets. A failure is only logged, so the original error can be raised."""
        try:
            await crawlee_page.page.close()
        except Exception:
            logger.warning('Closing the unused page %s failed.', crawlee_page.id, exc_info=True)

    def _pick_browser_with_free_capacity(
        self,
        browser_plugin: BrowserPlugin,
        proxy_url: str | None = None,
    ) -> BrowserController | None:
        """Pick a connected browser with free capacity that matches the plugin (and proxy, if `browser_per_proxy`).

        Any disconnected browser found along the way is retired. Browsers that own a fixed profile are skipped.
        """
        for browser in list(self._active_browsers):
            if not browser.is_browser_connected:
                self._retire_browser(browser)
                continue

            if (
                browser not in self._profile_pending
                and browser.has_free_capacity
                and browser.AUTOMATION_LIBRARY == browser_plugin.AUTOMATION_LIBRARY
                and self._matches_proxy(browser, proxy_url)
            ):
                return browser

        return None

    def _matches_proxy(self, browser: BrowserController, proxy_url: str | None) -> bool:
        """Tell whether the browser may open a page with the given proxy URL."""
        return not self._browser_per_proxy or self._browser_proxy_urls.get(browser) == proxy_url

    async def _reserve_profile_browser(
        self,
        profile: Path,
        page_id: str,
        plugin: BrowserPlugin,
        proxy_url: str | None,
    ) -> BrowserController:
        """Select a controller without letting two live browsers use a fixed profile.

        With `browser_per_proxy`, a browser opened with another proxy is closed first, once its pages close.
        """
        profile = await asyncio.to_thread(profile.resolve)
        async with self._profile_locks.setdefault(profile, asyncio.Lock()):
            while (owner := self._profile_owners.get(profile)) is not None:
                owner_plugin, browser = owner
                pending = self._profile_pending[browser]
                if (
                    browser in self._active_browsers
                    and owner_plugin is plugin
                    and browser.is_browser_connected
                    and self._matches_proxy(browser, proxy_url)
                ):
                    if browser._has_capacity_for_pending_pages(pending):  # noqa: SLF001
                        self._profile_pending[browser] += 1
                        return browser
                elif not browser.pages and not pending and not browser.is_opening_pages:
                    self._retire_browser(browser)
                    await self._close_profile_browser(profile, browser)
                    break

                # Poll until the owner frees a slot or all its pages close.
                await asyncio.sleep(0.02)

            browser = await self._launch_new_browser(page_id, plugin)
            self._profile_owners[profile] = (plugin, browser)
            self._profile_pending[browser] = 1
            self._browser_proxy_urls[browser] = proxy_url
            return browser

    async def _close_profile_browser(self, profile: Path, browser: BrowserController) -> None:
        """Release the profile only after the old browser closes successfully."""
        await browser.close()
        self._inactive_browsers.remove(browser)
        del self._profile_owners[profile]
        del self._profile_pending[browser]
        self._browser_proxy_urls.pop(browser, None)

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
        """Identify inactive or disconnected browsers and move them to the inactive list."""
        for browser in list(self._active_browsers):
            if not browser.is_browser_connected:
                self._retire_browser(browser)
                continue
            if browser in self._profile_pending and (browser.pages or self._profile_pending[browser]):
                continue
            if browser.idle_time >= self._browser_inactive_threshold and not browser.is_opening_pages:
                self._retire_browser(browser)

    async def _close_inactive_browsers(self) -> None:
        """Close the browsers that have no active pages and have been idle for a certain period."""
        for profile, (_, browser) in list(self._profile_owners.items()):
            lock = self._profile_locks[profile]
            if not lock.locked() and browser in self._inactive_browsers:
                async with lock:
                    if not browser.pages and not browser.is_opening_pages and not self._profile_pending[browser]:
                        try:
                            await self._close_profile_browser(profile, browser)
                        except Exception:
                            logger.warning(
                                'Failed to close the inactive browser of the profile %s, will retry.',
                                profile,
                                exc_info=True,
                            )

        for browser in list(self._inactive_browsers):
            if browser not in self._profile_pending and not browser.pages and not browser.is_opening_pages:
                await browser.close()
                self._inactive_browsers.remove(browser)
                self._browser_proxy_urls.pop(browser, None)

    async def _stop_recurring_tasks(self) -> None:
        try:
            await self._identify_inactive_browsers_task.stop()
        finally:
            await self._close_inactive_browsers_task.stop()

    @staticmethod
    async def _run_collecting_failures(
        coroutines: Iterable[Coroutine[Any, Any, object]], failures: list[BaseException]
    ) -> None:
        """Run `coroutines` concurrently and add their errors to `failures`, also when the wait is cancelled."""
        tasks = [asyncio.create_task(coroutine) for coroutine in coroutines]
        try:
            await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            # A cancelled `gather` still waits for its tasks, so each one is done here.
            errors = (task.exception() for task in tasks if not task.cancelled())
            failures.extend(error for error in errors if error is not None)

    async def _execute_hooks(self, hooks: list[Callable[..., Awaitable[None]]], *args: Any) -> None:
        """Execute the provided hooks with the given arguments."""
        for hook in hooks:
            await hook(*args)

    def _override_page_close(self, crawlee_page: CrawleePage, browser_controller: BrowserController) -> None:
        """Override the page's close method to execute pre and post close hooks and bound the close itself.

        A browser can acknowledge the close and then never destroy the page, so neither the close call nor the page's
        `close` event ever finishes. When the close does not finish within `_PAGE_CLOSE_TIMEOUT`, the page is released
        from its browser anyway, and the browser is retired, so it gets no new pages and is closed once its remaining
        pages are closed. The hooks themselves run without a time limit.

        The first `close` call runs the hooks even when the page has already closed on its own. Once the page is closed
        or released, a later call skips the pre close hooks, and runs the post close hooks only if they are still
        pending, for example because a pre close hook failed. It still calls the original close, since a controller can
        replace it with one that releases more than the page.
        """
        original_close = crawlee_page.page.close
        close_started = False
        post_hooks_pending = False

        async def close_page(*args: Any, **kwargs: Any) -> None:
            timeout = self._PAGE_CLOSE_TIMEOUT.total_seconds()
            try:
                await asyncio.wait_for(original_close(*args, **kwargs), timeout)
            except TimeoutError:
                logger.warning(
                    'Closing the page %s did not finish within %s seconds, releasing it from the pool anyway.',
                    crawlee_page.id,
                    timeout,
                )
                browser_controller.register_page_closed(crawlee_page.page)
                self._release_page(crawlee_page)
                self._retire_browser(browser_controller)

        async def close_with_hooks(*args: Any, **kwargs: Any) -> None:
            nonlocal close_started, post_hooks_pending
            # A page can stay open after a `close` call, for example one with `run_before_unload`. The pool tracks it
            # until it closes.
            run_pre_hooks = not close_started or self._pages.get(crawlee_page.id) is crawlee_page
            if run_pre_hooks:
                close_started = True
                post_hooks_pending = True

            try:
                if run_pre_hooks:
                    await self._execute_hooks(self._pre_page_close_hooks, crawlee_page, browser_controller)
            finally:
                await close_page(*args, **kwargs)

            if post_hooks_pending:
                post_hooks_pending = False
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
        changes to all pages, such as injecting scripts or configuring request interception. If the hook raises, the
        page is closed, which runs the page close hooks, and `new_page` raises the error.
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
