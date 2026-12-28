# Inspiration: https://github.com/apify/crawlee/blob/v3.10.1/packages/browser-pool/src/playwright/playwright-plugin.ts

from __future__ import annotations

import asyncio
from datetime import timedelta
from logging import getLogger
from typing import TYPE_CHECKING, Any

from playwright.async_api import Playwright, async_playwright
from typing_extensions import override

from crawlee import service_locator
from crawlee._utils.context import ensure_context
from crawlee._utils.docs import docs_group
from crawlee.browsers._browser_plugin import BrowserPlugin
from crawlee.browsers._playwright_browser import PlaywrightPersistentBrowser
from crawlee.browsers._playwright_browser_controller import PlaywrightBrowserController

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path
    from types import TracebackType

    from playwright.async_api._generated import Browser

    from crawlee.browsers._types import BrowserType
    from crawlee.fingerprint_suite import FingerprintGenerator

logger = getLogger(__name__)


def _with_automation_controlled_disabled(args: Sequence[str] | None) -> list[str]:
    """Return the Chromium args with `AutomationControlled` added to `--disable-blink-features`."""
    merged = list(args or [])
    for index, arg in enumerate(merged):
        if arg.startswith('--disable-blink-features='):
            if 'AutomationControlled' not in arg.split('=', 1)[1].split(','):
                merged[index] = f'{arg},AutomationControlled'
            return merged
    merged.append('--disable-blink-features=AutomationControlled')
    return merged


@docs_group('Browser management')
class PlaywrightBrowserPlugin(BrowserPlugin):
    """A plugin for managing Playwright automation library.

    It is a plugin designed to manage browser instances using the Playwright automation library. It acts as a factory
    for creating new browser instances and provides a unified interface for interacting with different browser types
    (chromium, firefox, webkit and chrome). This class integrates configuration options for browser launches (headless
    mode, executable paths, sandboxing, ...). It also manages browser contexts and the number of pages open within each
    browser instance, ensuring that resource limits are respected.
    """

    AUTOMATION_LIBRARY = 'playwright'

    _PLAYWRIGHT_STOP_TIMEOUT = timedelta(seconds=5)
    """The time limit for stopping Playwright while rolling back a failed entry."""

    def __init__(
        self,
        *,
        browser_type: BrowserType = 'chromium',
        user_data_dir: str | Path | None = None,
        browser_launch_options: dict[str, Any] | None = None,
        browser_new_context_options: dict[str, Any] | None = None,
        max_open_pages_per_browser: int = 20,
        use_incognito_pages: bool = False,
        fingerprint_generator: FingerprintGenerator | None = None,
    ) -> None:
        """Initialize a new instance.

        Args:
            browser_type: The type of browser to launch:
                - 'chromium', 'firefox', 'webkit': Use Playwright-managed browsers
                - 'chrome': Use your locally installed Google Chrome browser. Requires Google Chrome to be installed on
                    the system.
            user_data_dir: Path to a User Data Directory, which stores browser session data like cookies and local
                storage.
            browser_launch_options: Keyword arguments to pass to the browser launch method. These options are provided
                directly to Playwright's `browser_type.launch` method. For more details, refer to the Playwright
                documentation: https://playwright.dev/python/docs/api/class-browsertype#browser-type-launch. The
                defaults of `headless`, `executable_path` and `chromium_sandbox` come from the configuration active when
                a browser is launched, such as the one of the crawler that opens the page.
            browser_new_context_options: Keyword arguments to pass to the browser new context method. These options
                are provided directly to Playwright's `browser.new_context` method. For more details, refer to the
                Playwright documentation: https://playwright.dev/python/docs/api/class-browser#browser-new-context.
            max_open_pages_per_browser: The maximum number of pages that can be opened in a single browser instance.
                Once reached, a new browser instance will be launched to handle the excess.
            use_incognito_pages: By default pages share the same browser context. If set to True each page uses its
                own context that is destroyed once the page is closed or crashes.
            fingerprint_generator: An optional instance of implementation of `FingerprintGenerator` that is used
                to generate browser fingerprints together with consistent headers.
        """
        # The launch options apart from the defaults that come from the configuration.
        self._base_browser_launch_options: dict[str, Any] = dict(browser_launch_options or {})

        # Map 'chrome' to 'chromium' with the 'chrome' channel.
        if browser_type == 'chrome':
            browser_type = 'chromium'
            # Chromium parameter 'channel' set to 'chrome' enables using installed Google Chrome.
            self._base_browser_launch_options.setdefault('channel', 'chrome')

        self._browser_type: BrowserType = browser_type
        if browser_type == 'chromium':
            # Keep `navigator.webdriver` false, as in a browser that a person started.
            self._base_browser_launch_options['args'] = _with_automation_controlled_disabled(
                self._base_browser_launch_options.get('args')
            )
        self._browser_new_context_options = dict(browser_new_context_options or {})
        # A fingerprint sets its own user agent in the page scripts, so the contexts have to use that one.
        if browser_type == 'chromium' and fingerprint_generator is None:
            launch_user_agent = next(
                (
                    arg.split('=', 1)[1]
                    for arg in self._base_browser_launch_options['args']
                    if arg.startswith('--user-agent=')
                ),
                None,
            )
            if launch_user_agent is not None:
                # Browser contexts keep the user agent of a `--user-agent` launch argument.
                self._browser_new_context_options.setdefault('user_agent', launch_user_agent)
        self._max_open_pages_per_browser = max_open_pages_per_browser
        self._use_incognito_pages = use_incognito_pages
        self._user_data_dir = user_data_dir

        self._playwright_context_manager = async_playwright()
        self._playwright: Playwright | None = None

        # Flag to indicate the context state.
        self._active = False

        self._fingerprint_generator = fingerprint_generator

    @property
    @override
    def _persistent_profile(self) -> str | Path | None:
        # A custom launcher may ignore the directory, and its subclass may skip the base `__init__()`. It can opt in by
        # overriding this property.
        if type(self).new_browser is not PlaywrightBrowserPlugin.new_browser:
            return None
        if self._use_incognito_pages:
            return None
        return self._user_data_dir

    @property
    @override
    def active(self) -> bool:
        return self._active

    @property
    @override
    def browser_type(self) -> BrowserType:
        return self._browser_type

    @property
    @override
    def browser_launch_options(self) -> Mapping[str, Any]:
        """Return the options for the `browser.launch` method.

        Keyword arguments to pass to the browser launch method. These options are provided directly to Playwright's
        `browser_type.launch` method. For more details, refer to the Playwright documentation:
         https://playwright.dev/python/docs/api/class-browsertype#browser-type-launch.

        Each read returns a new mapping, with the defaults from the configuration active at that moment.
        """
        config = service_locator.get_configuration()

        return {
            'headless': config.headless,
            'executable_path': config.default_browser_path,
            'chromium_sandbox': not config.disable_browser_sandbox,
            **self._base_browser_launch_options,
        }

    @property
    @override
    def browser_new_context_options(self) -> Mapping[str, Any]:
        """Return the options for the `browser.new_context` method.

        Keyword arguments to pass to the browser new context method. These options are provided directly to Playwright's
        `browser.new_context` method. For more details, refer to the Playwright documentation:
        https://playwright.dev/python/docs/api/class-browser#browser-new-context.
        """
        return self._browser_new_context_options

    @property
    @override
    def max_open_pages_per_browser(self) -> int:
        return self._max_open_pages_per_browser

    @override
    async def __aenter__(self) -> PlaywrightBrowserPlugin:
        if self._active:
            raise RuntimeError(f'The {self.__class__.__name__} is already active.')

        self._active = True

        try:
            self._playwright = await self._playwright_context_manager.__aenter__()
        except BaseException:
            # Best effort: a Playwright driver that has already started is stopped too.
            try:
                timeout = self._PLAYWRIGHT_STOP_TIMEOUT.total_seconds()
                await asyncio.wait_for(self.__aexit__(None, None, None), timeout)
            except Exception:
                logger.debug('Stopping Playwright failed while rolling back the plugin entry.', exc_info=True)
            raise

        return self

    @override
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        if not self._active:
            raise RuntimeError(f'The {self.__class__.__name__} is not active.')

        try:
            await self._playwright_context_manager.__aexit__(exc_type, exc_value, exc_traceback)
        finally:
            self._playwright_context_manager = async_playwright()
            self._active = False

    @override
    @ensure_context
    async def new_browser(self) -> PlaywrightBrowserController:
        if not self._playwright:
            raise RuntimeError('Playwright browser plugin is not initialized.')

        if self._browser_type == 'chromium':
            browser_type = self._playwright.chromium
        elif self._browser_type == 'firefox':
            browser_type = self._playwright.firefox
        elif self._browser_type == 'webkit':
            browser_type = self._playwright.webkit
        else:
            raise ValueError(f'Invalid browser type: {self._browser_type}')

        launch_options = dict(self.browser_launch_options)

        if launch_options.get('channel') == 'chrome' and (executable_path := launch_options.get('executable_path')):
            logger.debug(
                "Using browser executable from %s, which takes precedence over 'chrome' channel.", executable_path
            )

        if self._use_incognito_pages:
            browser: Browser | PlaywrightPersistentBrowser = await browser_type.launch(**launch_options)
        else:
            # The browser launches with its first page, maybe one of another crawler, so it reads the options then.
            browser = PlaywrightPersistentBrowser(
                browser_type, self._user_data_dir, browser_launch_options=lambda: self.browser_launch_options
            )

        return PlaywrightBrowserController(
            browser,
            use_incognito_pages=self._use_incognito_pages,
            max_open_pages_per_browser=self._max_open_pages_per_browser,
            fingerprint_generator=self._fingerprint_generator,
        )
