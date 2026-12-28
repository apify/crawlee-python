from __future__ import annotations

import asyncio
from datetime import timedelta
from logging import getLogger
from pathlib import Path
from typing import TYPE_CHECKING, Any

from playwright.async_api import Playwright, async_playwright
from stagehand import AsyncStagehand
from typing_extensions import override

from crawlee import service_locator
from crawlee._utils.context import ensure_context
from crawlee._utils.docs import docs_group

from ._browser_plugin import BrowserPlugin
from ._stagehand_browser_controller import StagehandBrowserController
from ._stagehand_types import StagehandOptions

if TYPE_CHECKING:
    from collections.abc import Mapping
    from types import TracebackType

    from ._browser_controller import BrowserController
    from ._types import BrowserType


logger = getLogger(__name__)


@docs_group('Browser management')
class StagehandBrowserPlugin(BrowserPlugin):
    """A plugin for managing Stagehand AI-powered browser automation.

    It acts as a factory for creating `StagehandBrowserController` instances and manages the lifecycle of the shared
    `AsyncStagehand` REST client and the Playwright context. Depending on the configured environment, the browser runs
    locally via a bundled Chromium binary (`env='LOCAL'`) or in the Browserbase cloud (`env='BROWSERBASE'`). Playwright
    connects to the running browser via CDP, so only Chromium is supported.

    Not all Playwright browser and context options are supported — only those accepted by
    Stagehand's `BrowserLaunchOptions`. Because Stagehand creates the browser and its context together in a single
    `sessions.start()` call, both `browser_launch_options` and `browser_new_context_options` are merged into one set of
    options applied at session start.
    """

    AUTOMATION_LIBRARY = 'stagehand'

    _PLAYWRIGHT_STOP_TIMEOUT = timedelta(seconds=5)
    """The time limit for stopping Playwright while rolling back a failed entry."""

    def __init__(
        self,
        *,
        user_data_dir: str | Path | None = None,
        stagehand_options: StagehandOptions | None = None,
        browser_launch_options: dict[str, Any] | None = None,
        browser_new_context_options: dict[str, Any] | None = None,
        max_open_pages_per_browser: int = 20,
    ) -> None:
        """Initialize a new instance.

        Args:
            user_data_dir: Path to a user data directory, which stores browser session data like cookies and
                local storage.
            stagehand_options: Stagehand-specific configuration (model, API key, env, etc.).
            browser_launch_options: Keyword arguments passed to Stagehand's `BrowserLaunchOptions` on session start.
                Supported keys are a subset of Playwright's `browser_type.launch` options. These take priority over
                `browser_new_context_options` for shared keys. The defaults of `headless`, `executable_path` and
                `chromium_sandbox` come from the configuration active when a browser is launched, such as the one of the
                crawler that opens the page.
            browser_new_context_options: Additional options merged with `browser_launch_options` at lower priority.
                Subject to the same `BrowserLaunchOptions` constraints.
            max_open_pages_per_browser: The maximum number of pages that can be open in a single browser instance.
                Once reached, a new browser instance will be launched.
        """
        self._max_open_pages_per_browser = max_open_pages_per_browser
        self._stagehand_options = stagehand_options or StagehandOptions()

        is_local = self._stagehand_options.env == 'LOCAL'

        # The launch options apart from the defaults that come from the configuration. `browser_launch_options` take
        # priority over `browser_new_context_options` for shared keys.
        self._base_browser_launch_options: dict[str, Any] = {
            **(browser_new_context_options or {}),
            **(browser_launch_options or {}),
        }

        if user_data_dir is not None:
            self._base_browser_launch_options['user_data_dir'] = str(user_data_dir)

        # Parameters for AsyncStagehand.
        self._stagehand_init_params: dict[str, Any] = {
            'server': 'local' if is_local else 'remote',
            # `True` would run every browser of the server headless, also for a session that sets `headless` to `False`.
            'local_headless': False,
            'local_ready_timeout_s': self._stagehand_options.local_ready_timeout_s,
        }
        if self._stagehand_options.model_api_key is not None:
            self._stagehand_init_params['model_api_key'] = self._stagehand_options.model_api_key

        if not is_local:
            self._stagehand_init_params['browserbase_api_key'] = self._stagehand_options.browserbase_api_key
            self._stagehand_init_params['browserbase_project_id'] = self._stagehand_options.project_id

        self._stagehand_client: AsyncStagehand | None = None
        self._playwright_context_manager = async_playwright()
        self._playwright: Playwright | None = None
        self._playwright_chromium_path: str | None = None
        self._active = False

    @property
    @override
    def _persistent_profile(self) -> str | Path | None:
        # A custom launcher may ignore the directory. It can opt in by overriding this property.
        if type(self).new_browser is not StagehandBrowserPlugin.new_browser:
            return None
        if self._stagehand_options.env != 'LOCAL':
            return None
        path = self._base_browser_launch_options.get('user_data_dir')
        return path if isinstance(path, (str, Path)) else None

    @property
    @override
    def active(self) -> bool:
        return self._active

    @property
    @override
    def browser_type(self) -> BrowserType:
        return 'chromium'

    @property
    @override
    def browser_launch_options(self) -> Mapping[str, Any]:
        """Return the options passed to Stagehand's `BrowserLaunchOptions` on session start.

        These are a subset of Playwright's `browser_type.launch` options — only keys recognised by Stagehand's
        `BrowserLaunchOptions` take effect.

        Each read returns a new mapping, with the defaults from the configuration active at that moment.
        """
        config = service_locator.get_configuration()

        options: dict[str, Any] = {
            'headless': config.headless,
            'chromium_sandbox': not config.disable_browser_sandbox,
            **self._base_browser_launch_options,
        }

        if executable_path := config.default_browser_path or self._playwright_chromium_path:
            options.setdefault('executable_path', executable_path)

        # Stagehand's BrowserLaunchOptions accept `chromium_sandbox` but the field is not propagated
        # to the underlying Chromium launch, so containers running as root hit ECONNREFUSED on the CDP port.
        # Inject `--no-sandbox` explicitly when the sandbox is disabled.
        if not options['chromium_sandbox']:
            args = list(options.get('args') or [])
            if '--no-sandbox' not in args:
                args.append('--no-sandbox')
            options['args'] = args

        return options

    @property
    @override
    def browser_new_context_options(self) -> Mapping[str, Any]:
        """Return the browser context options passed to Stagehand's `BrowserLaunchOptions`.

        Stagehand creates the browser and its context together in a single `sessions.start()` call, so context-level
        options such as `viewport` and `locale` are part of `BrowserLaunchOptions`, and these are the same options as
        `browser_launch_options`. A `pre_page_create_hook` that modifies the options it receives for the first page of a
        browser takes effect, because session creation is deferred until the first `new_page` call.
        """
        return self.browser_launch_options

    @property
    @override
    def max_open_pages_per_browser(self) -> int:
        return self._max_open_pages_per_browser

    @property
    def stagehand_options(self) -> StagehandOptions:
        """Return the Stagehand-specific configuration options."""
        return self._stagehand_options

    @override
    async def __aenter__(self) -> StagehandBrowserPlugin:
        if self._active:
            raise RuntimeError(f'The {self.__class__.__name__} is already active.')

        self._active = True

        try:
            self._playwright = await self._playwright_context_manager.__aenter__()

            if self._stagehand_options.env == 'LOCAL':
                self._playwright_chromium_path = self._playwright.chromium.executable_path
                logger.debug('Resolved Chromium path from Playwright: %s', self._playwright_chromium_path)

                # The server uses it only for a session without an `executable_path`, such as one of a subclass that
                # overrides `browser_launch_options`.
                default_browser_path = service_locator.get_configuration().default_browser_path
                self._stagehand_init_params['local_chrome_path'] = self._base_browser_launch_options.get(
                    'executable_path', default_browser_path or self._playwright_chromium_path
                )

            client = AsyncStagehand(**self._stagehand_init_params)
            await client.__aenter__()
            self._stagehand_client = client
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
            if self._stagehand_client is not None:
                await self._stagehand_client.__aexit__(exc_type, exc_value, exc_traceback)
        finally:
            try:
                await self._playwright_context_manager.__aexit__(exc_type, exc_value, exc_traceback)
            finally:
                self._stagehand_client = None
                self._playwright = None
                self._playwright_context_manager = async_playwright()
                self._active = False

    @override
    @ensure_context
    async def new_browser(self) -> BrowserController:
        if not self._playwright or not self._stagehand_client:
            raise RuntimeError(f'{self.__class__.__name__} is not initialized.')

        controller = StagehandBrowserController(
            playwright=self._playwright,
            stagehand_client=self._stagehand_client,
            stagehand_options=self._stagehand_options,
            max_open_pages_per_browser=self._max_open_pages_per_browser,
        )
        # The pool hands the profile over only after this controller ends its session.
        controller._uses_fixed_profile = self._persistent_profile is not None  # noqa: SLF001
        # The server leaves the headless mode to each session, also to one started without the options of the plugin.
        default_headless = service_locator.get_configuration().headless
        controller._headless = self.browser_launch_options.get('headless', default_headless)  # noqa: SLF001
        return controller
