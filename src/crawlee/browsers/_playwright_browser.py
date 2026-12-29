from __future__ import annotations

import asyncio
import shutil
import tempfile
from datetime import timedelta
from logging import getLogger
from pathlib import Path
from typing import TYPE_CHECKING, Any

from playwright.async_api import Browser
from typing_extensions import override

from crawlee._utils.docs import docs_group

from ._utils import create_launch_error

if TYPE_CHECKING:
    from playwright.async_api import BrowserContext, BrowserType, CDPSession, Page

logger = getLogger(__name__)


@docs_group('Browser management')
class PlaywrightPersistentBrowser(Browser):
    """A wrapper for Playwright's `Browser` that operates with a persistent context.

    It utilizes Playwright's persistent browser context feature, maintaining user data across sessions.
    While it follows the same interface as Playwright's `Browser` class, there is no abstract base class
    enforcing this. There is a limitation that only a single persistent context is allowed.
    """

    _TMP_DIR_PREFIX = 'apify-playwright-firefox-taac-'

    _TMP_DIR_DELETE_ATTEMPTS = 50
    """The number of attempts to remove the temporary user data directory."""

    _TMP_DIR_DELETE_INTERVAL = timedelta(milliseconds=100)
    """The delay between the attempts to remove the temporary user data directory."""

    def __init__(
        self,
        browser_type: BrowserType,
        user_data_dir: str | Path | None,
        *,
        browser_launch_options: dict[str, Any],
    ) -> None:
        self._browser_type = browser_type
        self._browser_launch_options = browser_launch_options
        self._user_data_dir = user_data_dir
        self._temp_dir: Path | None = None
        # The `close` method and the context's `close` event both trigger the removal. The lock makes the `close` method
        # wait for a removal the event already started.
        self._temp_dir_lock = asyncio.Lock()

        self._context: BrowserContext | None = None
        self._is_connected = True

    @property
    def browser_type(self) -> BrowserType:
        return self._browser_type

    @property
    def contexts(self) -> list[BrowserContext]:
        return [self._context] if self._context else []

    def is_connected(self) -> bool:
        return self._is_connected

    async def new_context(self, **context_options: Any) -> BrowserContext:
        """Create persistent context instead of regular one. Merge launch options with context options.

        Raises:
            BrowserLaunchError: If the browser fails to launch.
        """
        if self._context:
            raise RuntimeError('Persistent browser can have only one context')

        launch_options = self._browser_launch_options | context_options

        if self._user_data_dir:
            user_data_dir = self._user_data_dir
        else:
            user_data_dir = tempfile.mkdtemp(prefix=self._TMP_DIR_PREFIX)
            self._temp_dir = Path(user_data_dir)

        try:
            self._context = await self._browser_type.launch_persistent_context(
                user_data_dir=user_data_dir, **launch_options
            )
        except Exception as exc:
            await self._delete_temp_dir()
            raise create_launch_error(launch_options) from exc

        self._context.on('close', self._on_context_close)

        return self._context

    async def _on_context_close(self, _: BrowserContext) -> None:
        self._is_connected = False
        if self._temp_dir:
            await self._delete_temp_dir()

    async def _delete_temp_dir(self) -> None:
        """Remove the temporary user data directory, retrying until the browser releases its files.

        Browser helper processes can outlive the context: they keep files in the directory open, which makes the removal
        fail on Windows, and they can write into the directory again after it is removed, which recreates it. Each
        attempt therefore waits before checking that the directory is gone. The context's `close` event fires before the
        browser process exits, so `close` runs the removal again after the browser is gone.
        """
        async with self._temp_dir_lock:
            temp_dir = self._temp_dir

            if not temp_dir:
                return

            for _attempt in range(self._TMP_DIR_DELETE_ATTEMPTS):
                await asyncio.to_thread(shutil.rmtree, temp_dir, ignore_errors=True)
                await asyncio.sleep(self._TMP_DIR_DELETE_INTERVAL.total_seconds())

                if not temp_dir.exists():
                    return

            logger.warning('Could not remove the temporary user data directory "%s".', temp_dir)

    @override
    async def close(self, **kwargs: Any) -> None:
        """Close browser by closing its context."""
        if self._context:
            await self._context.close()
            self._context = None
        self._is_connected = False
        await self._delete_temp_dir()
        self._temp_dir = None

    @property
    @override
    def version(self) -> str:
        raise NotImplementedError('Persistent browser does not support version.')

    async def new_page(self, **kwargs: Any) -> Page:
        raise NotImplementedError('Persistent browser does not support new page.')

    @override
    async def new_browser_cdp_session(self) -> CDPSession:
        raise NotImplementedError('Persistent browser does not support new browser CDP session.')

    async def start_tracing(self, **kwargs: Any) -> None:
        raise NotImplementedError('Persistent browser does not support tracing.')

    async def stop_tracing(self, **kwargs: Any) -> bytes:
        raise NotImplementedError('Persistent browser does not support tracing.')
