# Inspiration: https://github.com/apify/crawlee/blob/v3.10.1/packages/browser-pool/src/abstract-classes/browser-controller.ts

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

from crawlee._utils.docs import docs_group

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from datetime import datetime, timedelta

    from playwright.async_api import Page

    from crawlee.browsers._types import BrowserType
    from crawlee.proxy_configuration import ProxyInfo


@docs_group('Browser management')
class BrowserController(ABC):
    """An abstract base class for managing browser instance and their pages."""

    AUTOMATION_LIBRARY: str | None = None
    """The name of the automation library that the controller is using."""

    @property
    @abstractmethod
    def pages(self) -> Sequence[Page]:
        """Return the list of opened pages."""

    @property
    @abstractmethod
    def total_opened_pages(self) -> int:
        """Return the total number of pages opened since the browser was launched."""

    @property
    @abstractmethod
    def pages_count(self) -> int:
        """Return the number of currently open pages."""

    @property
    @abstractmethod
    def last_page_opened_at(self) -> datetime:
        """Return the time when the last page was opened."""

    @property
    @abstractmethod
    def idle_time(self) -> timedelta:
        """Return the idle time of the browser controller."""

    @property
    @abstractmethod
    def has_free_capacity(self) -> bool:
        """Return if the browser has free capacity to open a new page."""

    def _has_capacity_for_pending_pages(self, pending_pages: int) -> bool:
        """Check pool reservations that may not have entered the controller yet."""
        # The exact limit is unknown for custom controllers. Don't overbook a free slot.
        return not pending_pages and self.has_free_capacity

    @property
    def is_opening_pages(self) -> bool:
        """Return if the browser has any `new_page` calls currently in flight."""
        return False

    @property
    @abstractmethod
    def is_browser_connected(self) -> bool:
        """Return if the browser is closed."""

    @property
    @abstractmethod
    def browser_type(self) -> BrowserType:
        """Return the type of the browser."""

    @abstractmethod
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
            BrowserLaunchError: If the browser starts with its first page and fails to launch.
        """

    @abstractmethod
    async def close(self, *, force: bool = False) -> None:
        """Close the browser.

        Args:
            force: Whether to force close all open pages before closing the browser.

        Raises:
            ValueError: If there are still open pages when trying to close the browser.
        """

    def register_page_closed(self, page: Page) -> None:  # noqa: B027
        """Stop tracking the page as open.

        Implementations must call it from the page's `close` event. The `BrowserPool` also calls it when closing the
        page never finishes, in which case that event never arrives, so it can be called more than once for the same
        page.

        Args:
            page: The page that is no longer open.
        """
