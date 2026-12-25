from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from crawlee._types import PageSnapshot
from crawlee._utils.docs import docs_group

from ._playwright_pre_nav_crawling_context import PlaywrightPreNavCrawlingContext

if TYPE_CHECKING:
    from collections.abc import Callable

    from playwright.async_api import Download, Response


@dataclass(frozen=True)
@docs_group('Crawling contexts')
class PlaywrightPostNavCrawlingContext(PlaywrightPreNavCrawlingContext):
    """The post navigation crawling context used by the `PlaywrightCrawler`.

    It provides access to the `Page` and `Response` objects, after the navigation to the URL is performed.
    """

    response: Response
    """The Playwright `Response` object containing the response details for the current URL."""

    list_downloads: Callable[[], list[Download]]
    """A function to get the Playwright `Download` objects of the files that the page started to download, during the
    navigation or later. Save them before the request handler finishes, since they may be deleted after that."""

    async def get_snapshot(self) -> PageSnapshot:
        """Get snapshot of crawled page."""
        html = None
        screenshot = None

        try:
            html = await self.page.content()
        except Exception:
            self.log.exception('Failed to get html snapshot for %s.', self.request.url)

        try:
            screenshot = await self.page.screenshot(full_page=True, type='jpeg')
        except Exception:
            self.log.exception('Failed to get page screenshot for %s.', self.request.url)

        return PageSnapshot(html=html, screenshot=screenshot)
