from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from crawlee._types import BasicCrawlingContext, PageSnapshot
from crawlee._utils.docs import docs_group

if TYPE_CHECKING:
    import logging

    from playwright.async_api import Page

    from ._types import BlockRequestsFunction, GotoOptions


async def get_playwright_page_snapshot(page: Page, request_url: str, log: logging.Logger) -> PageSnapshot:
    """Capture HTML and JPEG screenshot from a Playwright page."""
    html = None
    screenshot = None

    try:
        html = await page.content()
    except Exception:
        log.exception('Failed to get html snapshot for %s.', request_url)

    try:
        screenshot = await page.screenshot(full_page=True, type='jpeg')
    except Exception:
        log.exception('Failed to get page screenshot for %s.', request_url)

    return PageSnapshot(html=html, screenshot=screenshot)


@dataclass(frozen=True)
@docs_group('Crawling contexts')
class PlaywrightPreNavCrawlingContext(BasicCrawlingContext):
    """The pre navigation crawling context used by the `PlaywrightCrawler`.

    It provides access to the `Page` object, before the navigation to the URL is performed.
    """

    page: Page
    """The Playwright `Page` object for the current page."""

    block_requests: BlockRequestsFunction
    """Blocks network requests matching specified URL patterns."""

    goto_options: GotoOptions
    """Additional options to pass to Playwright's `Page.goto()` method. The `timeout` option is not supported."""

    async def get_snapshot(self) -> PageSnapshot:
        """Get snapshot of crawled page."""
        return await get_playwright_page_snapshot(self.page, self.request.url, self.log)
