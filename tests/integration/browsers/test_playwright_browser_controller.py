from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest
from playwright.async_api import Browser, Page, Playwright, async_playwright
from playwright.async_api import Error as PlaywrightError

from crawlee.browsers import PlaywrightBrowserController
from crawlee.fingerprint_suite import DefaultFingerprintGenerator

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from pathlib import Path

    from yarl import URL


@pytest.fixture
async def playwright() -> AsyncGenerator[Playwright, None]:
    async with async_playwright() as playwright:
        yield playwright


@pytest.fixture
async def browser(playwright: Playwright) -> AsyncGenerator[Browser, None]:
    browser = await playwright.chromium.launch()
    yield browser
    await browser.close()


@pytest.fixture
async def controller(browser: Browser) -> AsyncGenerator[PlaywrightBrowserController, None]:
    controller = PlaywrightBrowserController(browser, max_open_pages_per_browser=2)
    yield controller
    await controller.close()


async def test_initial_state(browser: Browser) -> None:
    controller = PlaywrightBrowserController(browser)

    # Test initial state
    assert controller.pages == []
    assert controller.pages_count == 0
    assert isinstance(controller.last_page_opened_at, datetime)
    assert controller.idle_time < timedelta(seconds=1)
    assert controller.has_free_capacity


@pytest.mark.run_alone
async def test_open_and_close_page(controller: PlaywrightBrowserController, server_url: URL) -> None:
    page = await controller.new_page()
    await page.goto(str(server_url))

    assert page in controller.pages
    assert controller.pages_count == 1
    assert controller.last_page_opened_at <= datetime.now(UTC)

    await page.close()

    assert page not in controller.pages
    assert controller.pages_count == 0


async def test_max_open_pages_limit(controller: PlaywrightBrowserController) -> None:
    page1 = await controller.new_page()
    assert controller.pages_count == 1

    page2 = await controller.new_page()
    assert controller.pages_count == 2

    with pytest.raises(ValueError, match=r'Cannot open more pages in this browser.'):
        await controller.new_page()

    assert controller.pages_count == 2

    await page1.close()
    assert controller.pages_count == 1

    page3 = await controller.new_page()
    assert controller.pages_count == 2

    await page2.close()
    await page3.close()

    assert controller.pages == []
    assert controller.pages_count == 0


async def test_idle_time(controller: PlaywrightBrowserController) -> None:
    idle_time_before = controller.idle_time
    await asyncio.sleep(1)  # Simulate waiting
    idle_time_after = controller.idle_time
    assert idle_time_after > idle_time_before


async def test_close_browser_with_open_pages(browser: Browser) -> None:
    controller = PlaywrightBrowserController(browser, max_open_pages_per_browser=2)
    _ = await controller.new_page()

    with pytest.raises(ValueError, match=r'Cannot close the browser while there are open pages.'):
        await controller.close()

    assert controller.pages_count == 1
    assert controller.is_browser_connected

    await controller.close(force=True)

    assert controller.pages_count == 0
    assert not controller.is_browser_connected


async def test_max_open_pages_limit_on_concurrent_creation(controller: PlaywrightBrowserController) -> None:
    pages = await asyncio.gather(controller.new_page(), controller.new_page())

    assert controller.pages_count == 2

    for page in pages:
        await page.close()


async def test_max_open_pages_limit_error_on_concurrent_creation(controller: PlaywrightBrowserController) -> None:
    """Test that max open pages limit is respected during concurrent page creation."""
    with pytest.raises(ValueError, match=r'Cannot open more pages in this browser.'):
        await asyncio.gather(controller.new_page(), controller.new_page(), controller.new_page())


async def test_fingerprint_context_with_closed_page(browser: Browser, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a page closed right after it opens doesn't break the next calls of a fingerprinted context."""
    # A call to a page that is already closed fails like this.
    closed_page_error = PlaywrightError('Target page, context or browser has been closed')
    monkeypatch.setattr(Page, 'emulate_media', AsyncMock(side_effect=closed_page_error))
    controller = PlaywrightBrowserController(browser, fingerprint_generator=DefaultFingerprintGenerator())

    try:
        page = await controller.new_page()
        await page.close()
        other_page = await controller.new_page()
        assert await other_page.evaluate("matchMedia('(prefers-color-scheme: dark)').matches")
    finally:
        await controller.close(force=True)


async def test_fingerprint_context_with_color_scheme_option(browser: Browser) -> None:
    """Test that a fingerprinted context uses the `color_scheme` passed in the context options."""
    controller = PlaywrightBrowserController(browser, fingerprint_generator=DefaultFingerprintGenerator())

    try:
        page = await controller.new_page(browser_new_context_options={'color_scheme': 'light'})
        assert not await page.evaluate("matchMedia('(prefers-color-scheme: dark)').matches")
    finally:
        await controller.close(force=True)


async def test_page_fetch_keeps_accept_header(controller: PlaywrightBrowserController, server_url: URL) -> None:
    """Test that the generated headers don't replace the `Accept` header of a request made by the page."""
    page = await controller.new_page()
    await page.goto(str(server_url))

    headers = await page.evaluate(
        "fetch('/headers', {headers: {Accept: 'application/json'}}).then((response) => response.json())"
    )
    await page.close()

    assert headers['accept'] == 'application/json'


async def test_browser_with_pre_existing_context(tmp_path: Path) -> None:
    """Test that using `Browser` with pre-existing active context reuses such context."""
    async with async_playwright() as pw:
        persistent_context = await pw.firefox.launch_persistent_context(
            user_data_dir=str(tmp_path),
            headless=True,
        )
        browser = persistent_context.browser
        assert browser

        controller = PlaywrightBrowserController(browser=browser)
        page_1 = await controller.new_page()
        page_2 = await controller.new_page()
        assert page_1.context == page_2.context == persistent_context
