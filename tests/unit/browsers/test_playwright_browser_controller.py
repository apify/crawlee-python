from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
from playwright.async_api import BrowserContext, Page

from crawlee._types import HttpHeaders
from crawlee.browsers import PlaywrightBrowserController, PlaywrightPersistentBrowser
from crawlee.fingerprint_suite import HeaderGenerator


async def test_memory_leak_on_concurrent_context_creation() -> None:
    """Test that only one browser context is created when multiple pages are opened concurrently."""

    # Prepare mocked browser with relevant methods and attributes
    mocked_browser = AsyncMock()
    mocked_context_launcher = AsyncMock()
    mocked_context = AsyncMock(spec=BrowserContext)

    mocked_context_launcher.return_value = mocked_context
    mocked_context.new_page.return_value = AsyncMock(spec=Page)

    async def delayed_launch_persistent_context(*args: Any, **kwargs: Any) -> Any:
        """Ensure that both calls to create context overlap in time."""
        await asyncio.sleep(5)  # Simulate delay in creation to make sure race condition happens
        return await mocked_context_launcher(*args, **kwargs)

    mocked_browser.launch_persistent_context = delayed_launch_persistent_context

    # Create minimal instance of PlaywrightBrowserController with mocked browser
    controller = PlaywrightBrowserController(
        PlaywrightPersistentBrowser(mocked_browser, None, {}), header_generator=None, fingerprint_generator=None
    )

    # Both calls will try to create browser context at the same time, but only one context should be created.
    await asyncio.gather(controller.new_page(), controller.new_page())

    assert mocked_context_launcher.call_count == 1


def _mocked_browser() -> AsyncMock:
    """Return a mocked Chromium browser whose `new_context` creates a context able to open a page."""
    browser = AsyncMock()
    browser.contexts = []
    browser.browser_type.name = 'chromium'
    context = AsyncMock(spec=BrowserContext)
    context.new_page.return_value = AsyncMock(spec=Page)
    browser.new_context.return_value = context
    return browser


async def test_context_user_agent_follows_generated_header() -> None:
    """Without a fingerprint, the context gets the generated desktop `User-Agent` header as its user agent."""
    header_generator = Mock(spec=HeaderGenerator)
    header_generator.get_specific_headers.return_value = HttpHeaders({'User-Agent': 'Generated/1.0'})
    browser = _mocked_browser()
    controller = PlaywrightBrowserController(browser, header_generator=header_generator)

    await controller.new_page()

    assert browser.new_context.call_args.kwargs['user_agent'] == 'Generated/1.0'
    assert header_generator.get_specific_headers.call_args.kwargs['device'] == 'desktop'


@pytest.mark.parametrize(
    ('context_options', 'expected_user_agent'),
    [
        pytest.param({'user_agent': 'Mine/1.0'}, 'Mine/1.0', id='explicit-user-agent'),
        pytest.param({'extra_http_headers': {'user-agent': 'Header/1.0'}}, 'Header/1.0', id='lowercase-header'),
    ],
)
async def test_context_user_agent_respects_context_options(
    context_options: dict[str, Any], expected_user_agent: str
) -> None:
    """A `user_agent` or `User-Agent` header passed in `browser_new_context_options` wins over the generated one."""
    browser = _mocked_browser()
    controller = PlaywrightBrowserController(browser)

    await controller.new_page(browser_new_context_options=context_options)

    assert browser.new_context.call_args.kwargs['user_agent'] == expected_user_agent


async def test_persistent_context_keeps_launch_user_agent() -> None:
    """A `user_agent` in the launch options of a persistent browser is not replaced by the generated one."""
    mocked_browser_type = AsyncMock()
    mocked_browser_type.name = 'chromium'
    context = AsyncMock(spec=BrowserContext)
    context.new_page.return_value = AsyncMock(spec=Page)
    mocked_browser_type.launch_persistent_context.return_value = context
    browser = PlaywrightPersistentBrowser(mocked_browser_type, None, {'user_agent': 'Launch/1.0'})
    controller = PlaywrightBrowserController(browser)

    await controller.new_page()

    assert mocked_browser_type.launch_persistent_context.call_args.kwargs['user_agent'] == 'Launch/1.0'
