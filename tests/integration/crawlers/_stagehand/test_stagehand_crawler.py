from __future__ import annotations

from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
from playwright.async_api import Page, async_playwright
from stagehand import AsyncSession, AsyncStagehand

from crawlee.browsers import (
    StagehandPage,
)
from crawlee.crawlers import (
    PlaywrightCrawlingContext,
    StagehandCrawler,
    StagehandCrawlingContext,
    StagehandPostNavCrawlingContext,
    StagehandPreNavCrawlingContext,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from yarl import URL


_PLUGIN_MODULE = 'crawlee.browsers._stagehand_browser_plugin'


@pytest.fixture
def stagehand_session_mock() -> MagicMock:
    session = MagicMock(spec=AsyncSession)
    session.data = MagicMock()
    session.data.cdp_url = 'ws://fake-cdp'
    session.end = AsyncMock()
    return session


@pytest.fixture
async def patched_stagehand_client(stagehand_session_mock: MagicMock) -> AsyncGenerator[MagicMock, None]:
    """Mocked Stagehand client, whose session is served by a real Playwright browser."""
    stagehand_client = MagicMock(spec=AsyncStagehand)
    stagehand_client.sessions.start = AsyncMock(return_value=stagehand_session_mock)
    stagehand_client.__aenter__ = AsyncMock(return_value=stagehand_client)
    stagehand_client.__aexit__ = AsyncMock()

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        # Stagehand's CDP always provides a pre-existing context; simulate it.
        await browser.new_context()

        mock_playwright_cm = AsyncMock()
        mock_playwright_cm.__aenter__ = AsyncMock(return_value=playwright)
        mock_playwright_cm.__aexit__ = AsyncMock()

        with (
            patch(f'{_PLUGIN_MODULE}.AsyncStagehand', return_value=stagehand_client),
            patch(f'{_PLUGIN_MODULE}.async_playwright', return_value=mock_playwright_cm),
            patch.object(playwright.chromium, 'connect_over_cdp', AsyncMock(return_value=browser)),
        ):
            yield stagehand_client


@pytest.fixture
def patched_crawler(patched_stagehand_client: MagicMock) -> StagehandCrawler:  # noqa: ARG001
    """StagehandCrawler with real Playwright but Stagehand session mocked."""
    return StagehandCrawler()


async def test_context_type(patched_crawler: StagehandCrawler, server_url: URL) -> None:
    handler_mock = AsyncMock()
    pre_navigation_hook_mock = AsyncMock()
    post_navigation_hook_mock = AsyncMock()
    patched_crawler.pre_navigation_hook(pre_navigation_hook_mock)
    patched_crawler.post_navigation_hook(post_navigation_hook_mock)
    patched_crawler.router.default_handler(handler_mock)

    await patched_crawler.run([str(server_url)])

    context = handler_mock.call_args[0][0]
    assert isinstance(context, StagehandCrawlingContext)
    assert isinstance(context, PlaywrightCrawlingContext)
    assert isinstance(context.page, StagehandPage)


async def test_pre_navigation_hook(patched_crawler: StagehandCrawler, server_url: URL) -> None:
    pre_nav_hook_mock = AsyncMock()
    patched_crawler.pre_navigation_hook(pre_nav_hook_mock)
    patched_crawler.router.default_handler(AsyncMock())

    await patched_crawler.run([str(server_url)])

    pre_nav_hook_mock.assert_called_once()
    context = pre_nav_hook_mock.call_args[0][0]
    assert isinstance(context, StagehandPreNavCrawlingContext)
    assert isinstance(context.page, StagehandPage)


async def test_post_navigation_hook(patched_crawler: StagehandCrawler, server_url: URL) -> None:
    post_nav_hook_mock = AsyncMock()
    patched_crawler.post_navigation_hook(post_nav_hook_mock)
    patched_crawler.router.default_handler(AsyncMock())

    await patched_crawler.run([str(server_url)])

    post_nav_hook_mock.assert_called_once()
    context = post_nav_hook_mock.call_args[0][0]
    assert isinstance(context, StagehandPostNavCrawlingContext)
    assert isinstance(context.page, StagehandPage)


async def test_stagehand_page_ai_methods_delegate_to_session(
    patched_crawler: StagehandCrawler,
    stagehand_session_mock: MagicMock,
    server_url: URL,
) -> None:
    page_session_check_mock = AsyncMock()

    @patched_crawler.router.default_handler
    async def handler(context: StagehandCrawlingContext) -> None:
        await context.page.act(input='click button')
        await context.page.extract(instruction='get title')
        await context.page.observe(instruction='find links')
        await context.page.execute(agent_config={}, execute_options={'instruction': 'run script'})
        await page_session_check_mock(context.page.stagehand_session)

    await patched_crawler.run([str(server_url)])

    # Check that `context.page.stagehand_session` is correct Stagehand session created
    # by the controller and passed to the page.
    page_session_check_mock.assert_awaited_once_with(stagehand_session_mock)

    for method_name, argument in (
        ('act', 'input'),
        ('extract', 'instruction'),
        ('observe', 'instruction'),
        ('execute', 'execute_options'),
    ):
        method_mock = getattr(stagehand_session_mock, method_name)
        method_mock.assert_awaited_once()

        assert isinstance(method_mock.call_args.kwargs['page'], Page)

        assert argument in method_mock.call_args.kwargs


async def test_ignore_tls_errors(patched_stagehand_client: MagicMock, server_url: URL, https_server_url: URL) -> None:
    """`ignore_tls_errors` reaches the Stagehand launch options and `context.send_request`."""
    crawler = StagehandCrawler(ignore_tls_errors=True, max_request_retries=0)
    handler_call = Mock()

    @crawler.router.default_handler
    async def handler(context: StagehandCrawlingContext) -> None:
        response = await context.send_request(str(https_server_url))
        handler_call(status_code=response.status_code)

    stats = await crawler.run([str(server_url)])

    assert stats.requests_failed == 0
    handler_call.assert_called_once_with(status_code=200)
    session_start_params = patched_stagehand_client.sessions.start.await_args.kwargs
    assert session_start_params['browser']['launch_options']['ignore_https_errors'] is True
