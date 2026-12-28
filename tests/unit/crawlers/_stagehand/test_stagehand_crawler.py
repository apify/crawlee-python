from __future__ import annotations

import sys
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, Mock, patch

import pytest

from crawlee import service_locator
from crawlee.browsers import (
    BrowserPool,
    PlaywrightBrowserPlugin,
    StagehandBrowserPlugin,
    StagehandOptions,
)
from crawlee.configuration import Configuration
from crawlee.crawlers import (
    StagehandCrawler,
)

if TYPE_CHECKING:
    from collections.abc import Callable


class _ConfigToSuperCrawler(StagehandCrawler):
    def __init__(self, **kwargs: Any) -> None:
        configuration = service_locator.get_configuration().model_copy(update={'headless': False})
        super().__init__(configuration=configuration, **kwargs)


@pytest.fixture
def session_start(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    """Replace the start of a Stagehand session with one that fails."""
    playwright = Mock()
    playwright.chromium.executable_path = '/playwright/chrome'
    context_manager = AsyncMock()
    context_manager.__aenter__.return_value = playwright
    stagehand_client = AsyncMock()
    stagehand_client.sessions.start.side_effect = ConnectionError('session failed')
    module = 'crawlee.browsers._stagehand_browser_plugin'
    monkeypatch.setattr(f'{module}.async_playwright', Mock(return_value=context_manager))
    monkeypatch.setattr(f'{module}.AsyncStagehand', Mock(return_value=stagehand_client))
    return stagehand_client.sessions.start


def test_init_raises_with_browser_pool_and_params() -> None:
    pool = BrowserPool(plugins=[StagehandBrowserPlugin()])

    with pytest.raises(ValueError, match=r'Cannot specify'):
        StagehandCrawler(browser_pool=pool, stagehand_options=StagehandOptions())

    with pytest.raises(ValueError, match=r'Cannot specify'):
        StagehandCrawler(browser_pool=pool, headless=True)

    with pytest.raises(ValueError, match=r'Cannot specify'):
        StagehandCrawler(browser_pool=pool, browser_launch_options={'headless': True})


def test_init_raises_with_mixed_plugins_in_browser_pool() -> None:
    pool = BrowserPool(plugins=[StagehandBrowserPlugin(), PlaywrightBrowserPlugin()])

    with pytest.raises(ValueError, match=r'All BrowserPool plugins must be StagehandBrowserPlugin instances'):
        StagehandCrawler(browser_pool=pool)


def test_init_with_valid_browser_pool() -> None:
    pool = BrowserPool(plugins=[StagehandBrowserPlugin()])
    StagehandCrawler(browser_pool=pool)


@pytest.mark.parametrize(
    'create_crawler',
    [
        pytest.param(
            lambda **kwargs: StagehandCrawler(configuration=Configuration(headless=False), **kwargs),
            id='passed-to-crawler',
        ),
        pytest.param(_ConfigToSuperCrawler, id='passed-to-super-init'),
    ],
)
async def test_default_pool_uses_crawler_config(
    create_crawler: Callable[..., StagehandCrawler], session_start: AsyncMock
) -> None:
    """The browser pool a crawler creates takes the browser options from the crawler's configuration."""
    service_locator.set_configuration(Configuration(headless=True))
    crawler = create_crawler(max_request_retries=0)

    await crawler.run(['https://a.placeholder.com'])

    session_start.assert_awaited_once()
    assert session_start.call_args.kwargs['browser']['launch_options']['headless'] is False


async def test_passed_pool_uses_crawler_config(session_start: AsyncMock) -> None:
    """A browser pool entered outside the crawler launches its browsers with the crawler's configuration."""
    service_locator.set_configuration(Configuration(headless=True, default_browser_path='/global/chrome'))

    async with BrowserPool([StagehandBrowserPlugin()]) as browser_pool:
        crawler = StagehandCrawler(
            browser_pool=browser_pool, configuration=Configuration(headless=False), max_request_retries=0
        )
        await crawler.run(['https://a.placeholder.com'])

    session_start.assert_awaited_once()
    launch_options = session_start.call_args.kwargs['browser']['launch_options']
    assert launch_options['headless'] is False
    # The crawler's configuration has no browser path, so the browser is the Chromium of Playwright.
    assert launch_options['executable_path'] == '/playwright/chrome'


async def test_run_needs_entered_browser_pool() -> None:
    """A browser pool passed to the crawler has to be entered before the crawler runs."""
    crawler = StagehandCrawler(browser_pool=BrowserPool(plugins=[StagehandBrowserPlugin()]))

    with pytest.raises(RuntimeError, match='BrowserPool passed to the crawler is not active'):
        await crawler.run(['https://a.placeholder.com'])


async def test_owns_default_browser_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    """The crawler enters and exits the browser pool it builds itself."""
    pool_enter = AsyncMock()
    pool_exit = AsyncMock()
    monkeypatch.setattr(BrowserPool, '__aenter__', pool_enter)
    monkeypatch.setattr(BrowserPool, '__aexit__', pool_exit)
    crawler = StagehandCrawler()

    await crawler.run()

    pool_enter.assert_awaited_once()
    pool_exit.assert_awaited_once()


def test_forwards_save_response_cookies() -> None:
    """`save_response_cookies` reaches the `PlaywrightCrawler` that saves the cookies of the page."""
    crawler = StagehandCrawler(save_response_cookies=False)

    assert crawler._save_response_cookies is False


def test_import_error_handled() -> None:
    blocked = {
        mod_name: None for mod_name in sys.modules if mod_name == 'stagehand' or mod_name.startswith('stagehand.')
    }
    with patch.dict('sys.modules', blocked):
        for mod_name in list(sys.modules):
            if mod_name.startswith(('crawlee.crawlers._stagehand', 'crawlee.browsers._stagehand_browser_plugin')):
                sys.modules.pop(mod_name, None)
        with pytest.raises(ImportError):
            from crawlee.crawlers._stagehand import StagehandCrawler  # noqa: F401 PLC0415
