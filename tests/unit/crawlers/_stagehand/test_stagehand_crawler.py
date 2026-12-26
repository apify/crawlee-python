from __future__ import annotations

import sys
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, patch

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
from crawlee.crawlers._playwright._playwright_http_client import PlaywrightHttpClient

if TYPE_CHECKING:
    from collections.abc import Callable


class _ConfigToSuperCrawler(StagehandCrawler):
    def __init__(self, **kwargs: Any) -> None:
        configuration = service_locator.get_configuration().model_copy(update={'headless': False})
        super().__init__(configuration=configuration, **kwargs)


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
        pytest.param(lambda: StagehandCrawler(configuration=Configuration(headless=False)), id='passed-to-crawler'),
        pytest.param(_ConfigToSuperCrawler, id='passed-to-super-init'),
    ],
)
def test_default_pool_uses_crawler_config(create_crawler: Callable[[], StagehandCrawler]) -> None:
    """The browser pool a crawler creates takes the browser options from the crawler's configuration."""
    service_locator.set_configuration(Configuration(headless=True))

    crawler = create_crawler()

    [plugin] = crawler._browser_pool.plugins
    assert plugin.browser_launch_options['headless'] is False


@pytest.mark.parametrize(
    ('crawler_options', 'expected_ignore_https_errors'),
    [
        pytest.param({}, None, id='default'),
        pytest.param({'ignore_tls_errors': True}, True, id='ignored'),
        pytest.param(
            {'ignore_tls_errors': True, 'browser_launch_options': {'ignore_https_errors': False}},
            True,
            id='ignored-over-launch-options',
        ),
    ],
)
def test_ignore_tls_errors_sets_launch_option(
    crawler_options: dict[str, Any], *, expected_ignore_https_errors: bool | None
) -> None:
    """`ignore_tls_errors` sets `ignore_https_errors` in the launch options that start the Stagehand session."""
    crawler = StagehandCrawler(**crawler_options)

    [plugin] = crawler._browser_pool.plugins
    assert plugin.browser_launch_options.get('ignore_https_errors') is expected_ignore_https_errors


def test_ignore_tls_errors_with_browser_pool() -> None:
    """`ignore_tls_errors` reaches the HTTP client with a browser pool, whose launch options stay as they are."""
    plugin = StagehandBrowserPlugin()

    crawler = StagehandCrawler(browser_pool=BrowserPool(plugins=[plugin]), ignore_tls_errors=True)

    assert isinstance(crawler._http_client, PlaywrightHttpClient)
    assert crawler._http_client._ignore_tls_errors is True
    assert 'ignore_https_errors' not in plugin.browser_launch_options


@pytest.mark.parametrize(
    'create_crawler_options',
    [
        pytest.param(lambda: {'stagehand_options': StagehandOptions(env='BROWSERBASE')}, id='stagehand-options'),
        pytest.param(
            lambda: {
                'browser_pool': BrowserPool(
                    plugins=[StagehandBrowserPlugin(stagehand_options=StagehandOptions(env='BROWSERBASE'))]
                )
            },
            id='browser-pool',
        ),
    ],
)
def test_ignore_tls_errors_with_browserbase_raises(create_crawler_options: Callable[[], dict[str, Any]]) -> None:
    """`ignore_tls_errors` is rejected with Browserbase, where the launch options that carry it don't apply."""
    crawler_options = create_crawler_options()

    with pytest.raises(ValueError, match='ignore_tls_errors'):
        StagehandCrawler(ignore_tls_errors=True, **crawler_options)

    StagehandCrawler(**crawler_options)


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
