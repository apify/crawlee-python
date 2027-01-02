from __future__ import annotations

import sys
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from unittest import mock

import pytest

from crawlee import (
    service_locator,
)
from crawlee.autoscaling import ConcurrencySystem
from crawlee.browsers import BrowserPool, PlaywrightBrowserPlugin
from crawlee.configuration import Configuration
from crawlee.crawlers import (
    BasicCrawler,
    PlaywrightCrawler,
)
from crawlee.http_clients import ImpitHttpClient
from crawlee.proxy_configuration import ProxyConfiguration
from crawlee.sessions import SessionPool

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from crawlee.crawlers import PlaywrightCrawlingContext


class _ConfigToSuperCrawler(PlaywrightCrawler):
    def __init__(self, **kwargs: Any) -> None:
        configuration = service_locator.get_configuration().model_copy(update={'headless': False})
        super().__init__(configuration=configuration, **kwargs)


@pytest.fixture
def browser_launch(monkeypatch: pytest.MonkeyPatch) -> mock.AsyncMock:
    """Replace the launch of Chromium with one that fails, so that every page needs a launch of its own."""
    launch = mock.AsyncMock(side_effect=ConnectionError('launch failed'))
    playwright = mock.Mock()
    playwright.chromium.name = 'chromium'
    playwright.chromium.launch = launch
    playwright.chromium.launch_persistent_context = launch
    context_manager = mock.AsyncMock()
    context_manager.__aenter__.return_value = playwright
    monkeypatch.setattr(
        'crawlee.browsers._playwright_browser_plugin.async_playwright', mock.Mock(return_value=context_manager)
    )
    return launch


async def test_passing_configuration() -> None:
    """Check that the configuration is allowed to be passed to the Playwrightcrawler."""
    service_locator.set_configuration(Configuration(log_level='INFO'))
    configuration = Configuration(log_level='WARNING')

    crawler = PlaywrightCrawler(configuration=configuration)

    assert service_locator.get_configuration().log_level == 'INFO'
    assert crawler._service_locator.get_configuration().log_level == 'WARNING'


@pytest.mark.parametrize(
    'create_crawler',
    [
        pytest.param(
            lambda **kwargs: PlaywrightCrawler(configuration=Configuration(headless=False), **kwargs),
            id='passed-to-crawler',
        ),
        pytest.param(_ConfigToSuperCrawler, id='passed-to-super-init'),
    ],
)
async def test_default_pool_uses_crawler_config(
    create_crawler: Callable[..., PlaywrightCrawler], browser_launch: mock.AsyncMock
) -> None:
    """The browser pool a crawler creates takes the browser options from the crawler's configuration."""
    service_locator.set_configuration(Configuration(headless=True))
    crawler = create_crawler(max_request_retries=0)

    await crawler.run(['https://a.placeholder.com'])

    browser_launch.assert_awaited_once()
    assert browser_launch.call_args.kwargs['headless'] is False


@pytest.mark.parametrize(
    'use_incognito_pages',
    [
        pytest.param(True, id='incognito-pages'),
        pytest.param(False, id='persistent-context'),
    ],
)
async def test_passed_pool_uses_crawler_config(
    browser_launch: mock.AsyncMock, tmp_path: Path, *, use_incognito_pages: bool
) -> None:
    """Crawlers sharing a browser pool created outside them launch its browsers with their own configurations."""
    service_locator.set_configuration(Configuration(default_browser_path='/global/chrome'))

    plugin = PlaywrightBrowserPlugin(user_data_dir=tmp_path, use_incognito_pages=use_incognito_pages)

    async with BrowserPool([plugin]) as browser_pool:
        for name in ('a', 'b'):
            crawler = PlaywrightCrawler(
                browser_pool=browser_pool,
                configuration=Configuration(default_browser_path=f'/{name}/chrome'),
                max_request_retries=0,
            )
            await crawler.run([f'https://{name}.placeholder.com'])

    executable_paths = [call.kwargs['executable_path'] for call in browser_launch.await_args_list]
    assert executable_paths == ['/a/chrome', '/b/chrome']


async def test_accepts_concurrency_system() -> None:
    """A supplied concurrency system is used as is, since the lower default concurrency applies only without one."""
    concurrency_system = ConcurrencySystem()
    crawler = PlaywrightCrawler(concurrency_system=concurrency_system)

    assert crawler.concurrency_system is concurrency_system


def test_lock_time_counts_navigation() -> None:
    """Test that the expected processing time adds the navigation timeout to the longest request handler timeout."""
    crawler = PlaywrightCrawler(navigation_timeout=timedelta(minutes=1))

    @crawler.router.handler('SLOW', request_handler_timeout=timedelta(minutes=3))
    async def slow_handler(_context: PlaywrightCrawlingContext) -> None:
        pass

    assert crawler._get_expected_processing_time() == timedelta(minutes=5)


async def test_run_needs_entered_browser_pool() -> None:
    """A browser pool passed to the crawler has to be entered before the crawler runs."""
    crawler = PlaywrightCrawler(browser_pool=BrowserPool())

    with pytest.raises(RuntimeError, match='BrowserPool passed to the crawler is not active'):
        await crawler.run(['https://a.placeholder.com'])


def test_unsupported_browser_type_takes_no_id() -> None:
    """A crawler with a browser type its default fingerprint generator doesn't support doesn't use up a crawler id."""
    first_crawler = BasicCrawler()

    with pytest.raises(ValueError, match='Unsupported browser type'):
        PlaywrightCrawler(browser_type='edge')  # ty: ignore[invalid-argument-type]

    second_crawler = BasicCrawler()
    assert int(second_crawler._id) == int(first_crawler._id) + 1


def test_import_error_handled() -> None:
    blocked = {
        mod_name: None for mod_name in sys.modules if mod_name == 'playwright' or mod_name.startswith('playwright.')
    }
    with mock.patch.dict('sys.modules', blocked):
        for mod_name in list(sys.modules):
            if mod_name.startswith('crawlee.crawlers._playwright'):
                sys.modules.pop(mod_name, None)
        with pytest.raises(ImportError):
            from crawlee.crawlers._playwright import PlaywrightCrawler  # noqa: F401 PLC0415


async def test_robots_txt_fetched_through_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    """The robots.txt file is fetched through the configured proxy."""
    proxy_url = 'http://proxy.placeholder.com:8000'
    response = mock.MagicMock(status_code=200, read=mock.AsyncMock(return_value=b'User-agent: *\nDisallow: /private'))
    send_request = mock.AsyncMock(return_value=response)
    monkeypatch.setattr(ImpitHttpClient, 'send_request', send_request)
    crawler = PlaywrightCrawler(
        proxy_configuration=ProxyConfiguration(proxy_urls=[proxy_url]),
        respect_robots_txt_file=True,
    )

    assert await crawler._is_allowed_based_on_robots_txt_file('https://site.placeholder.com/private') is False

    send_request.assert_awaited_once()
    assert send_request.call_args.args == ('https://site.placeholder.com/robots.txt',)
    assert send_request.call_args.kwargs['proxy_info'].url == proxy_url


def test_robots_txt_http_client_is_cleaned_up_with_crawler() -> None:
    """The HTTP client that replaces `PlaywrightHttpClient` for robots.txt is managed by the crawler."""
    crawler = PlaywrightCrawler(respect_robots_txt_file=True)

    assert isinstance(crawler._robots_txt_http_client, ImpitHttpClient)
    assert crawler._robots_txt_http_client in crawler._owned_collaborators


def test_robots_txt_http_client_sized_to_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    """The HTTP client for robots.txt keeps as many clients as the session pool keeps sessions."""
    http_client_class = mock.Mock(wraps=ImpitHttpClient)
    monkeypatch.setattr(sys.modules[PlaywrightCrawler.__module__], 'ImpitHttpClient', http_client_class)

    PlaywrightCrawler(session_pool=SessionPool(max_pool_size=5), respect_robots_txt_file=True)

    http_client_class.assert_called_once_with(client_cache_size=5)


def test_robots_txt_uses_custom_http_client() -> None:
    """A custom HTTP client of the crawler also fetches robots.txt."""
    http_client = ImpitHttpClient()
    crawler = PlaywrightCrawler(http_client=http_client, respect_robots_txt_file=True)

    assert crawler._robots_txt_http_client is http_client
    assert http_client not in crawler._owned_collaborators


def test_explicit_id_is_free_when_browser_pool_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """A crawler whose default browser pool fails to build doesn't keep its ID taken."""
    with monkeypatch.context() as patch_context:
        patch_context.setattr(BrowserPool, 'with_default_plugin', mock.Mock(side_effect=ValueError('pool failed')))

        with pytest.raises(ValueError, match='pool failed'):
            PlaywrightCrawler(id='pw')

    BasicCrawler(id='pw')
