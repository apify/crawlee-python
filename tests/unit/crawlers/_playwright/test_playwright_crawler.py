from __future__ import annotations

import logging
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
from crawlee.crawlers._playwright._playwright_http_client import PlaywrightHttpClient
from crawlee.http_clients import ImpitHttpClient
from crawlee.proxy_configuration import ProxyConfiguration
from crawlee.sessions import SessionPool

if TYPE_CHECKING:
    from collections.abc import Callable

    from crawlee.crawlers import PlaywrightCrawlingContext


class _ConfigToSuperCrawler(PlaywrightCrawler):
    def __init__(self, **kwargs: Any) -> None:
        configuration = service_locator.get_configuration().model_copy(update={'headless': False})
        super().__init__(configuration=configuration, **kwargs)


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
        pytest.param(lambda: PlaywrightCrawler(configuration=Configuration(headless=False)), id='passed-to-crawler'),
        pytest.param(_ConfigToSuperCrawler, id='passed-to-super-init'),
    ],
)
def test_default_pool_uses_crawler_config(create_crawler: Callable[[], PlaywrightCrawler]) -> None:
    """The browser pool a crawler creates takes the browser options from the crawler's configuration."""
    service_locator.set_configuration(Configuration(headless=True))

    crawler = create_crawler()

    [plugin] = crawler._browser_pool.plugins
    assert plugin.browser_launch_options['headless'] is False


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


@pytest.mark.parametrize(
    ('browser_new_context_options', 'expected_options'),
    [
        pytest.param(None, {'ignore_https_errors': True}, id='without-options'),
        pytest.param(
            {'locale': 'cs-CZ', 'ignore_https_errors': False},
            {'locale': 'cs-CZ', 'ignore_https_errors': True},
            id='with-options',
        ),
    ],
)
def test_ignore_tls_errors_sets_context_option(
    browser_new_context_options: dict[str, Any] | None, expected_options: dict[str, Any]
) -> None:
    """Test that `ignore_tls_errors` makes the default browser pool ignore HTTPS errors, keeping the other options."""
    crawler = PlaywrightCrawler(ignore_tls_errors=True, browser_new_context_options=browser_new_context_options)

    [plugin] = crawler._browser_pool.plugins
    assert {key: plugin.browser_new_context_options[key] for key in expected_options} == expected_options


def test_ignore_tls_errors_default_verifies() -> None:
    """Test that the default browser pool doesn't ignore HTTPS errors without `ignore_tls_errors`."""
    crawler = PlaywrightCrawler()

    [plugin] = crawler._browser_pool.plugins
    assert 'ignore_https_errors' not in plugin.browser_new_context_options


@pytest.mark.parametrize(
    ('plugin_options', 'expected_warnings'),
    [
        pytest.param({}, 1, id='pages-verify'),
        pytest.param({'browser_new_context_options': {'ignore_https_errors': True}}, 0, id='context-options-ignore'),
        pytest.param({'browser_launch_options': {'ignore_https_errors': True}}, 0, id='launch-options-ignore'),
        pytest.param(
            {'browser_launch_options': {'ignore_https_errors': True}, 'use_incognito_pages': True},
            1,
            id='launch-options-with-incognito-pages',
        ),
        pytest.param(
            {
                'browser_launch_options': {'ignore_https_errors': True},
                'browser_new_context_options': {'ignore_https_errors': False},
            },
            1,
            id='context-options-verify-over-launch-options',
        ),
    ],
)
def test_ignore_tls_errors_with_browser_pool(
    caplog: pytest.LogCaptureFixture, plugin_options: dict[str, Any], expected_warnings: int
) -> None:
    """Test that `ignore_tls_errors` reaches the HTTP client with a browser pool, whose pages keep their own setting."""
    plugin = PlaywrightBrowserPlugin(**plugin_options)

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        crawler = PlaywrightCrawler(browser_pool=BrowserPool(plugins=[plugin]), ignore_tls_errors=True)

    assert isinstance(crawler._http_client, PlaywrightHttpClient)
    assert crawler._http_client._ignore_tls_errors is True
    warnings = [record for record in caplog.records if '`ignore_tls_errors` option does not apply' in record.message]
    assert len(warnings) == expected_warnings


def test_ignore_tls_errors_warns_when_one_plugin_verifies(caplog: pytest.LogCaptureFixture) -> None:
    """Test that the warning is logged once for a browser pool in which only some plugins ignore HTTPS errors."""
    plugins = [
        PlaywrightBrowserPlugin(browser_new_context_options={'ignore_https_errors': True}),
        PlaywrightBrowserPlugin(),
    ]

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        PlaywrightCrawler(browser_pool=BrowserPool(plugins=plugins), ignore_tls_errors=True)

    warnings = [record for record in caplog.records if '`ignore_tls_errors` option does not apply' in record.message]
    assert len(warnings) == 1
