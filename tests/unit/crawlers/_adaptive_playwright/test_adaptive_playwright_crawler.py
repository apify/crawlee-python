from __future__ import annotations

import logging
import sys
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from unittest.mock import create_autospec, patch

import pytest

from crawlee import service_locator
from crawlee.autoscaling import ConcurrencySystem
from crawlee.browsers import BrowserPool, PlaywrightBrowserPlugin
from crawlee.crawlers import AdaptivePlaywrightCrawler, AdaptivePlaywrightCrawlerStatisticState, BasicCrawler
from crawlee.crawlers._adaptive_playwright._adaptive_playwright_crawler import _NonPersistentStatistics
from crawlee.crawlers._adaptive_playwright._rendering_type_predictor import DefaultRenderingTypePredictor
from crawlee.crawlers._parsel._parsel_parser import ParselParser
from crawlee.events import Event, EventManager, EventPersistStateData
from crawlee.http_clients import ImpitHttpClient
from crawlee.proxy_configuration import ProxyConfiguration
from crawlee.sessions import SessionPool
from crawlee.statistics import Statistics
from crawlee.storage_backends import MemoryStorageBackend
from crawlee.storages import KeyValueStore

if TYPE_CHECKING:
    from collections.abc import Callable

    from crawlee.crawlers import AdaptivePlaywrightCrawlingContext


async def test_accepts_concurrency_system() -> None:
    """A supplied concurrency system is used as is, since the lower default concurrency applies only without one."""
    concurrency_system = ConcurrencySystem()
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(concurrency_system=concurrency_system)

    assert crawler.concurrency_system is concurrency_system


async def test_run_needs_entered_predictor() -> None:
    """A rendering type predictor passed to the crawler has to be entered before the crawler runs."""
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=DefaultRenderingTypePredictor()
    )

    with pytest.raises(RuntimeError, match='DefaultRenderingTypePredictor passed to the crawler is not active'):
        await crawler.run(['https://a.placeholder.com'])


async def test_run_needs_entered_browser_pool() -> None:
    """A browser pool passed to the Playwright sub crawler has to be entered before the crawler runs."""
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        playwright_crawler_specific_kwargs={'browser_pool': BrowserPool()}
    )

    with pytest.raises(RuntimeError, match='BrowserPool passed to the crawler is not active'):
        await crawler.run(['https://a.placeholder.com'])


async def test_run_needs_entered_static_http_client() -> None:
    """An HTTP client passed to the static sub crawler has to be entered before the crawler runs."""
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        static_crawler_specific_kwargs={'http_client': ImpitHttpClient()}
    )

    with pytest.raises(RuntimeError, match='ImpitHttpClient passed to the crawler is not active'):
        await crawler.run(['https://a.placeholder.com'])


@pytest.mark.parametrize(
    'factory',
    [
        pytest.param(AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser, id='beautifulsoup'),
        pytest.param(AdaptivePlaywrightCrawler.with_parsel_static_parser, id='parsel'),
    ],
)
def test_factory_passes_stats_as_is(factory: Callable[..., AdaptivePlaywrightCrawler]) -> None:
    """A factory method passes the given statistics to the crawler as they are."""
    statistics = Statistics(state_model=AdaptivePlaywrightCrawlerStatisticState)
    crawler = factory(statistics=statistics)

    assert crawler.statistics is statistics


@pytest.mark.parametrize(
    'factory',
    [
        pytest.param(AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser, id='beautifulsoup'),
        pytest.param(AdaptivePlaywrightCrawler.with_parsel_static_parser, id='parsel'),
    ],
)
def test_rejects_plain_statistics(factory: Callable[..., AdaptivePlaywrightCrawler]) -> None:
    """Statistics without the adaptive state model are rejected when the crawler is created."""
    with pytest.raises(ValueError, match='AdaptivePlaywrightCrawlerStatisticState'):
        factory(statistics=Statistics.with_default_state())


@pytest.mark.parametrize(
    'optional_module_name',
    [
        pytest.param('playwright', id='playwright'),
        pytest.param('rapidfuzz', id='rapidfuzz'),
        pytest.param('sklearn', id='sklearn'),
    ],
)
def test_import_error_handled(optional_module_name: str) -> None:
    """Verify missing optional adaptive dependencies raise ImportError."""
    # Block the package and all its cached submodules to prevent submodule cache entries
    # from bypassing the blocked top-level package.
    blocked = {
        mod_name: None
        for mod_name in sys.modules
        if mod_name == optional_module_name or mod_name.startswith(f'{optional_module_name}.')
    }

    with patch.dict('sys.modules', blocked):
        for mod_name in list(sys.modules):
            if mod_name == 'crawlee.crawlers' or mod_name.startswith('crawlee.crawlers._adaptive_playwright'):
                sys.modules.pop(mod_name, None)

        with pytest.raises(ImportError):
            from crawlee.crawlers import AdaptivePlaywrightCrawler  # noqa: F401 PLC0415


@pytest.mark.parametrize(
    'create_crawler',
    [
        pytest.param(AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser, id='beautifulsoup-factory'),
        pytest.param(AdaptivePlaywrightCrawler.with_parsel_static_parser, id='parsel-factory'),
        pytest.param(lambda: AdaptivePlaywrightCrawler(static_parser=ParselParser()), id='constructor'),
    ],
)
async def test_default_statistics_restored_after_restart(
    create_crawler: Callable[[], AdaptivePlaywrightCrawler],
    prepare_test_env: Callable[[], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Restore the default statistics, including the adaptive counters, from the state of a previous run."""
    monkeypatch.setenv('CRAWLEE_PURGE_ON_START', 'false')

    crawler = create_crawler()
    async with crawler.statistics as statistics:
        statistics.state.requests_succeeded = 2
        statistics.state.http_only_request_handler_runs = 3
        statistics.state.browser_request_handler_runs = 4
        statistics.state.rendering_type_mispredictions = 5

    # Reset the global state to simulate a new process on the same storage directory.
    prepare_test_env()

    restarted_crawler = create_crawler()
    async with restarted_crawler.statistics as restarted_statistics:
        restored_state = restarted_statistics.state

    assert restored_state.requests_succeeded == 2
    assert restored_state.http_only_request_handler_runs == 3
    assert restored_state.browser_request_handler_runs == 4
    assert restored_state.rendering_type_mispredictions == 5


def test_sub_crawlers_log_errors_under_crawler_logger() -> None:
    """The static and Playwright sub crawlers log errors only, under children of the adaptive crawler's logger."""
    logger = logging.getLogger('tests.adaptive_sub_crawler_loggers')
    AdaptivePlaywrightCrawler.with_parsel_static_parser(logger=logger)

    assert logging.getLogger(f'{logger.name}.static').level == logging.ERROR
    assert logging.getLogger(f'{logger.name}.playwright').level == logging.ERROR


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
    ],
)
def test_ignore_tls_errors_with_browser_pool_warns_under_crawler_logger(
    caplog: pytest.LogCaptureFixture, plugin_options: dict[str, Any], expected_warnings: int
) -> None:
    """The adaptive crawler warns once, under its own logger, when the pages of a browser pool keep verifying TLS."""
    logger = logging.getLogger('tests.adaptive_ignore_tls_errors')
    browser_pool = BrowserPool(plugins=[PlaywrightBrowserPlugin(**plugin_options)])

    with caplog.at_level(logging.WARNING):
        AdaptivePlaywrightCrawler.with_parsel_static_parser(
            logger=logger,
            ignore_tls_errors=True,
            playwright_crawler_specific_kwargs={'browser_pool': browser_pool},
        )

    warnings = [record for record in caplog.records if '`ignore_tls_errors` option does not apply' in record.message]
    assert [record.name for record in warnings] == [logger.name] * expected_warnings


def test_ignore_tls_errors_without_browser_pool_does_not_warn(caplog: pytest.LogCaptureFixture) -> None:
    """The default browser pool of the Playwright sub crawler ignores TLS errors, so there is nothing to warn about."""
    with caplog.at_level(logging.WARNING):
        AdaptivePlaywrightCrawler.with_parsel_static_parser(ignore_tls_errors=True)

    assert not [record for record in caplog.records if '`ignore_tls_errors` option does not apply' in record.message]


def test_proxy_configuration_reaches_session_pool() -> None:
    """Test that a `proxy_configuration` goes to the crawler's default session pool and not to its sub crawlers."""
    proxy_configuration = ProxyConfiguration(proxy_urls=['http://proxy.placeholder.com:8000'])
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(proxy_configuration=proxy_configuration)

    assert isinstance(crawler._session_pool, SessionPool)
    assert crawler._session_pool._proxy_configuration is proxy_configuration


def test_default_statistics_log_to_given_logger() -> None:
    """The default statistics of a crawler given a `logger` log their periodic message to it."""
    logger = logging.getLogger('tests.adaptive_statistics_logger')
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(logger=logger)

    assert crawler.statistics._periodic_message_logger is logger


def test_default_statistics_log_to_default_crawler_logger() -> None:
    """The default statistics of a crawler without a `logger` log their periodic message to the crawler's logger."""
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser()

    assert crawler.statistics._periodic_message_logger is crawler.log


async def test_default_statistics_persist_to_crawler_store() -> None:
    """The statistics the crawler creates persist to the crawler's key-value store."""
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(storage_backend=MemoryStorageBackend())

    async with crawler.statistics:
        pass

    key = f'CRAWLEE_CRAWLER_STATISTICS_{crawler.statistics.state.stats_id}'
    crawler_kvs = await crawler.get_key_value_store()
    global_kvs = await KeyValueStore.open()
    assert await crawler_kvs.get_value(key) is not None
    assert await global_kvs.get_value(key) is None


async def test_default_predictor_persists_to_crawler_store() -> None:
    """The predictor the crawler creates persists to the crawler's key-value store."""
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(storage_backend=MemoryStorageBackend())

    predictor = crawler._rendering_type_predictor
    assert isinstance(predictor, DefaultRenderingTypePredictor)

    async with predictor:
        pass

    key = f'CRAWLEE_RENDERING_TYPE_PREDICTOR_STATE_{predictor._id}'
    crawler_kvs = await crawler.get_key_value_store()
    global_kvs = await KeyValueStore.open()
    assert await crawler_kvs.get_value(key) is not None
    assert await global_kvs.get_value(key) is None


async def test_sub_crawler_statistics_do_not_persist() -> None:
    """The statistics of the sub crawlers write nothing on `PERSIST_STATE`."""
    async with EventManager() as event_manager:
        service_locator.set_event_manager(event_manager)

        async with _NonPersistentStatistics():
            event_manager.emit(event=Event.PERSIST_STATE, event_data=EventPersistStateData(is_migrating=False))
            await event_manager.wait_for_all_listeners_to_complete()

    kvs = await KeyValueStore.open()
    assert await kvs.list_keys() == []


def test_lock_time_counts_both_runs() -> None:
    """Test that the expected processing time counts the request handler timeout once for each sub crawler."""
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser()

    @crawler.router.handler('SLOW', request_handler_timeout=timedelta(minutes=3))
    async def slow_handler(_context: AdaptivePlaywrightCrawlingContext) -> None:
        pass

    assert crawler._get_expected_processing_time() == timedelta(minutes=7)


@pytest.mark.parametrize(
    ('crawler_id', 'expected_id'),
    [
        pytest.param(None, '1', id='generated-id'),
        pytest.param('my-crawler', 'my-crawler', id='explicit-id'),
    ],
)
def test_default_predictor_uses_crawler_id(crawler_id: str | None, expected_id: str) -> None:
    """The predictor the crawler builds takes the explicit crawler ID, or the next predictor counter value otherwise."""
    # Advance the predictor counter, so a generated predictor ID differs from the crawler's creation index.
    DefaultRenderingTypePredictor()
    if crawler_id is None:
        crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser()
    else:
        crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(id=crawler_id)

    assert isinstance(crawler._rendering_type_predictor, DefaultRenderingTypePredictor)
    assert crawler._rendering_type_predictor._id == expected_id


@pytest.mark.parametrize(
    ('crawler_id', 'expected_id'),
    [
        pytest.param(None, '1', id='generated-id'),
        pytest.param('my-crawler', 'my-crawler', id='explicit-id'),
    ],
)
def test_default_statistics_use_crawler_id(crawler_id: str | None, expected_id: str) -> None:
    """The statistics the crawler creates take the explicit crawler ID, or the next `Statistics` counter value."""
    # Advance the `Statistics` counter, so a generated statistics ID differs from the crawler's creation index.
    Statistics.with_default_state()
    if crawler_id is None:
        crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser()
    else:
        crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(id=crawler_id)

    assert crawler.statistics._id == expected_id


def test_invalid_id_names_the_crawler() -> None:
    """An invalid crawler `id` raises an error that names `AdaptivePlaywrightCrawler`, not its statistics."""
    with pytest.raises(ValueError, match='The `id` of `AdaptivePlaywrightCrawler` must'):
        AdaptivePlaywrightCrawler.with_parsel_static_parser(id='shop/products')


def test_one_shot_status_codes_reach_sub_crawlers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Status code options given as a one-shot iterable reach the crawler and both of its sub crawlers."""
    init = create_autospec(BasicCrawler.__init__, side_effect=BasicCrawler.__init__)
    monkeypatch.setattr(BasicCrawler, '__init__', init)

    AdaptivePlaywrightCrawler.with_parsel_static_parser(
        blocked_status_codes=(code for code in [402]),
        ignore_http_error_status_codes=(code for code in [418]),
    )

    crawlers = [call.args[0] for call in init.call_args_list]
    assert len(crawlers) == 3
    assert all(crawler._blocked_status_codes == frozenset({402}) for crawler in crawlers)
    assert all(crawler._ignore_http_error_status_codes == {418} for crawler in crawlers)


async def test_explicit_id_is_held_only_by_adaptive_crawler() -> None:
    """An adaptive crawler takes its explicit ID without its sub crawlers, and `destroy` frees every ID it holds."""
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(id='adaptive')
    assert crawler._id == 'adaptive'

    with pytest.raises(ValueError, match='Crawler ID "adaptive" is already in use'):
        BasicCrawler(id='adaptive')

    await crawler.destroy()

    BasicCrawler(id='1')
    BasicCrawler(id='adaptive')


def test_explicit_id_cannot_take_id_of_sub_crawler() -> None:
    """An explicit ID equal to the ID generated for a sub crawler of a live adaptive crawler is rejected."""
    AdaptivePlaywrightCrawler.with_parsel_static_parser()

    with pytest.raises(ValueError, match='Crawler ID "1" is already in use by a crawler created without an `id`'):
        BasicCrawler(id='1')


def test_ids_are_free_when_sub_crawler_fails() -> None:
    """A failing Playwright sub crawler frees the IDs of the adaptive crawler and the static sub crawler."""
    with pytest.raises(ValueError, match='You cannot provide'):
        AdaptivePlaywrightCrawler.with_parsel_static_parser(
            id='adaptive',
            playwright_crawler_specific_kwargs={'browser_pool': BrowserPool(), 'browser_type': 'firefox'},
        )

    BasicCrawler(id='adaptive')
    BasicCrawler(id='1')
