from __future__ import annotations

import logging
import sys
from datetime import timedelta
from typing import TYPE_CHECKING
from unittest.mock import patch

import pytest

from crawlee.autoscaling import ConcurrencySystem
from crawlee.crawlers import AdaptivePlaywrightCrawler
from crawlee.crawlers._parsel._parsel_parser import ParselParser
from crawlee.http_clients import ImpitHttpClient

if TYPE_CHECKING:
    from collections.abc import Callable

if TYPE_CHECKING:
    from crawlee.crawlers import AdaptivePlaywrightCrawlingContext


async def test_accepts_concurrency_system() -> None:
    """A supplied concurrency system is used as is, since the lower default concurrency applies only without one."""
    concurrency_system = ConcurrencySystem()
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(concurrency_system=concurrency_system)

    assert crawler.concurrency_system is concurrency_system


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


def test_static_crawler_http_client_lifecycle() -> None:
    """Manage a distinct default static HTTP client without duplicating a shared client."""
    shared_http_client = ImpitHttpClient()

    crawler_with_shared_client = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        http_client=shared_http_client,
    )
    assert shared_http_client not in crawler_with_shared_client._additional_context_managers

    crawler_with_default_client = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser()
    static_default_clients = [
        cm
        for cm in crawler_with_default_client._additional_context_managers
        if isinstance(cm, ImpitHttpClient) and cm is not crawler_with_default_client._http_client
    ]
    assert len(static_default_clients) == 1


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
        statistics.state.requests_finished = 2
        statistics.state.http_only_request_handler_runs = 3
        statistics.state.browser_request_handler_runs = 4
        statistics.state.rendering_type_mispredictions = 5

    # Reset the global state to simulate a new process on the same storage directory.
    prepare_test_env()

    restarted_crawler = create_crawler()
    async with restarted_crawler.statistics as restarted_statistics:
        restored_state = restarted_statistics.state

    assert restored_state.requests_finished == 2
    assert restored_state.http_only_request_handler_runs == 3
    assert restored_state.browser_request_handler_runs == 4
    assert restored_state.rendering_type_mispredictions == 5


def test_sub_crawlers_log_errors_under_crawler_logger() -> None:
    """The static and Playwright sub crawlers log errors only, under children of the adaptive crawler's logger."""
    logger = logging.getLogger('tests.adaptive_sub_crawler_loggers')
    AdaptivePlaywrightCrawler.with_parsel_static_parser(logger=logger)

    assert logging.getLogger(f'{logger.name}.static').level == logging.ERROR
    assert logging.getLogger(f'{logger.name}.playwright').level == logging.ERROR


def test_default_statistics_log_to_given_logger() -> None:
    """The default statistics of a crawler given a `logger` log their periodic message to it."""
    logger = logging.getLogger('tests.adaptive_statistics_logger')
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(logger=logger)

    assert crawler.statistics._periodic_message_logger is logger


def test_default_statistics_log_to_default_crawler_logger() -> None:
    """The default statistics of a crawler without a `logger` log their periodic message to the crawler's logger."""
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser()

    assert crawler.statistics._periodic_message_logger is crawler.log


def test_lock_time_counts_both_runs() -> None:
    """Test that the expected processing time counts the request handler timeout once for each sub crawler."""
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser()

    @crawler.router.handler('SLOW', request_handler_timeout=timedelta(minutes=3))
    async def slow_handler(_context: AdaptivePlaywrightCrawlingContext) -> None:
        pass

    assert crawler._get_expected_processing_time() == timedelta(minutes=7)
