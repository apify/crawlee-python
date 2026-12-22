from __future__ import annotations

from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

from crawlee import ConcurrencySettings
from crawlee.crawlers import AdaptivePlaywrightCrawler, AdaptivePlaywrightCrawlingContext
from crawlee.crawlers._adaptive_playwright._rendering_type_predictor import DefaultRenderingTypePredictor

if TYPE_CHECKING:
    from collections.abc import Callable

    import pytest
    from yarl import URL


async def run_adaptive_crawler(browser_navigation_hook: AsyncMock, urls: list[str]) -> AdaptivePlaywrightCrawler:
    """Run an adaptive crawler with a persistent predictor that stores the URL and title of each page.

    The crawler processes one page at a time and awaits `browser_navigation_hook` before each browser navigation.
    """
    # A zero detection ratio runs the rendering type detection only while the prediction is unreliable.
    predictor = DefaultRenderingTypePredictor(detection_ratio=0, persistence_enabled=True)
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(
        rendering_type_predictor=predictor,
        concurrency_settings=ConcurrencySettings(max_concurrency=1, desired_concurrency=1),
        playwright_crawler_specific_kwargs={'headless': True, 'browser_type': 'chromium'},
    )
    crawler.pre_navigation_hook(browser_navigation_hook, playwright_only=True)

    @crawler.router.default_handler
    async def handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        title = context.parsed_content.css('title::text').get()
        await context.push_data({'url': context.request.url, 'title': title})

    async with predictor:
        await crawler.run(urls)

    return crawler


async def test_rendering_type_predictor_survives_restart(
    site_url: URL,
    monkeypatch: pytest.MonkeyPatch,
    prepare_test_env: Callable[[], None],
) -> None:
    """A restarted adaptive crawler predicts static rendering from what its predictor learned before the restart."""
    monkeypatch.setenv('CRAWLEE_PURGE_ON_START', 'false')
    product_urls = [f'{site_url}products/{number}' for number in range(1, 8)]
    first_browser_navigations = AsyncMock()
    second_browser_navigations = AsyncMock()

    await run_adaptive_crawler(first_browser_navigations, product_urls[:4])

    # Reset the global state as a new process would, keeping the storage in the same directory.
    prepare_test_env()

    second_crawler = await run_adaptive_crawler(second_browser_navigations, product_urls[4:])

    data = await second_crawler.get_data()
    assert sorted(str(item['url']) for item in data.items) == product_urls
    # The untrained predictor runs the rendering type detection, which needs the browser.
    first_browser_navigations.assert_awaited()
    second_browser_navigations.assert_not_awaited()
