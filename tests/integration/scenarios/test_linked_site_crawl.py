from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Literal
from unittest.mock import Mock

import pytest

from crawlee.crawlers import (
    BasicCrawler,
    BeautifulSoupCrawler,
    BeautifulSoupCrawlingContext,
    ParselCrawler,
    ParselCrawlingContext,
    PlaywrightCrawler,
    PlaywrightCrawlingContext,
)
from crawlee.storage_clients import FileSystemStorageClient, MemoryStorageClient, SqlStorageClient

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Mapping
    from pathlib import Path

    from yarl import URL

    from crawlee._types import EnqueueLinksFunction
    from crawlee.crawlers import BasicCrawlingContext
    from crawlee.storage_clients import StorageClient

CrawlerType = Literal['parsel', 'beautifulsoup', 'playwright']
StorageClientType = Literal['file-system', 'memory', 'sql']

PAGE_TITLES = {
    '': 'Home',
    'products': 'Products',
    'products/1': 'Product 1',
    'products/2': 'Product 2',
    'products/3': 'Product 3',
    'about': 'About',
    'private/terms': 'Terms',
}


def expected_items(site_url: URL) -> list[dict[str, str]]:
    """Return the dataset items of a full crawl of the site, sorted by URL."""
    items = [{'url': f'{site_url}{path}', 'title': title} for path, title in PAGE_TITLES.items()]
    return sorted(items, key=lambda item: item['url'])


def create_site_crawler(
    crawler_type: CrawlerType, *, on_page: Callable[[str], None] | None = None, **kwargs: Any
) -> BasicCrawler[Any, Any]:
    """Create a crawler whose handler stores the URL and title of each page and enqueues the links on it.

    The handler calls `on_page` with the URL of each page it has processed.
    """

    async def handle_page(
        context: BasicCrawlingContext, title: str | None, enqueue_links: EnqueueLinksFunction
    ) -> None:
        await context.push_data({'url': context.request.url, 'title': title})
        await enqueue_links()
        if on_page:
            on_page(context.request.url)

    if crawler_type == 'parsel':
        parsel_crawler = ParselCrawler(**kwargs)

        @parsel_crawler.router.default_handler
        async def parsel_handler(context: ParselCrawlingContext) -> None:
            await handle_page(context, context.selector.css('title::text').get(), context.enqueue_links)

        return parsel_crawler

    if crawler_type == 'beautifulsoup':
        beautifulsoup_crawler = BeautifulSoupCrawler(**kwargs)

        @beautifulsoup_crawler.router.default_handler
        async def beautifulsoup_handler(context: BeautifulSoupCrawlingContext) -> None:
            title = context.soup.title.string if context.soup.title else None
            await handle_page(context, title, context.enqueue_links)

        return beautifulsoup_crawler

    playwright_crawler = PlaywrightCrawler(headless=True, browser_type='chromium', **kwargs)

    @playwright_crawler.router.default_handler
    async def playwright_handler(context: PlaywrightCrawlingContext) -> None:
        await handle_page(context, await context.page.title(), context.enqueue_links)

    return playwright_crawler


@asynccontextmanager
async def open_storage_client(
    storage_client_type: StorageClientType, tmp_path: Path
) -> AsyncGenerator[StorageClient, None]:
    """Open a storage client that keeps its data in `tmp_path`, so a later client of the same type sees it."""
    if storage_client_type == 'sql':
        async with SqlStorageClient(connection_string=f'sqlite+aiosqlite:///{tmp_path / "crawlee.db"}') as client:
            yield client
    elif storage_client_type == 'memory':
        yield MemoryStorageClient()
    else:
        yield FileSystemStorageClient()


async def get_sorted_items(crawler: BasicCrawler[Any, Any]) -> list[Mapping[str, Any]]:
    """Return the items of the crawler's default dataset, sorted by URL."""
    data = await crawler.get_data()
    return sorted(data.items, key=lambda item: str(item['url']))


@pytest.mark.parametrize(
    'crawler_type',
    [
        pytest.param('parsel', id='parsel'),
        pytest.param('beautifulsoup', id='beautifulsoup'),
        pytest.param('playwright', id='playwright'),
    ],
)
async def test_crawl_linked_site(crawler_type: CrawlerType, site_url: URL) -> None:
    """A crawl with `enqueue_links` visits every page of the site once and fails only on the broken link."""
    crawler = create_site_crawler(crawler_type)

    stats = await crawler.run([str(site_url)])

    assert await get_sorted_items(crawler) == expected_items(site_url)
    assert stats.requests_finished == len(PAGE_TITLES)
    assert stats.requests_failed == 1
    assert stats.requests_total == len(PAGE_TITLES) + 1


@pytest.mark.parametrize(
    'storage_client_type',
    [
        pytest.param('file-system', id='file-system'),
        pytest.param('memory', id='memory'),
        pytest.param('sql', id='sql'),
    ],
)
async def test_crawl_linked_site_with_storage_client(
    storage_client_type: StorageClientType, site_url: URL, tmp_path: Path
) -> None:
    """A crawl of the site gives the same dataset and statistics with each local storage client."""
    async with open_storage_client(storage_client_type, tmp_path) as storage_client:
        crawler = create_site_crawler('parsel', storage_client=storage_client)

        stats = await crawler.run([str(site_url)])

        assert await get_sorted_items(crawler) == expected_items(site_url)
        assert stats.requests_finished == len(PAGE_TITLES)
        assert stats.requests_failed == 1


async def test_crawl_resumes_after_restart(
    site_url: URL,
    monkeypatch: pytest.MonkeyPatch,
    prepare_test_env: Callable[[], None],
) -> None:
    """A crawl stopped midway and resumed by a new crawler on the same storage processes every page exactly once."""
    monkeypatch.setenv('CRAWLEE_PURGE_ON_START', 'false')
    stop_url = f'{site_url}products'
    first_run_pages = Mock(side_effect=lambda url: first_crawler.stop() if url == stop_url else None)
    second_run_pages = Mock()

    first_crawler = create_site_crawler('parsel', on_page=first_run_pages, storage_client=FileSystemStorageClient())
    await first_crawler.run([str(site_url)])

    # Reset the global state as a new process would, keeping the storage directory.
    prepare_test_env()

    second_crawler = create_site_crawler('parsel', on_page=second_run_pages, storage_client=FileSystemStorageClient())
    stats = await second_crawler.run([str(site_url)])

    assert await get_sorted_items(second_crawler) == expected_items(site_url)
    first_run_urls = [call.args[0] for call in first_run_pages.call_args_list]
    second_run_urls = [call.args[0] for call in second_run_pages.call_args_list]
    assert stop_url in first_run_urls
    assert second_run_urls
    assert sorted(first_run_urls + second_run_urls) == [item['url'] for item in expected_items(site_url)]
    # The statistics are restored from the storage, so they cover both runs.
    assert stats.requests_finished == len(PAGE_TITLES)
    assert stats.requests_failed == 1
