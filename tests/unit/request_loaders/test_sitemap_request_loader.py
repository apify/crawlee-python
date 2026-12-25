from __future__ import annotations

import asyncio
import gzip
import re
from collections import deque
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest

from crawlee import Glob
from crawlee._utils.sitemap import DEFAULT_MAX_DEPTH
from crawlee.crawlers import BasicCrawler
from crawlee.http_clients._base import HttpClient, HttpResponse
from crawlee.request_loaders._sitemap_request_loader import SitemapRequestLoader, SitemapRequestLoaderState
from crawlee.storages import KeyValueStore
from tests._utils import (
    DEFAULT_URL,
    get_basic_results,
    get_basic_sitemap,
    make_status_stream_client,
    poll_until_condition,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

    from crawlee._types import BasicCrawlingContext


def compress_gzip(data: str) -> bytes:
    """Compress a string using gzip."""
    return gzip.compress(data.encode())


def make_urlset(urls: list[str]) -> bytes:
    """Build a `<urlset>` sitemap body containing the given URLs."""
    url_blocks = ''.join(f'<url><loc>{url}</loc></url>' for url in urls)
    return f'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">{url_blocks}</urlset>'.encode()


async def drain(loader: SitemapRequestLoader) -> list[str]:
    """Fetch and handle requests from `loader` until it is finished and return their URLs in order."""
    urls: list[str] = []
    while not await loader.is_finished():
        request = await loader.fetch_next_request()
        if request is not None:
            urls.append(request.url)
            await loader.mark_request_as_handled(request)
    return urls


async def test_nested_sitemap_chain_bounded_by_max_depth() -> None:
    """A malicious endless chain of unique nested sitemaps is followed only up to the default max depth."""
    fetched: list[str] = []

    @asynccontextmanager
    async def stream(url: str, **_kwargs: Any) -> AsyncGenerator[HttpResponse]:
        fetched.append(url)
        index = int(url.removesuffix('.xml').rsplit('-', 1)[-1])
        # Every sitemap is an index pointing at the next unique URL, so only the depth cap can stop the chain.
        next_sitemap = f'{DEFAULT_URL}sitemap-{index + 1}.xml'
        body = f'<sitemapindex><sitemap><loc>{next_sitemap}</loc></sitemap></sitemapindex>'.encode()

        async def read_stream() -> AsyncIterator[bytes]:
            yield body

        response = MagicMock(spec=HttpResponse)
        response.status_code = 200
        response.headers = {'content-type': 'application/xml; charset=utf-8'}
        response.read_stream = read_stream
        yield cast('HttpResponse', response)

    client = AsyncMock(spec=HttpClient)
    client.stream = stream

    loader = SitemapRequestLoader([f'{DEFAULT_URL}sitemap-0.xml'], http_client=client)
    assert await poll_until_condition(loader.is_finished)

    assert len(fetched) == DEFAULT_MAX_DEPTH + 1


async def test_sitemap_http_error_is_retried_before_loading_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    """The loader retries transient HTTP errors and loads the eventual sitemap response."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, attempts = make_status_stream_client(
        {sitemap_url: [(503, b''), (503, b''), (200, get_basic_sitemap().encode())]}
    )
    loader = SitemapRequestLoader([sitemap_url], http_client=client)

    while not await loader.is_finished():
        request = await loader.fetch_next_request()
        if request:
            await loader.mark_request_as_handled(request)

    assert attempts == [503, 503, 200]
    assert await loader.get_total_count() == 5


async def test_sitemap_http_error_is_skipped_after_retries_exhausted(monkeypatch: pytest.MonkeyPatch) -> None:
    """The loader finishes empty after an exhausted sitemap HTTP error."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, attempts = make_status_stream_client({sitemap_url: [(503, b'')]})
    loader = SitemapRequestLoader([sitemap_url], http_client=client)

    assert await loader.fetch_next_request() is None

    assert attempts == [503, 503, 503]


async def test_sitemap_loader_drains_requests_after_later_source_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """Already loaded URLs are still handed out after a later sitemap fails."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    client, _ = make_status_stream_client(
        {
            f'{DEFAULT_URL}sitemap.xml': [(200, get_basic_sitemap().encode())],
            f'{DEFAULT_URL}broken.xml': [ConnectionError('Network error')],
        }
    )
    loader = SitemapRequestLoader(
        [f'{DEFAULT_URL}sitemap.xml', f'{DEFAULT_URL}broken.xml'], http_client=client, max_buffer_size=10
    )

    requests = []
    for _ in range(5):
        request = await loader.fetch_next_request()
        assert request is not None
        requests.append(request)

    assert not await loader.is_finished()
    for request in requests:
        await loader.mark_request_as_handled(request)

    assert await poll_until_condition(loader.is_finished)


async def test_sitemap_loader_continues_after_earlier_source_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """A sitemap that fails to load is skipped and the remaining pending sitemaps are still loaded."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    client, attempts = make_status_stream_client(
        {
            f'{DEFAULT_URL}broken.xml': [ConnectionError('Network error')],
            f'{DEFAULT_URL}sitemap.xml': [(200, get_basic_sitemap().encode())],
        }
    )
    loader = SitemapRequestLoader([f'{DEFAULT_URL}broken.xml', f'{DEFAULT_URL}sitemap.xml'], http_client=client)

    urls = []
    while not await loader.is_finished():
        request = await loader.fetch_next_request()
        if request:
            urls.append(request.url)
            await loader.mark_request_as_handled(request)

    assert attempts == [200]
    assert set(urls) == get_basic_results()
    assert await loader.get_total_count() == 5


@pytest.mark.parametrize(
    'invalid_url',
    [
        pytest.param('http://[::1', id='unclosed-ipv6-host'),
        pytest.param('http://[]@', id='empty-ipv6-host'),
    ],
)
async def test_sitemap_loader_skips_unparsable_sitemap_url(invalid_url: str) -> None:
    """An unparsable sitemap URL is skipped and the remaining pending sitemaps are still loaded."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, attempts = make_status_stream_client({sitemap_url: [(200, get_basic_sitemap().encode())]})
    loader = SitemapRequestLoader([invalid_url, sitemap_url], http_client=client)

    urls = []
    while not await loader.is_finished():
        request = await loader.fetch_next_request()
        if request:
            urls.append(request.url)
            await loader.mark_request_as_handled(request)

    assert attempts == [200]
    assert set(urls) == get_basic_results()


async def test_restored_sitemap_loader_skips_unparsable_in_progress_sitemap_url(
    key_value_store: KeyValueStore,
) -> None:
    """A loader restored with an unparsable in-progress sitemap URL skips it and loads the pending sitemaps."""
    invalid_url = 'http://[::1'
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    persist_key = 'unparsable_in_progress_sitemap'
    persisted_state = SitemapRequestLoaderState(
        url_queue=deque(),
        pending_sitemap_urls=deque([sitemap_url]),
        in_progress_sitemap_url=invalid_url,
        sitemap_depths={invalid_url: 0, sitemap_url: 0},
    )
    await key_value_store.set_value(persist_key, persisted_state.model_dump(mode='json', by_alias=True))

    client, attempts = make_status_stream_client({sitemap_url: [(200, get_basic_sitemap().encode())]})
    loader = SitemapRequestLoader([invalid_url, sitemap_url], http_client=client, persist_state_key=persist_key)

    urls = []
    while not await loader.is_finished():
        request = await loader.fetch_next_request()
        if request:
            urls.append(request.url)
            await loader.mark_request_as_handled(request)
    await loader.close()

    assert attempts == [200]
    assert set(urls) == get_basic_results()


async def test_crawler_tandem_continues_when_sitemap_is_dead(monkeypatch: pytest.MonkeyPatch) -> None:
    """A dead sitemap plus seeded requests still crawls the seeded work."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    broken_url = f'{DEFAULT_URL}broken.xml'
    client, _ = make_status_stream_client({broken_url: [ConnectionError('Network error')]})
    loader = SitemapRequestLoader([broken_url], http_client=client)
    request_manager = await loader.to_tandem()

    crawler = BasicCrawler(request_manager=request_manager)
    visited: list[str] = []

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)

    stats = await crawler.run([f'{DEFAULT_URL}seeded-a', f'{DEFAULT_URL}seeded-b'])

    assert set(visited) == {f'{DEFAULT_URL}seeded-a', f'{DEFAULT_URL}seeded-b'}
    assert stats.requests_finished == 2
    assert stats.requests_failed == 0


FILTER_URLS = [
    f'{DEFAULT_URL}blog/a',
    f'{DEFAULT_URL}blog/b',
    f'{DEFAULT_URL}shop/x',
    f'{DEFAULT_URL}shop/private/y',
]


@pytest.mark.parametrize(
    ('include', 'exclude', 'expected'),
    [
        pytest.param(None, None, FILTER_URLS, id='no-patterns-accept-all'),
        pytest.param([Glob(f'{DEFAULT_URL}blog/*')], None, FILTER_URLS[:2], id='include-glob'),
        pytest.param([re.compile(r'.*/shop/')], None, FILTER_URLS[2:], id='include-regex'),
        pytest.param(
            [Glob(f'{DEFAULT_URL}blog/a'), re.compile(r'.*/x$')],
            None,
            [FILTER_URLS[0], FILTER_URLS[2]],
            id='include-glob-or-regex',
        ),
        pytest.param([Glob(f'{DEFAULT_URL}shop/*')], None, [FILTER_URLS[2]], id='include-glob-matches-whole-url'),
        pytest.param([re.compile('blog')], None, [], id='include-regex-anchored-at-start'),
        pytest.param([Glob(f'{DEFAULT_URL}news/**')], None, [], id='include-matches-nothing'),
        pytest.param(None, [Glob(f'{DEFAULT_URL}shop/**')], FILTER_URLS[:2], id='exclude-glob'),
        pytest.param(None, [re.compile(r'.*/private/')], FILTER_URLS[:3], id='exclude-regex'),
        pytest.param(
            [Glob(f'{DEFAULT_URL}shop/**')],
            [re.compile(r'.*/private/')],
            [FILTER_URLS[2]],
            id='exclude-regex-wins-over-include-glob',
        ),
        pytest.param(
            [re.compile('.*')],
            [Glob(f'{DEFAULT_URL}blog/*')],
            FILTER_URLS[2:],
            id='exclude-glob-wins-over-include-regex',
        ),
    ],
)
async def test_include_and_exclude_patterns_filter_urls(
    include: list[re.Pattern[Any] | Glob] | None,
    exclude: list[re.Pattern[Any] | Glob] | None,
    expected: list[str],
) -> None:
    """Only URLs that match no `exclude` pattern and, if given, some `include` pattern are handed out and counted."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, make_urlset(FILTER_URLS))]})
    loader = SitemapRequestLoader([sitemap_url], http_client=client, include=include, exclude=exclude)

    assert await drain(loader) == expected
    assert await loader.get_total_count() == len(expected)


async def test_buffer_never_exceeds_max_buffer_size() -> None:
    """Loading pauses while `max_buffer_size` URLs are buffered, resumes as they are consumed, and loses none."""
    max_buffer_size = 3
    urls = [f'{DEFAULT_URL}page-{i}' for i in range(10)]
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, make_urlset(urls))]})
    loader = SitemapRequestLoader([sitemap_url], http_client=client, max_buffer_size=max_buffer_size)

    assert await poll_until_condition(loader.get_total_count, lambda total: total >= max_buffer_size) == max_buffer_size

    fetched: list[str] = []
    while True:
        # Wait until the loader refills the buffer (or runs out of URLs) before checking its size.
        total = await poll_until_condition(
            loader.get_total_count,
            lambda total: total - len(fetched) >= max_buffer_size or total == len(urls),
        )
        assert total - len(fetched) <= max_buffer_size

        request = await loader.fetch_next_request()
        if request is None:
            break
        fetched.append(request.url)
        await loader.mark_request_as_handled(request)

    assert fetched == urls
    assert await loader.get_handled_count() == len(urls)


async def test_sitemap_is_read_while_buffer_is_full() -> None:
    """The sitemap download doesn't wait for space in the buffer, so a slow crawl doesn't use up the fetch timeout."""
    urls = [f'{DEFAULT_URL}page-{i}' for i in range(5)]
    body = make_urlset(urls)
    body_read = asyncio.Event()

    @asynccontextmanager
    async def stream(_url: str, **_kwargs: Any) -> AsyncGenerator[HttpResponse]:
        async def read_stream() -> AsyncIterator[bytes]:
            for start in range(0, len(body), 64):
                yield body[start : start + 64]
            body_read.set()

        response = MagicMock(spec=HttpResponse)
        response.status_code = 200
        response.headers = {'content-type': 'application/xml; charset=utf-8'}
        response.read_stream = read_stream
        yield cast('HttpResponse', response)

    client = AsyncMock(spec=HttpClient)
    client.stream = stream
    loader = SitemapRequestLoader([f'{DEFAULT_URL}sitemap.xml'], http_client=client, max_buffer_size=1)

    # No request is fetched yet, so the loader keeps waiting with a single URL in the buffer.
    await asyncio.wait_for(body_read.wait(), timeout=5)
    assert await poll_until_condition(loader.get_total_count, lambda total: total >= 1) == 1

    assert await drain(loader) == urls


async def test_restored_loader_hands_out_in_progress_urls_first() -> None:
    """A loader restored from persisted state hands out the in-progress URL first and skips the handled one."""
    urls = [f'{DEFAULT_URL}page-{i}' for i in range(5)]
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, make_urlset(urls))]})
    persist_state_key = 'sitemap-loader-state'

    loader = SitemapRequestLoader(
        [sitemap_url], http_client=client, max_buffer_size=2, persist_state_key=persist_state_key
    )
    handled_request = await loader.fetch_next_request()
    assert handled_request is not None
    await loader.mark_request_as_handled(handled_request)
    # Leave `page-1` in progress.
    assert await loader.fetch_next_request() is not None
    # Each freed buffer slot lets the loader add one more URL before it blocks on a full buffer again.
    assert await poll_until_condition(loader.get_total_count, lambda total: total == 4) == 4
    await loader.close()

    restored_loader = SitemapRequestLoader(
        [sitemap_url], http_client=client, max_buffer_size=2, persist_state_key=persist_state_key
    )
    fetched = await drain(restored_loader)
    await restored_loader.close()

    # The in-progress `page-1` comes first, and the handled `page-0` is not handed out again as after a fresh start.
    assert fetched == urls[1:]
    assert await restored_loader.get_total_count() == len(urls)
    assert await restored_loader.get_handled_count() == len(urls)


async def test_context_manager_aborts_loading_and_persists_state() -> None:
    """Entering the loader as a context manager returns it, and exiting aborts loading and persists the state."""
    urls = [f'{DEFAULT_URL}page-{i}' for i in range(5)]
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, make_urlset(urls))]})
    persist_state_key = 'sitemap-loader-state'
    loader = SitemapRequestLoader(
        [sitemap_url], http_client=client, max_buffer_size=2, persist_state_key=persist_state_key
    )

    async with loader as entered_loader:
        assert entered_loader is loader
        assert await poll_until_condition(loader.get_total_count, lambda total: total == 2) == 2

    kvs = await KeyValueStore.open()
    state = await kvs.get_value(persist_state_key)
    assert state is not None
    assert state['totalCount'] == 2
    assert state['urlQueue'] == urls[:2]
    assert state['inProgressSitemapUrl'] == sitemap_url
    assert state['sitemapCompleted'] is False
    # Loading without the abort would continue as soon as the buffer has room and hand out all URLs.
    assert await drain(loader) == urls[:2]


async def test_start_resumes_aborted_loading() -> None:
    """Calling `start` after `abort_loading` resumes the interrupted sitemap without repeating loaded URLs."""
    urls = [f'{DEFAULT_URL}page-{i}' for i in range(5)]
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, attempts = make_status_stream_client({sitemap_url: [(200, make_urlset(urls))]})
    loader = SitemapRequestLoader([sitemap_url], http_client=client, max_buffer_size=2)

    assert await poll_until_condition(loader.get_total_count, lambda total: total == 2) == 2
    await loader.abort_loading()
    await loader.start()

    assert await drain(loader) == urls
    assert await loader.get_total_count() == len(urls)
    # The interrupted sitemap is fetched again from the start.
    assert attempts == [200, 200]


async def test_duplicate_sitemap_url_is_loaded_once() -> None:
    """A sitemap URL passed twice is fetched once and its URLs are handed out once."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, attempts = make_status_stream_client({sitemap_url: [(200, get_basic_sitemap().encode())]})
    loader = SitemapRequestLoader([sitemap_url, sitemap_url], http_client=client)

    fetched = await drain(loader)

    assert attempts == [200]
    assert len(fetched) == 5
    assert set(fetched) == get_basic_results()
