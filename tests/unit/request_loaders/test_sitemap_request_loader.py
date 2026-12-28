from __future__ import annotations

import asyncio
import gzip
import re
from collections import deque
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from pydantic import ValidationError

from crawlee import Glob, RequestOptions, service_locator
from crawlee._utils.sitemap import DEFAULT_MAX_DEPTH
from crawlee.crawlers import BasicCrawler
from crawlee.events import EventManager
from crawlee.events._types import Event, EventPersistStateData
from crawlee.http_clients import IHttpClient
from crawlee.http_clients._base import HttpResponse
from crawlee.request_loaders._sitemap_request_loader import SitemapRequestLoader, SitemapRequestLoaderState
from crawlee.storages import KeyValueStore
from tests._utils import (
    DEFAULT_URL,
    PlainHttpClient,
    get_basic_results,
    get_basic_sitemap,
    make_status_stream_client,
    poll_until_condition,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from crawlee._types import BasicCrawlingContext
    from crawlee.request_loaders import RequestSourceStatus


def finished(readiness: RequestSourceStatus) -> bool:
    """Tell whether a loader reported that every request has been handled."""
    return readiness.status == 'finished'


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
    while not finished(await loader.check_readiness()):
        request = await loader.fetch_next_request()
        if request is not None:
            urls.append(request.url)
            await loader.mark_request_as_handled(request)
    return urls


async def test_nested_sitemap_chain_bounded_by_max_depth() -> None:
    """A malicious endless chain of unique nested sitemaps is followed only up to the default max depth."""
    fetched: list[str] = []

    async def send_request(url: str, **_kwargs: Any) -> HttpResponse:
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
        return cast('HttpResponse', response)

    client = PlainHttpClient()
    client.send.side_effect = send_request

    loader = SitemapRequestLoader([f'{DEFAULT_URL}sitemap-0.xml'], http_client=client)
    assert finished(await poll_until_condition(loader.check_readiness, finished))

    assert len(fetched) == DEFAULT_MAX_DEPTH + 1


async def test_sitemap_http_error_is_retried_before_loading_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    """The loader retries transient HTTP errors and loads the eventual sitemap response."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, attempts = make_status_stream_client(
        {sitemap_url: [(503, b''), (503, b''), (200, get_basic_sitemap().encode())]}
    )
    loader = SitemapRequestLoader([sitemap_url], http_client=client)

    while not finished(await loader.check_readiness()):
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

    assert attempts == [503, 503, 503, 503]


@pytest.mark.parametrize(
    ('sitemap_timeout', 'sitemap_retries', 'expected_attempts'),
    [
        pytest.param(timedelta(seconds=5), 0, 1, id='timeout-no-retries'),
        pytest.param(None, 2, 3, id='no-timeout-two-retries'),
    ],
)
async def test_sitemap_timeout_and_retries(
    monkeypatch: pytest.MonkeyPatch,
    sitemap_timeout: timedelta | None,
    sitemap_retries: int,
    expected_attempts: int,
) -> None:
    """`sitemap_timeout` and `sitemap_retries` apply to each sitemap fetch."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(503, b'')]})
    loader = SitemapRequestLoader(
        [sitemap_url],
        http_client=client,
        sitemap_retries=sitemap_retries,
        sitemap_timeout=sitemap_timeout,
    )

    assert await loader.fetch_next_request() is None

    timeouts = [call.kwargs['timeout'] for call in client.send_request.call_args_list]
    assert timeouts == [sitemap_timeout] * expected_attempts


async def test_sitemap_timeout_defaults_to_30_seconds(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each attempt to fetch a sitemap times out after 30 seconds unless `sitemap_timeout` is set."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(503, b'')]})
    loader = SitemapRequestLoader([sitemap_url], http_client=client)

    assert await loader.fetch_next_request() is None

    assert client.send_request.call_args.kwargs['timeout'] == timedelta(seconds=30)


async def test_negative_sitemap_retries_raises() -> None:
    """A negative `sitemap_retries` is rejected."""
    with pytest.raises(ValueError, match='sitemap_retries must not be negative'):
        SitemapRequestLoader([f'{DEFAULT_URL}sitemap.xml'], http_client=AsyncMock(spec=IHttpClient), sitemap_retries=-1)


@pytest.mark.parametrize('max_buffer_size', [pytest.param(0, id='zero'), pytest.param(-1, id='negative')])
async def test_max_buffer_size_below_one_raises(max_buffer_size: int) -> None:
    """A `max_buffer_size` that leaves no room for any URL raises a `ValueError`."""
    with pytest.raises(ValueError, match='max_buffer_size'):
        SitemapRequestLoader(
            [f'{DEFAULT_URL}sitemap.xml'], http_client=AsyncMock(spec=IHttpClient), max_buffer_size=max_buffer_size
        )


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

    assert not finished(await loader.check_readiness())
    for request in requests:
        await loader.mark_request_as_handled(request)

    assert finished(await poll_until_condition(loader.check_readiness, finished))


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
    while not finished(await loader.check_readiness()):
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
    while not finished(await loader.check_readiness()):
        request = await loader.fetch_next_request()
        if request:
            urls.append(request.url)
            await loader.mark_request_as_handled(request)

    assert attempts == [200]
    assert set(urls) == get_basic_results()


async def test_invalid_url_in_sitemap_skipped() -> None:
    """A URL that `Request` rejects isn't transformed, and the sitemap's other URLs are handed out."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    valid_urls = [f'{DEFAULT_URL}a', f'{DEFAULT_URL}b']
    sitemap = make_urlset([valid_urls[0], 'http://999.1.1.1/', valid_urls[1]])
    client, _ = make_status_stream_client({sitemap_url: [(200, sitemap)]})
    transform = Mock(return_value='unchanged')
    loader = SitemapRequestLoader(
        [sitemap_url], http_client=client, enqueue_strategy='all', transform_request_function=transform
    )

    assert await drain(loader) == valid_urls
    assert transform.call_count == 2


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
    while not finished(await loader.check_readiness()):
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
    assert stats.requests_succeeded == 2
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
        pytest.param([re.compile('blog')], None, FILTER_URLS[:2], id='include-regex-matches-anywhere'),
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


async def test_call_after_close_skips_setup(monkeypatch: pytest.MonkeyPatch) -> None:
    """A call after `close()` doesn't register the persistence listener or serve an in-progress request again."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, get_basic_sitemap().encode())]})
    loader = SitemapRequestLoader([sitemap_url], http_client=client, persist_state_key='sitemap-state')

    first_request = await loader.fetch_next_request()
    assert first_request is not None
    await loader.close()

    event_manager = service_locator.get_event_manager()
    on = Mock(wraps=event_manager.on)
    monkeypatch.setattr(event_manager, 'on', on)

    second_request = await loader.fetch_next_request()

    on.assert_not_called()
    assert second_request is not None
    assert second_request.url != first_request.url


async def test_restored_request_not_transformed_again() -> None:
    """A request in progress on `close()` is served again after a restore as it was, without another transform."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, get_basic_sitemap().encode())]})

    def to_api_url(request_options: RequestOptions) -> RequestOptions:
        request_options['url'] = request_options['url'].replace(DEFAULT_URL, f'{DEFAULT_URL}api/')
        return request_options

    loader = SitemapRequestLoader(
        [sitemap_url], http_client=client, persist_state_key='sitemap-state', transform_request_function=to_api_url
    )
    request = await loader.fetch_next_request()
    assert request is not None
    request.user_data['page'] = 2
    await loader.close()

    transform = Mock(side_effect=to_api_url)
    restored_loader = SitemapRequestLoader(
        [sitemap_url], http_client=client, persist_state_key='sitemap-state', transform_request_function=transform
    )
    restored_request = await restored_loader.fetch_next_request()
    await restored_loader.close()

    transform.assert_not_called()
    assert restored_request is not None
    assert restored_request.url == request.url
    assert restored_request.user_data['page'] == 2


async def test_mark_handled_twice_raises() -> None:
    """Marking a request that's already handled raises and leaves the handled count as is."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, get_basic_sitemap().encode())]})
    loader = SitemapRequestLoader([sitemap_url], http_client=client)
    request = await loader.fetch_next_request()
    assert request is not None
    await loader.mark_request_as_handled(request)

    with pytest.raises(ValueError, match='not being processed'):
        await loader.mark_request_as_handled(request)

    assert await loader.get_handled_count() == 1


async def test_duplicate_url_skipped_while_in_progress() -> None:
    """A URL listed again by another sitemap isn't served while its request is still in progress."""
    sitemap_body = f'<urlset><url><loc>{DEFAULT_URL}page</loc></url></urlset>'.encode()
    sitemap_urls = [f'{DEFAULT_URL}sitemap-1.xml', f'{DEFAULT_URL}sitemap-2.xml']
    client, _ = make_status_stream_client({url: [(200, sitemap_body)] for url in sitemap_urls})
    loader = SitemapRequestLoader(sitemap_urls, http_client=client)

    request = await loader.fetch_next_request()
    assert request is not None
    duplicate = await loader.fetch_next_request()
    await loader.mark_request_as_handled(request)

    assert duplicate is None
    assert await loader.get_total_count() == 1
    assert await loader.get_handled_count() == 1


async def test_duplicate_url_transformed_once_while_in_progress() -> None:
    """A URL listed again while its request is in progress isn't passed to `transform_request_function` again."""
    sitemap_body = f'<urlset><url><loc>{DEFAULT_URL}page</loc></url></urlset>'.encode()
    sitemap_urls = [f'{DEFAULT_URL}sitemap-1.xml', f'{DEFAULT_URL}sitemap-2.xml']
    client, _ = make_status_stream_client({url: [(200, sitemap_body)] for url in sitemap_urls})
    transform = Mock(return_value='unchanged')
    loader = SitemapRequestLoader(sitemap_urls, http_client=client, transform_request_function=transform)

    request = await loader.fetch_next_request()
    assert request is not None
    duplicate = await loader.fetch_next_request()

    assert duplicate is None
    transform.assert_called_once()


async def test_transformed_url_skipped_while_in_progress() -> None:
    """A URL that `transform_request_function` turns into the URL of a request in progress is skipped."""
    sitemap_body = f'<urlset><url><loc>{DEFAULT_URL}a</loc></url><url><loc>{DEFAULT_URL}b</loc></url></urlset>'
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, sitemap_body.encode())]})
    transform = Mock(return_value=RequestOptions(url=f'{DEFAULT_URL}page'))
    loader = SitemapRequestLoader([sitemap_url], http_client=client, transform_request_function=transform)

    request = await loader.fetch_next_request()
    assert request is not None
    duplicate = await loader.fetch_next_request()

    assert duplicate is None
    assert await loader.get_total_count() == 1


@pytest.mark.parametrize(
    'skipped_url',
    [
        pytest.param(f'{DEFAULT_URL}a', id='duplicate-in-progress'),
        pytest.param(f'{DEFAULT_URL}skip', id='skipped-by-transform'),
    ],
)
async def test_fetch_does_not_wait_after_skipping(skipped_url: str) -> None:
    """A fetch that skips all the buffered URLs returns `None` while the next sitemap is still being loaded."""
    sitemaps = {
        f'{DEFAULT_URL}sitemap-1.xml': make_urlset([f'{DEFAULT_URL}a']),
        f'{DEFAULT_URL}sitemap-2.xml': make_urlset([skipped_url]),
        f'{DEFAULT_URL}sitemap-3.xml': make_urlset([f'{DEFAULT_URL}b']),
    }
    client, _ = make_status_stream_client({url: [(200, body)] for url, body in sitemaps.items()})
    send_request = client.send_request.side_effect
    last_sitemap_released = asyncio.Event()

    async def send_request_with_held_sitemap(url: str, **kwargs: Any) -> HttpResponse:
        if url == f'{DEFAULT_URL}sitemap-3.xml':
            await last_sitemap_released.wait()
        return await send_request(url, **kwargs)

    client.send_request.side_effect = send_request_with_held_sitemap
    transform = Mock(side_effect=lambda options: 'skip' if options['url'].endswith('skip') else 'unchanged')
    # With room for a single URL, the last sitemap's URL is buffered only once the skipped URL has freed the buffer.
    loader = SitemapRequestLoader(
        list(sitemaps), http_client=client, max_buffer_size=1, transform_request_function=transform
    )

    request = await loader.fetch_next_request()
    assert request is not None
    assert await poll_until_condition(loader.get_pending_count, lambda count: count == 2) == 2

    assert await asyncio.wait_for(loader.fetch_next_request(), timeout=5) is None
    await loader.mark_request_as_handled(request)
    assert (await loader.check_readiness()).status == 'waiting'

    last_sitemap_released.set()
    assert await drain(loader) == [f'{DEFAULT_URL}b']


async def test_fetch_goes_on_after_skipped_url() -> None:
    """A fetch that skips a buffered URL returns the request of the next buffered one."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client(
        {sitemap_url: [(200, make_urlset([f'{DEFAULT_URL}skip', f'{DEFAULT_URL}a']))]}
    )
    transform = Mock(side_effect=lambda options: 'skip' if options['url'].endswith('skip') else 'unchanged')
    loader = SitemapRequestLoader([sitemap_url], http_client=client, transform_request_function=transform)
    assert await poll_until_condition(loader.get_pending_count, lambda count: count == 2) == 2

    request = await loader.fetch_next_request()

    assert request is not None
    assert request.url == f'{DEFAULT_URL}a'


@pytest.mark.parametrize(
    ('transform_result', 'expected_error'),
    [
        pytest.param(RuntimeError('transform failed'), RuntimeError, id='raised-error'),
        pytest.param({'url': f'{DEFAULT_URL}a', 'method': 'INVALID'}, ValidationError, id='invalid-method'),
    ],
)
async def test_failed_transform_keeps_url(
    transform_result: Exception | dict[str, str], expected_error: type[Exception]
) -> None:
    """An error in `transform_request_function` or in the options it returns is raised, and the URL isn't lost."""
    urls = [f'{DEFAULT_URL}a', f'{DEFAULT_URL}b']
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, make_urlset(urls))]})
    transform = Mock(side_effect=[transform_result, 'unchanged', 'unchanged'])
    loader = SitemapRequestLoader([sitemap_url], http_client=client, transform_request_function=transform)

    with pytest.raises(expected_error):
        await loader.fetch_next_request()

    assert await drain(loader) == urls


async def test_invalid_transformed_url_skipped(caplog: pytest.LogCaptureFixture) -> None:
    """A URL that `transform_request_function` turns into an invalid one is skipped with a warning and not counted."""
    urls = [f'{DEFAULT_URL}a', f'{DEFAULT_URL}b']
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, make_urlset(urls))]})
    transform = Mock(side_effect=[RequestOptions(url='http://999.1.1.1/'), 'unchanged'])
    loader = SitemapRequestLoader([sitemap_url], http_client=client, transform_request_function=transform)

    assert await drain(loader) == urls[1:]
    assert await loader.get_total_count() == 1
    assert f'Skipping sitemap URL {urls[0]!r}' in caplog.text


async def test_restored_invalid_url_skipped(key_value_store: KeyValueStore) -> None:
    """A URL in the restored state that `Request` rejects is skipped and not counted."""
    persisted_state = SitemapRequestLoaderState(
        url_queue=deque(['http://999.1.1.1/', f'{DEFAULT_URL}a']),
        pending_sitemap_urls=deque(),
        completed=True,
        total_count=2,
    )
    await key_value_store.set_value('sitemap-state', persisted_state.model_dump(mode='json', by_alias=True))
    loader = SitemapRequestLoader(
        [f'{DEFAULT_URL}sitemap.xml'], http_client=AsyncMock(spec=IHttpClient), persist_state_key='sitemap-state'
    )

    assert await drain(loader) == [f'{DEFAULT_URL}a']
    assert await loader.get_total_count() == 1


async def test_transformed_url_on_other_host_served() -> None:
    """A URL that `transform_request_function` moves to a host outside the enqueue strategy is served."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, make_urlset([f'{DEFAULT_URL}a']))]})
    transform = Mock(return_value=RequestOptions(url='http://other.placeholder.com/a'))
    loader = SitemapRequestLoader(
        [sitemap_url], http_client=client, enqueue_strategy='same-hostname', transform_request_function=transform
    )

    assert await drain(loader) == ['http://other.placeholder.com/a']


async def test_restored_request_served_once_for_duplicate_url() -> None:
    """A request restored as in progress isn't served again for the same URL listed by another sitemap."""
    sitemap_body = f'<urlset><url><loc>{DEFAULT_URL}page</loc></url></urlset>'.encode()
    sitemap_urls = [f'{DEFAULT_URL}sitemap-1.xml', f'{DEFAULT_URL}sitemap-2.xml']
    client, _ = make_status_stream_client({url: [(200, sitemap_body)] for url in sitemap_urls})
    loader = SitemapRequestLoader(sitemap_urls, http_client=client, persist_state_key='sitemap-state')
    request = await loader.fetch_next_request()
    assert request is not None
    # The second sitemap queues the URL again while its request is in progress.
    assert await poll_until_condition(loader.get_pending_count, lambda count: count == 2) == 2
    await loader.close()

    restored_loader = SitemapRequestLoader(sitemap_urls, http_client=client, persist_state_key='sitemap-state')
    restored_request = await restored_loader.fetch_next_request()
    duplicate = await restored_loader.fetch_next_request()
    total_count = await restored_loader.get_total_count()
    await restored_loader.close()

    assert restored_request is not None
    assert restored_request.url == request.url
    assert duplicate is None
    assert total_count == 1


async def test_close_before_first_use_stops_listening(monkeypatch: pytest.MonkeyPatch) -> None:
    """A loader closed before its first use doesn't persist on PERSIST_STATE events once it's used."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, get_basic_sitemap().encode())]})
    async with EventManager() as event_manager:
        service_locator.set_event_manager(event_manager)
        kvs = await KeyValueStore.open()
        loader = SitemapRequestLoader([sitemap_url], http_client=client, persist_state_key='sitemap-state')
        await loader.close()

        await loader.check_readiness()
        set_value = AsyncMock()
        monkeypatch.setattr(kvs, 'set_value', set_value)
        event_manager.emit(event=Event.PERSIST_STATE, event_data=EventPersistStateData(is_migrating=False))
        await event_manager.wait_for_all_listeners_to_complete()

        set_value.assert_not_called()


async def test_persist_state_writes_record(key_value_store: KeyValueStore) -> None:
    """`persist_state()` writes the state with the in-progress request to the key-value store."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, get_basic_sitemap().encode())]})
    loader = SitemapRequestLoader([sitemap_url], http_client=client, persist_state_key='sitemap-state')
    request = await loader.fetch_next_request()
    assert request is not None

    await loader.persist_state()
    record = await key_value_store.get_value('sitemap-state')
    await loader.close()

    assert record['inProgress'] == [request.url]
    assert list(record['requestData']) == [request.url]


async def test_persists_by_default(key_value_store: KeyValueStore) -> None:
    """Without persistence options, the loader persists its state under `CRAWLEE_SITEMAP_REQUEST_LOADER_STATE`."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, get_basic_sitemap().encode())]})
    loader = SitemapRequestLoader([sitemap_url], http_client=client)

    await loader.persist_state()
    await loader.close()

    assert await key_value_store.get_value('CRAWLEE_SITEMAP_REQUEST_LOADER_STATE') is not None


async def test_persist_state_before_first_use(key_value_store: KeyValueStore) -> None:
    """`persist_state()` called before the loader is used writes the restored state."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, get_basic_sitemap().encode())]})
    loader = SitemapRequestLoader([sitemap_url], http_client=client, persist_state_key='sitemap-state')
    request = await loader.fetch_next_request()
    assert request is not None
    await loader.close()

    restored_loader = SitemapRequestLoader([sitemap_url], http_client=client, persist_state_key='sitemap-state')
    await restored_loader.persist_state()
    record = await key_value_store.get_value('sitemap-state')
    await restored_loader.close()

    assert record['inProgress'] == []
    assert record['urlQueue'][0] == request.url


async def test_persist_state_disabled_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, key_value_store: KeyValueStore
) -> None:
    """`persist_state()` writes nothing when the loader has persistence disabled."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, get_basic_sitemap().encode())]})
    set_value = AsyncMock()
    monkeypatch.setattr(key_value_store, 'set_value', set_value)
    loader = SitemapRequestLoader([sitemap_url], http_client=client, persistence_enabled=False)

    await loader.persist_state()
    await loader.close()

    set_value.assert_not_called()


async def test_failed_persist_state_raises(monkeypatch: pytest.MonkeyPatch, key_value_store: KeyValueStore) -> None:
    """A failed write in `persist_state()` raises."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, _ = make_status_stream_client({sitemap_url: [(200, get_basic_sitemap().encode())]})
    loader = SitemapRequestLoader([sitemap_url], http_client=client, persist_state_key='sitemap-state')
    monkeypatch.setattr(key_value_store, 'set_value', AsyncMock(side_effect=RuntimeError('store is on fire')))

    with pytest.raises(RuntimeError, match='store is on fire'):
        await loader.persist_state()
