import asyncio
import gzip
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

from crawlee import RequestOptions, service_locator
from crawlee._types import BasicCrawlingContext
from crawlee._utils.sitemap import DEFAULT_MAX_DEPTH
from crawlee.crawlers import BasicCrawler
from crawlee.events import EventManager
from crawlee.events._types import Event, EventPersistStateData
from crawlee.http_clients import IHttpClient
from crawlee.http_clients._base import HttpResponse
from crawlee.request_loaders import RequestSourceStatus
from crawlee.request_loaders._sitemap_request_loader import SitemapRequestLoader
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


def finished(readiness: RequestSourceStatus) -> bool:
    """Tell whether a loader reported that every request has been handled."""
    return readiness.status == 'finished'


def compress_gzip(data: str) -> bytes:
    """Compress a string using gzip."""
    return gzip.compress(data.encode())


async def test_nested_sitemaps_load_concurrently() -> None:
    """Two children can load together, with the third waiting for a slot and repeated children fetched once."""
    root = f'{DEFAULT_URL}index.xml'
    children = [f'{DEFAULT_URL}{i}.xml' for i in range(3)]
    entries = ''.join(f'<sitemap><loc>{url}</loc></sitemap>' for url in [*children, children[0]])
    index = f'<sitemapindex>{entries}</sitemapindex>'.encode()
    responses, _ = make_status_stream_client(
        {
            root: [(200, index)],
            **{url: [(200, b'<urlset/>')] for url in children},
        }
    )
    release = asyncio.Event()

    async def send_request(url: str, **kwargs: Any) -> HttpResponse:
        if url != root:
            await release.wait()
        return await responses.send_request(url, **kwargs)

    client = AsyncMock(spec=IHttpClient)
    client.send_request.side_effect = send_request
    async with SitemapRequestLoader([root], http_client=client, concurrency=2) as loader:
        assert await poll_until_condition(lambda: client.send_request.await_count, lambda n: n >= 3) == 3
        assert not await loader.is_sitemap_fully_loaded()
        release.set()
        assert await loader.fetch_next_request() is None
        assert await loader.is_sitemap_fully_loaded()

    assert [call.args[0] for call in client.send_request.await_args_list] == [root, *children]


async def test_concurrent_sitemaps_resume_with_a_shared_buffer() -> None:
    """A single free slot admits one URL, and a restart resumes every interrupted sitemap."""
    sitemaps = [f'{DEFAULT_URL}{i}.xml' for i in range(3)]
    client, attempts = make_status_stream_client(
        {url: [(200, get_basic_sitemap(url=f'{DEFAULT_URL}{i}/').encode())] for i, url in enumerate(sitemaps)}
    )
    async with SitemapRequestLoader(sitemaps, http_client=client, concurrency=3, max_buffer_size=1) as loader:
        assert await poll_until_condition(lambda: len(attempts), lambda n: n == 3) == 3
        first = await loader.fetch_next_request()
        assert first is not None
        await loader.mark_request_as_handled(first)
        assert await poll_until_condition(loader.get_pending_count) == 1
        second = await loader.fetch_next_request()
        assert second is not None
        await loader.mark_request_as_handled(second)
        await loader.abort_loading()
        assert await loader.get_pending_count() == 0
        assert not await loader.is_sitemap_fully_loaded()

    seen = [first.url, second.url]
    async with SitemapRequestLoader(sitemaps, http_client=client, concurrency=2) as restored:
        while request := await restored.fetch_next_request():
            seen.append(request.url)
            await restored.mark_request_as_handled(request)

        assert await restored.get_handled_count() == await restored.get_total_count() == 15
        assert len(set(seen)) == 15
        assert await restored.is_sitemap_fully_loaded()


async def test_invalid_sitemap_concurrency() -> None:
    """A non-positive concurrency would leave the loader waiting forever."""
    with pytest.raises(ValueError, match='concurrency'):
        SitemapRequestLoader([], http_client=AsyncMock(spec=IHttpClient), concurrency=0)


async def test_resume_single_sitemap_record(key_value_store: KeyValueStore) -> None:
    """A saved single-source progress record skips pages that the previous loader already emitted."""
    source = f'{DEFAULT_URL}sitemap.xml'
    await key_value_store.set_value(
        'sitemap-state',
        {
            'urlQueue': [],
            'pendingSitemapUrls': [],
            'inProgressSitemapUrl': source,
            'currentSitemapProcessedUrls': [DEFAULT_URL],
            'totalCount': 1,
            'handledCount': 1,
        },
    )
    client, _ = make_status_stream_client({source: [(200, get_basic_sitemap().encode())]})
    async with SitemapRequestLoader([source], http_client=client, persist_state_key='sitemap-state') as loader:
        assert await poll_until_condition(loader.is_sitemap_fully_loaded)
        assert await loader.get_pending_count() == 4
        assert await loader.get_total_count() == 5


async def test_nested_sitemap_chain_bounded_by_max_depth() -> None:
    """A malicious endless chain of unique nested sitemaps is followed only up to the default max depth."""
    fetched: list[str] = []

    async def send_request(url: str, **_kwargs: Any) -> HttpResponse:
        fetched.append(url)
        index = int(url.removesuffix('.xml').rsplit('-', 1)[-1])
        # Every sitemap is an index pointing at the next unique URL, so only the depth cap can stop the chain.
        next_sitemap = f'{DEFAULT_URL}sitemap-{index + 1}.xml'
        body = f'<sitemapindex><sitemap><loc>{next_sitemap}</loc></sitemap></sitemapindex>'.encode()

        async def read_stream() -> 'AsyncIterator[bytes]':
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
