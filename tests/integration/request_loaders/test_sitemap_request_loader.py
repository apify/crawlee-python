from __future__ import annotations

import asyncio
import base64
import re
from typing import TYPE_CHECKING
from unittest.mock import patch

from crawlee import CrawlingRequest, Glob
from crawlee.request_loaders._sitemap_request_loader import SitemapRequestLoader
from tests._utils import (
    get_basic_results,
    get_basic_sitemap,
    poll_until_condition,
)

if TYPE_CHECKING:
    from yarl import URL

    from crawlee import RequestOptions, RequestTransformAction
    from crawlee._types import JsonSerializable
    from crawlee.http_clients._base import BaseHttpClient
    from crawlee.request_loaders import RequestSourceStatus
    from crawlee.storages import KeyValueStore


def finished(readiness: RequestSourceStatus) -> bool:
    """Tell whether a loader reported that every request has been handled."""
    return readiness.status == 'finished'


def encode_base64(data: bytes) -> str:
    """Encode bytes to a base64 string."""
    return base64.b64encode(data).decode('utf-8')


async def test_sitemap_traversal(server_url: URL, http_client: BaseHttpClient) -> None:
    sitemap_url = (server_url / 'sitemap.xml').with_query(
        base64=encode_base64(get_basic_sitemap(url=server_url).encode())
    )
    sitemap_loader = SitemapRequestLoader([str(sitemap_url)], http_client=http_client, enqueue_strategy='all')

    while not finished(await sitemap_loader.check_readiness()):
        item = await sitemap_loader.fetch_next_request()

        if item:
            await sitemap_loader.mark_request_as_handled(item)

    assert (await sitemap_loader.check_readiness()).status == 'finished'
    assert await sitemap_loader.get_total_count() == 5
    assert await sitemap_loader.get_handled_count() == 5


async def test_readiness_during_traversal(server_url: URL, http_client: BaseHttpClient) -> None:
    """Test that the loader waits for fetched requests and finishes once they're all handled."""
    sitemap_url = (server_url / 'sitemap.xml').with_query(
        base64=encode_base64(get_basic_sitemap(url=server_url).encode())
    )
    sitemap_loader = SitemapRequestLoader([str(sitemap_url)], http_client=http_client, enqueue_strategy='all')

    items = []

    for _ in range(5):
        item = await sitemap_loader.fetch_next_request()
        assert item is not None
        assert not finished(await sitemap_loader.check_readiness())
        items.append(item)

    assert (await sitemap_loader.check_readiness()).status == 'waiting'

    for item in items:
        await sitemap_loader.mark_request_as_handled(item)

    assert (await sitemap_loader.check_readiness()).status != 'ready'
    assert finished(await poll_until_condition(sitemap_loader.check_readiness, finished))


async def test_fetch_none_while_in_progress(server_url: URL, http_client: BaseHttpClient) -> None:
    """Test that a fetch after the last URL returns `None` while that URL is still in progress."""
    sitemap_url = (server_url / 'sitemap.xml').with_query(
        base64=encode_base64(get_basic_sitemap(url=server_url).encode())
    )
    sitemap_loader = SitemapRequestLoader([str(sitemap_url)], http_client=http_client, enqueue_strategy='all')

    for _ in range(5):
        assert await sitemap_loader.fetch_next_request() is not None

    assert await asyncio.wait_for(sitemap_loader.fetch_next_request(), timeout=5) is None
    assert (await sitemap_loader.check_readiness()).status == 'waiting'


async def test_pending_count_during_traversal(server_url: URL, http_client: BaseHttpClient) -> None:
    """Test that the pending count covers the queued URLs and the ones in progress."""
    sitemap_url = (server_url / 'sitemap.xml').with_query(
        base64=encode_base64(get_basic_sitemap(url=server_url).encode())
    )
    sitemap_loader = SitemapRequestLoader([str(sitemap_url)], http_client=http_client, enqueue_strategy='all')

    first = await sitemap_loader.fetch_next_request()
    second = await sitemap_loader.fetch_next_request()
    assert first is not None
    assert second is not None
    await sitemap_loader.mark_request_as_handled(first)

    assert await poll_until_condition(sitemap_loader.get_total_count, lambda count: count == 5) == 5
    assert await sitemap_loader.get_pending_count() == 4


async def test_abort_sitemap_loading(server_url: URL, http_client: BaseHttpClient) -> None:
    sitemap_url = (server_url / 'sitemap.xml').with_query(
        base64=encode_base64(get_basic_sitemap(url=server_url).encode())
    )
    sitemap_loader = SitemapRequestLoader(
        [str(sitemap_url)], max_buffer_size=2, http_client=http_client, enqueue_strategy='all'
    )

    item = await sitemap_loader.fetch_next_request()
    assert item is not None
    await sitemap_loader.mark_request_as_handled(item)

    assert (await sitemap_loader.check_readiness()).status == 'ready'

    await sitemap_loader.abort_loading()

    item = await sitemap_loader.fetch_next_request()
    assert item is not None
    await sitemap_loader.mark_request_as_handled(item)

    assert (await sitemap_loader.check_readiness()).status == 'finished'


async def test_create_persist_state_for_sitemap_loading(
    server_url: URL, http_client: BaseHttpClient, key_value_store: KeyValueStore
) -> None:
    sitemap_url = (server_url / 'sitemap.xml').with_query(
        base64=encode_base64(get_basic_sitemap(url=server_url).encode())
    )
    persist_key = 'create_persist_state'
    sitemap_loader = SitemapRequestLoader(
        [str(sitemap_url)], http_client=http_client, persist_state_key=persist_key, enqueue_strategy='all'
    )
    assert not finished(await sitemap_loader.check_readiness())

    await sitemap_loader.close()

    state_data = await key_value_store.get_value(persist_key)

    assert state_data is not None
    assert state_data['handledCount'] == 0


async def test_data_persistence_for_sitemap_loading(
    server_url: URL, http_client: BaseHttpClient, key_value_store: KeyValueStore
) -> None:
    sitemap_url = (server_url / 'sitemap.xml').with_query(
        base64=encode_base64(get_basic_sitemap(url=server_url).encode())
    )
    persist_key = 'data_persist_state'
    sitemap_loader = SitemapRequestLoader(
        [str(sitemap_url)], http_client=http_client, persist_state_key=persist_key, enqueue_strategy='all'
    )

    # Give time to load.
    await poll_until_condition(
        sitemap_loader.check_readiness, lambda readiness: readiness.status == 'ready', timeout=10
    )

    await sitemap_loader.close()

    state_data = await key_value_store.get_value(persist_key)

    assert state_data is not None
    assert state_data['handledCount'] == 0
    assert state_data['totalCount'] == 5
    assert len(state_data['urlQueue']) == 5


async def test_recovery_data_persistence_for_sitemap_loading(
    server_url: URL, http_client: BaseHttpClient, key_value_store: KeyValueStore
) -> None:
    sitemap_url = (server_url / 'sitemap.xml').with_query(
        base64=encode_base64(get_basic_sitemap(url=server_url).encode())
    )
    persist_key = 'recovery_persist_state'
    sitemap_loader = SitemapRequestLoader(
        [str(sitemap_url)], http_client=http_client, persist_state_key=persist_key, enqueue_strategy='all'
    )

    item = await sitemap_loader.fetch_next_request()

    assert item is not None
    await sitemap_loader.mark_request_as_handled(item)

    await sitemap_loader.close()

    state_data = await key_value_store.get_value(persist_key)

    assert state_data is not None
    next_item_in_kvs = state_data['urlQueue'][0]

    sitemap_loader = SitemapRequestLoader(
        [str(sitemap_url)], http_client=http_client, persist_state_key=persist_key, enqueue_strategy='all'
    )

    item = await sitemap_loader.fetch_next_request()

    assert item is not None
    assert item.url == next_item_in_kvs


async def test_transform_request_function(server_url: URL, http_client: BaseHttpClient) -> None:
    sitemap_url = (server_url / 'sitemap.xml').with_query(
        base64=encode_base64(get_basic_sitemap(url=server_url).encode())
    )

    def transform_request(request_options: RequestOptions) -> RequestOptions | RequestTransformAction:
        user_data: dict[str, JsonSerializable] = {'transformed': True}
        request_options['user_data'] = user_data
        return request_options

    sitemap_loader = SitemapRequestLoader(
        [str(sitemap_url)],
        http_client=http_client,
        transform_request_function=transform_request,
        enqueue_strategy='all',
    )

    extracted_urls = set()

    while not finished(await sitemap_loader.check_readiness()):
        request = await sitemap_loader.fetch_next_request()

        if request:
            assert request.user_data.get('transformed') is True

            extracted_urls.add(request.url)

            await sitemap_loader.mark_request_as_handled(request)

    assert len(extracted_urls) == 5
    assert extracted_urls == get_basic_results(server_url)


async def test_transform_request_function_with_skip(server_url: URL, http_client: BaseHttpClient) -> None:
    sitemap_url = (server_url / 'sitemap.xml').with_query(
        base64=encode_base64(get_basic_sitemap(url=server_url).encode())
    )

    def transform_request(_request_options: RequestOptions) -> RequestOptions | RequestTransformAction:
        return 'skip'

    sitemap_loader = SitemapRequestLoader(
        [str(sitemap_url)],
        http_client=http_client,
        transform_request_function=transform_request,
        enqueue_strategy='all',
    )

    while not finished(await sitemap_loader.check_readiness()):
        request = await sitemap_loader.fetch_next_request()

        if request:
            await sitemap_loader.mark_request_as_handled(request)

    # Even though the sitemap had URLs, all were skipped, so the loader should be empty and finished with
    # 0 handled requests.
    assert (await sitemap_loader.check_readiness()).status == 'finished'
    assert await sitemap_loader.get_total_count() == 0
    assert await sitemap_loader.get_handled_count() == 0


async def test_sitemap_loader_to_tandem(
    server_url: URL,
    http_client: BaseHttpClient,
) -> None:
    sitemap_url = (server_url / 'sitemap.xml').with_query(
        base64=encode_base64(get_basic_sitemap(url=server_url).encode())
    )

    sitemap_loader = SitemapRequestLoader([str(sitemap_url)], http_client=http_client, enqueue_strategy='all')
    request_manager = await sitemap_loader.to_tandem()

    while not finished(await sitemap_loader.check_readiness()):
        request = await request_manager.fetch_next_request()

        if request:
            await request_manager.mark_request_as_handled(request)

    assert (await sitemap_loader.check_readiness()).status == 'finished'

    assert (await request_manager.check_readiness()).status == 'finished'


async def test_sitemap_loader_to_tandem_with_request_dropped(
    server_url: URL,
    http_client: BaseHttpClient,
) -> None:
    sitemap_url = (server_url / 'sitemap.xml').with_query(
        base64=encode_base64(get_basic_sitemap(url=server_url).encode())
    )

    sitemap_loader = SitemapRequestLoader(
        [str(sitemap_url)],
        http_client=http_client,
        enqueue_strategy='all',
    )
    request_manager = await sitemap_loader.to_tandem()

    with patch.object(
        request_manager._read_write_manager, 'add_request', side_effect=Exception('Failed to add request')
    ):
        while not finished(await sitemap_loader.check_readiness()):
            request = await request_manager.fetch_next_request()

            if request:
                await request_manager.mark_request_as_handled(request)

        assert (await sitemap_loader.check_readiness()).status == 'finished'

        assert (await request_manager.check_readiness()).status == 'finished'


def _make_urlset(urls: list[str]) -> str:
    """Build a `<urlset>` sitemap XML containing the given URLs."""
    url_blocks = '\n'.join(f'<url><loc>{url}</loc></url>' for url in urls)
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
        f'{url_blocks}\n'
        '</urlset>'
    )


def _make_sitemapindex(sitemap_urls: list[str]) -> str:
    """Build a `<sitemapindex>` XML pointing at the given nested sitemap URLs."""
    sitemap_blocks = '\n'.join(f'<sitemap><loc>{url}</loc></sitemap>' for url in sitemap_urls)
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
        f'{sitemap_blocks}\n'
        '</sitemapindex>'
    )


async def test_sitemap_loader_filters_cross_host_urls(server_url: URL, http_client: BaseHttpClient) -> None:
    """Default strategy `same-hostname` filters out content URLs that are not on the sitemap's host."""
    same_host_url = str(server_url / 'page')
    cross_host_url = 'http://other.test/payload'
    sitemap_content = _make_urlset([same_host_url, cross_host_url])
    sitemap_url = (server_url / 'sitemap.xml').with_query(base64=encode_base64(sitemap_content.encode()))

    loader = SitemapRequestLoader([str(sitemap_url)], http_client=http_client)

    fetched: list[str] = []
    while not finished(await loader.check_readiness()):
        request = await loader.fetch_next_request()
        if request is not None:
            fetched.append(request.url)
            await loader.mark_request_as_handled(request)

    assert fetched == [same_host_url]


async def test_sitemap_loader_filters_cross_host_nested_sitemap(server_url: URL, http_client: BaseHttpClient) -> None:
    """Nested `<sitemap><loc>` entries on a different host are dropped before fetching them."""
    child_content = _make_urlset([str(server_url / 'inner')])
    same_host_child_url = str((server_url / 'sitemap.xml').with_query(base64=encode_base64(child_content.encode())))
    cross_host_child_url = 'http://other.test/child.xml'
    index_content = _make_sitemapindex([same_host_child_url, cross_host_child_url])
    index_url = str((server_url / 'sitemap.xml').with_query(base64=encode_base64(index_content.encode())))

    loader = SitemapRequestLoader([index_url], http_client=http_client)

    fetched: list[str] = []
    while not finished(await loader.check_readiness()):
        request = await loader.fetch_next_request()
        if request is not None:
            fetched.append(request.url)
            await loader.mark_request_as_handled(request)

    assert fetched == [str(server_url / 'inner')]


async def test_sitemap_loader_stamps_request_enqueue_strategy(server_url: URL, http_client: BaseHttpClient) -> None:
    """Emitted `Request` objects carry the loader's enqueue strategy so redirects are policed downstream."""
    same_host_url = str(server_url / 'page')
    sitemap_content = _make_urlset([same_host_url])
    sitemap_url = (server_url / 'sitemap.xml').with_query(base64=encode_base64(sitemap_content.encode()))

    loader = SitemapRequestLoader([str(sitemap_url)], http_client=http_client, enqueue_strategy='same-domain')
    request = await loader.fetch_next_request()
    assert request is not None
    assert CrawlingRequest.from_request(request).enqueue_strategy == 'same-domain'
    await loader.mark_request_as_handled(request)


async def test_sitemap_loader_strategy_all_disables_filtering(server_url: URL, http_client: BaseHttpClient) -> None:
    """Passing `enqueue_strategy='all'` keeps the pre-fix permissive behavior for opt-in callers."""
    cross_host_url = 'http://other.test/payload'
    sitemap_content = _make_urlset([cross_host_url])
    sitemap_url = (server_url / 'sitemap.xml').with_query(base64=encode_base64(sitemap_content.encode()))

    loader = SitemapRequestLoader([str(sitemap_url)], http_client=http_client, enqueue_strategy='all')

    fetched: list[str] = []
    while not finished(await loader.check_readiness()):
        request = await loader.fetch_next_request()
        if request is not None:
            fetched.append(request.url)
            await loader.mark_request_as_handled(request)

    assert fetched == [cross_host_url]


async def test_sitemap_loader_drops_non_http_scheme_under_strategy_all(
    server_url: URL, http_client: BaseHttpClient
) -> None:
    """Even with `enqueue_strategy='all'`, sitemap entries with non-http(s) schemes are dropped."""
    http_url = 'http://other.test/page'
    sitemap_content = _make_urlset(
        [http_url, 'mailto:foo@bar.com', 'javascript:alert(1)', 'ftp://example.com/file.txt']
    )
    sitemap_url = (server_url / 'sitemap.xml').with_query(base64=encode_base64(sitemap_content.encode()))

    loader = SitemapRequestLoader([str(sitemap_url)], http_client=http_client, enqueue_strategy='all')

    fetched: list[str] = []
    while not finished(await loader.check_readiness()):
        request = await loader.fetch_next_request()
        if request is not None:
            fetched.append(request.url)
            await loader.mark_request_as_handled(request)

    assert fetched == [http_url]


async def test_sitemap_loader_include_exclude_matching(server_url: URL, http_client: BaseHttpClient) -> None:
    """An `include` regex may match anywhere in the URL, and an `exclude` glob matches regardless of casing."""
    kept_url = str(server_url / 'products' / '1')
    excluded_url = str(server_url / 'products' / 'Archive' / '2')
    not_included_url = str(server_url / 'about')
    sitemap_content = _make_urlset([kept_url, excluded_url, not_included_url])
    sitemap_url = (server_url / 'sitemap.xml').with_query(base64=encode_base64(sitemap_content.encode()))

    loader = SitemapRequestLoader(
        [str(sitemap_url)],
        http_client=http_client,
        include=[re.compile(r'/products/')],
        exclude=[Glob(str(server_url / 'products' / 'archive' / '**'))],
    )

    fetched: list[str] = []
    while not finished(await loader.check_readiness()):
        request = await loader.fetch_next_request()
        if request is not None:
            fetched.append(request.url)
            await loader.mark_request_as_handled(request)

    assert fetched == [kept_url]
