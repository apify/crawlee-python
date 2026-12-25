import asyncio
import gzip
import logging
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock, MagicMock, Mock, patch
from xml.sax.expatreader import ExpatParser
from xml.sax.saxutils import escape

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from crawlee._utils.sitemap import (
    COMMON_SITEMAP_PATHS,
    DEFAULT_MAX_DEPTH,
    NestedSitemap,
    ParseSitemapOptions,
    Sitemap,
    SitemapSource,
    _TxtSitemapParser,
    _XMLSaxSitemapHandler,
    _XmlSitemapParser,
    discover_valid_sitemaps,
    parse_sitemap,
)
from crawlee._utils.urls import filter_url
from crawlee.http_clients import IHttpClient
from crawlee.http_clients._base import HttpResponse
from tests._utils import (
    DEFAULT_URL,
    get_basic_results,
    get_basic_sitemap,
    make_status_stream_client,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable


def _make_mock_client(url_map: dict[str, tuple[int, bytes]]) -> AsyncMock:
    async def send_request(url: str, **_kwargs: Any) -> HttpResponse:
        status, body = 404, b''
        for pattern, (s, b) in url_map.items():
            if pattern in url:
                status, body = s, b
                break
        response = MagicMock(spec=HttpResponse)
        response.status_code = status
        response.read = AsyncMock(return_value=body)
        return response

    client = AsyncMock(spec=IHttpClient)
    client.send_request.side_effect = send_request
    return client


def _make_flaky_stream_client(body: bytes, *, fail_times: int) -> tuple[AsyncMock, list[int]]:
    """Create a mock client whose `send_request` fails with a network error for the first `fail_times` calls."""
    attempts: list[int] = []

    async def send_request(_url: str, **_kwargs: Any) -> HttpResponse:
        attempt = len(attempts) + 1
        attempts.append(attempt)
        if attempt <= fail_times:
            raise ConnectionError(f'Network error on attempt {attempt}')

        async def read_stream() -> 'AsyncIterator[bytes]':
            yield body

        response = MagicMock(spec=HttpResponse)
        response.status_code = 200
        response.headers = {'content-type': 'application/xml; charset=utf-8'}
        response.read_stream = read_stream
        return cast('HttpResponse', response)

    client = AsyncMock(spec=IHttpClient)
    client.send_request.side_effect = send_request
    return client, attempts


def _make_stream_client(
    body_for_url: 'Callable[[str], bytes]', *, chunk_size: int | None = None
) -> tuple[AsyncMock, list[str]]:
    """Create a mock client whose `send_request` serves `body_for_url(url)` and records fetched URLs.

    The body is served in chunks of `chunk_size` bytes, or in a single chunk when `chunk_size` is `None`.
    """
    fetched: list[str] = []

    async def send_request(url: str, **_kwargs: Any) -> HttpResponse:
        fetched.append(url)

        async def read_stream() -> 'AsyncIterator[bytes]':
            body = body_for_url(url)
            if chunk_size is None:
                yield body
                return
            for start in range(0, len(body), chunk_size):
                yield body[start : start + chunk_size]

        response = MagicMock(spec=HttpResponse)
        response.status_code = 200
        response.headers = {'content-type': 'application/xml; charset=utf-8'}
        response.read_stream = read_stream
        return cast('HttpResponse', response)

    client = AsyncMock(spec=IHttpClient)
    client.send_request.side_effect = send_request
    return client, fetched


def compress_gzip(data: str) -> bytes:
    """Compress a string using gzip."""
    return gzip.compress(data.encode())


async def test_sitemap_from_string() -> None:
    """Test creating a Sitemap instance from an XML string."""
    sitemap = await Sitemap.from_xml_string(get_basic_sitemap())

    assert len(sitemap.urls) == 5
    assert set(sitemap.urls) == get_basic_results()


async def test_sitemap_from_string_keeps_cross_host_without_sitemap_url() -> None:
    """Without `sitemap_url` there is no origin to filter against, so all URLs are kept."""
    sitemap = await Sitemap.from_xml_string(get_basic_sitemap(url='https://other.com/'))

    assert set(sitemap.urls) == get_basic_results('https://other.com/')


async def test_sitemap_from_string_keeps_same_host_with_sitemap_url() -> None:
    """URLs on the sitemap's own host survive the default `same-hostname` filter."""
    sitemap = await Sitemap.from_xml_string(
        get_basic_sitemap(),
        sitemap_url=f'{DEFAULT_URL}sitemap.xml',
    )

    assert set(sitemap.urls) == get_basic_results()


async def test_sitemap_from_string_filters_cross_host_with_sitemap_url() -> None:
    """`from_xml_string` opts into host filtering when `sitemap_url` is given."""
    sitemap = await Sitemap.from_xml_string(
        get_basic_sitemap(url='https://other.com/'),
        sitemap_url=f'{DEFAULT_URL}sitemap.xml',
    )

    assert sitemap.urls == []


async def test_sitemap_from_string_allows_cross_host_with_strategy_all() -> None:
    """`enqueue_strategy='all'` disables host filtering for raw string sitemaps too."""
    sitemap = await Sitemap.from_xml_string(
        get_basic_sitemap(url='https://other.com/'),
        sitemap_url=f'{DEFAULT_URL}sitemap.xml',
        parse_sitemap_options={'enqueue_strategy': 'all'},
    )

    assert set(sitemap.urls) == get_basic_results('https://other.com/')


async def test_raw_source_with_url_uses_it_as_origin() -> None:
    """A raw source with a known URL reports it as `origin_sitemap_url` instead of a `raw://` identifier."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    items = [
        item async for item in parse_sitemap([{'type': 'raw', 'content': get_basic_sitemap(), 'url': sitemap_url}])
    ]

    assert len(items) == 5
    assert all(item.origin_sitemap_url == sitemap_url for item in items)


async def test_raw_source_without_url_uses_content_hash_as_origin() -> None:
    """A raw source without a URL reports a consistent content-derived `raw://` identifier as `origin_sitemap_url`."""
    items = [item async for item in parse_sitemap([{'type': 'raw', 'content': get_basic_sitemap()}])]

    assert len(items) == 5
    origin = items[0].origin_sitemap_url
    assert origin is not None
    assert origin.startswith('raw://')
    assert all(item.origin_sitemap_url == origin for item in items)


async def test_raw_source_content_hashed_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """The `raw://` origin of a raw source is computed once per source."""
    sha256_mock = Mock(wraps=sha256)
    monkeypatch.setattr('crawlee._utils.sitemap.sha256', sha256_mock)

    items = [item async for item in parse_sitemap([{'type': 'raw', 'content': get_basic_sitemap()}])]

    assert len(items) == 5
    assert sha256_mock.call_count == 1


async def test_malformed_sitemap_keeps_urls() -> None:
    """A parse error must not discard the URLs collected before it."""
    malformed = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
        f'<url><loc>{DEFAULT_URL}first</loc></url>\n'
        f'<url><loc>{DEFAULT_URL}second</loc></url>\n'
        f'<url><loc>{DEFAULT_URL}third</loc></mismatched>\n'
        '</urlset>'
    )

    sitemap = await Sitemap.from_xml_string(malformed)

    assert sitemap.urls == [f'{DEFAULT_URL}first', f'{DEFAULT_URL}second']


@pytest.mark.parametrize(
    'unparsable_url',
    [
        pytest.param('http://not-exists.com:99999/page', id='port-out-of-range'),
        pytest.param('http://[::1', id='unclosed-ipv6-bracket'),
        pytest.param('http://xn--a.com/', id='invalid-idna-host'),
        pytest.param('http://[]@', id='empty-host-after-bracketed-userinfo'),
    ],
)
async def test_unparsable_url_does_not_drop_rest_of_sitemap(unparsable_url: str) -> None:
    """A URL that cannot be parsed is skipped, and the sitemap is fetched once with all its other URLs kept."""
    urls = ['http://not-exists.com/a', unparsable_url, 'http://not-exists.com/b']
    entries = ''.join(f'<url><loc>{url}</loc></url>' for url in urls)
    content = f'<?xml version="1.0" encoding="UTF-8"?><urlset>{entries}</urlset>'
    client, fetched = _make_stream_client(lambda _url: content.encode())

    sitemap = await Sitemap.load('http://not-exists.com/sitemap.xml', client)

    assert sitemap.urls == ['http://not-exists.com/a', 'http://not-exists.com/b']
    assert fetched == ['http://not-exists.com/sitemap.xml']


async def test_sitemap_fetch_retries_on_transient_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Transient fetch errors are retried up to `sitemap_retries` times before giving up."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    client, attempts = _make_flaky_stream_client(get_basic_sitemap().encode(), fail_times=2)

    items = [item async for item in parse_sitemap([{'type': 'url', 'url': f'{DEFAULT_URL}sitemap.xml'}], client)]

    assert len(attempts) == 3
    assert {item.loc for item in items} == get_basic_results()


async def test_sitemap_fetch_raises_after_retries_exhausted(monkeypatch: pytest.MonkeyPatch) -> None:
    """A persistent fetch error is raised to the caller once all retries are exhausted."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    client, attempts = _make_flaky_stream_client(get_basic_sitemap().encode(), fail_times=10)

    with pytest.raises(ConnectionError):
        _ = [item async for item in parse_sitemap([{'type': 'url', 'url': f'{DEFAULT_URL}sitemap.xml'}], client)]

    assert len(attempts) == 4


async def test_sitemap_fetch_retries_retryable_http_status(monkeypatch: pytest.MonkeyPatch) -> None:
    """Retryable HTTP errors are retried before parsing a successful response."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, attempts = make_status_stream_client(
        {sitemap_url: [(503, b''), (503, b''), (200, get_basic_sitemap().encode())]}
    )

    items = [item async for item in parse_sitemap([{'type': 'url', 'url': sitemap_url}], client)]

    assert attempts == [503, 503, 200]
    assert {item.loc for item in items} == get_basic_results()


async def test_sitemap_fetch_skips_http_error_after_retries_exhausted(monkeypatch: pytest.MonkeyPatch) -> None:
    """A persistent retryable HTTP error is skipped once retries are exhausted."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, attempts = make_status_stream_client({sitemap_url: [(503, b'')]})

    items = [item async for item in parse_sitemap([{'type': 'url', 'url': sitemap_url}], client)]

    assert attempts == [503, 503, 503, 503]
    assert items == []


async def test_sitemap_fetch_does_not_retry_terminal_http_status() -> None:
    """Terminal HTTP errors are skipped without parsing their response body or retrying."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, attempts = make_status_stream_client({sitemap_url: [(404, get_basic_sitemap().encode())]})

    items = [item async for item in parse_sitemap([{'type': 'url', 'url': sitemap_url}], client)]

    assert attempts == [404]
    assert items == []


async def test_sitemap_fetch_skips_redirect_without_retry() -> None:
    """Redirect responses that reach the parser are skipped without retrying."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, attempts = make_status_stream_client({sitemap_url: [(302, get_basic_sitemap().encode())]})

    items = [item async for item in parse_sitemap([{'type': 'url', 'url': sitemap_url}], client)]

    assert attempts == [302]
    assert items == []


async def test_sitemap_fetch_does_not_retry_too_many_requests() -> None:
    """429 is not retried on the session-less sitemap fetch path."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, attempts = make_status_stream_client({sitemap_url: [(429, b'')]})

    items = [item async for item in parse_sitemap([{'type': 'url', 'url': sitemap_url}], client)]

    assert attempts == [429]
    assert items == []


async def test_sitemap_partial_http_failure_keeps_healthy_source() -> None:
    """An HTTP failure in one source does not discard URLs from another source."""
    healthy_url = f'{DEFAULT_URL}sitemap.xml'
    missing_url = f'{DEFAULT_URL}missing.xml'
    client, attempts = make_status_stream_client(
        {
            healthy_url: [(200, get_basic_sitemap().encode())],
            missing_url: [(404, b'')],
        }
    )
    sources: list[SitemapSource] = [
        {'type': 'url', 'url': healthy_url},
        {'type': 'url', 'url': missing_url},
    ]

    items = [item async for item in parse_sitemap(sources, client)]

    assert attempts == [200, 404]
    assert {item.loc for item in items} == get_basic_results()


async def test_sitemap_partial_fetch_failure_keeps_healthy_source(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fetch exception in one source is suppressed when another source succeeds."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    client, attempts = _make_flaky_stream_client(get_basic_sitemap().encode(), fail_times=4)
    sources: list[SitemapSource] = [
        {'type': 'url', 'url': f'{DEFAULT_URL}broken.xml'},
        {'type': 'url', 'url': f'{DEFAULT_URL}sitemap.xml'},
    ]

    items = [item async for item in parse_sitemap(sources, client)]

    assert len(attempts) == 5
    assert {item.loc for item in items} == get_basic_results()


async def test_sitemap_raw_source_success_suppresses_url_fetch_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failing URL source does not discard the URLs from a successful raw sibling source."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    broken_url = f'{DEFAULT_URL}broken.xml'
    client, _ = make_status_stream_client({broken_url: [ConnectionError('Network error')]})
    sources: list[SitemapSource] = [
        {'type': 'raw', 'content': get_basic_sitemap()},
        {'type': 'url', 'url': broken_url},
    ]

    items = [item async for item in parse_sitemap(sources, client)]

    assert {item.loc for item in items} == get_basic_results()


async def test_sitemap_skipped_source_does_not_hide_fetch_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """A skipped HTTP source does not count as success, so a sibling fetch error still raises."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    missing_url = f'{DEFAULT_URL}missing.xml'
    broken_url = f'{DEFAULT_URL}broken.xml'
    client, attempts = make_status_stream_client(
        {
            missing_url: [(404, b'')],
            broken_url: [ConnectionError('Network error')],
        }
    )
    sources: list[SitemapSource] = [
        {'type': 'url', 'url': missing_url},
        {'type': 'url', 'url': broken_url},
    ]

    with pytest.raises(ConnectionError, match='Network error'):
        _ = [item async for item in parse_sitemap(sources, client)]

    assert attempts == [404]


async def test_sitemap_raises_first_source_error_when_all_fail(monkeypatch: pytest.MonkeyPatch) -> None:
    """If every source fails with a real error, the first error is raised."""
    monkeypatch.setattr('crawlee._utils.sitemap.SITEMAP_RETRY_DELAY', 0)
    first_url = f'{DEFAULT_URL}first.xml'
    second_url = f'{DEFAULT_URL}second.xml'
    client, _ = make_status_stream_client(
        {
            first_url: [ConnectionError('first')],
            second_url: [OSError('second')],
        }
    )
    sources: list[SitemapSource] = [
        {'type': 'url', 'url': first_url},
        {'type': 'url', 'url': second_url},
    ]

    with pytest.raises(ConnectionError, match='first'):
        _ = [item async for item in parse_sitemap(sources, client)]


async def test_gzip_bomb_sitemap_truncated_at_size_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    """A gzip sitemap inflating past the size cap is truncated instead of being decompressed without bound."""
    monkeypatch.setattr('crawlee._utils.sitemap.MAX_SITEMAP_SIZE', 64 * 1024)
    total_urls = 20_000
    locs = ''.join(f'<url><loc>{DEFAULT_URL}page-{i}</loc></url>' for i in range(total_urls))
    # ~1 MB of XML arriving as a single small compressed chunk.
    bomb = compress_gzip(f'<urlset>{locs}</urlset>')

    client, _ = _make_stream_client(lambda _url: bomb)
    items = [item async for item in parse_sitemap([{'type': 'url', 'url': f'{DEFAULT_URL}sitemap.xml'}], client)]

    assert 0 < len(items) < total_urls


async def test_gzip_sitemap_stops_reading_after_member_end() -> None:
    """Trailing bytes after a complete gzip member must not be read; otherwise they accumulate unbounded."""
    member = compress_gzip(get_basic_sitemap())
    chunks_read = 0

    async def send_request(_url: str, **_kwargs: Any) -> HttpResponse:
        async def read_stream() -> 'AsyncIterator[bytes]':
            nonlocal chunks_read
            chunks_read += 1
            yield member
            # A malicious server would stream trailing junk forever; reading any of it is the bug.
            while True:
                chunks_read += 1
                yield b'\x00' * 65536

        response = MagicMock(spec=HttpResponse)
        response.status_code = 200
        response.headers = {'content-type': 'application/gzip'}
        response.read_stream = read_stream
        return cast('HttpResponse', response)

    client = AsyncMock(spec=IHttpClient)
    client.send_request.side_effect = send_request

    items = [item async for item in parse_sitemap([{'type': 'url', 'url': f'{DEFAULT_URL}sitemap.xml.gz'}], client)]

    assert {item.loc for item in items} == get_basic_results()
    # The member fits in the first chunk, so at most the first trailing chunk may be pulled before we stop.
    assert chunks_read <= 2


async def test_gzip_text_sitemap_parsed_by_extension_when_served_as_gzip() -> None:
    """A gzipped `.txt.gz` text sitemap served as `application/gzip` is parsed as text, not XML."""
    urls = {f'{DEFAULT_URL}page-{i}' for i in range(3)}
    body = compress_gzip('\n'.join(urls))

    async def send_request(_url: str, **_kwargs: Any) -> HttpResponse:
        async def read_stream() -> 'AsyncIterator[bytes]':
            yield body

        response = MagicMock(spec=HttpResponse)
        response.status_code = 200
        response.headers = {'content-type': 'application/gzip'}
        response.read_stream = read_stream
        return cast('HttpResponse', response)

    client = AsyncMock(spec=IHttpClient)
    client.send_request.side_effect = send_request

    items = [item async for item in parse_sitemap([{'type': 'url', 'url': f'{DEFAULT_URL}sitemap.txt.gz'}], client)]

    assert {item.loc for item in items} == urls


@pytest.mark.parametrize(
    ('compressed', 'chunk_size'),
    [
        pytest.param(False, None, id='plain'),
        pytest.param(True, None, id='gzip'),
        pytest.param(False, 1, id='split-across-chunks'),
    ],
)
async def test_text_sitemap_ignores_utf8_byte_order_mark(*, compressed: bool, chunk_size: int | None) -> None:
    """A UTF-8 byte order mark at the start of a text sitemap must not end up in the first URL."""
    urls = [f'{DEFAULT_URL}page-{i}' for i in range(3)]
    body = b'\xef\xbb\xbf' + '\n'.join(urls).encode()
    sitemap_url = f'{DEFAULT_URL}sitemap.txt{".gz" if compressed else ""}'
    client, _ = _make_stream_client(
        lambda _url: gzip.compress(body) if compressed else body,
        chunk_size=chunk_size,
    )

    items = [item async for item in parse_sitemap([{'type': 'url', 'url': sitemap_url}], client)]

    assert [item.loc for item in items] == urls


@pytest.mark.parametrize(
    'status_code',
    [
        pytest.param(200, id='parsed'),
        pytest.param(404, id='skipped'),
    ],
)
async def test_sitemap_response_closed(status_code: int) -> None:
    """Test that the response of a sitemap is closed, also when its status code skips reading the body."""

    async def read_stream() -> 'AsyncIterator[bytes]':
        yield get_basic_sitemap().encode()

    response = MagicMock(spec=HttpResponse)
    response.status_code = status_code
    response.headers = {'content-type': 'application/xml; charset=utf-8'}
    response.read_stream = read_stream
    client = AsyncMock(spec=IHttpClient)
    client.send_request.return_value = response

    [item async for item in parse_sitemap([{'type': 'url', 'url': f'{DEFAULT_URL}sitemap.xml'}], client)]

    response.__aexit__.assert_awaited_once()


async def test_nested_sitemaps_followed_only_to_default_max_depth() -> None:
    """A chain of unique nested sitemap URLs is followed only up to the default max depth."""
    chain_length = 3 * DEFAULT_MAX_DEPTH

    def body_for_url(url: str) -> bytes:
        index = int(url.removesuffix('.xml').rsplit('-', 1)[-1])
        if index >= chain_length:
            return f'<urlset><url><loc>{DEFAULT_URL}page</loc></url></urlset>'.encode()
        next_sitemap = f'{DEFAULT_URL}sitemap-{index + 1}.xml'
        return f'<sitemapindex><sitemap><loc>{next_sitemap}</loc></sitemap></sitemapindex>'.encode()

    client, fetched = _make_stream_client(body_for_url)
    _ = [item async for item in parse_sitemap([{'type': 'url', 'url': f'{DEFAULT_URL}sitemap-0.xml'}], client)]

    assert len(fetched) == DEFAULT_MAX_DEPTH + 1


async def test_duplicate_nested_sitemaps_fetched_once() -> None:
    """A nested sitemap listed several times, at several levels, is fetched only once."""
    children = {'sitemap-a.xml': 'sitemap-b.xml', 'sitemap-b.xml': 'sitemap-c.xml'}

    def body_for_url(url: str) -> bytes:
        child = children.get(url.removeprefix(DEFAULT_URL))
        if child is None:
            return f'<urlset><url><loc>{DEFAULT_URL}page</loc></url></urlset>'.encode()
        entry = f'<sitemap><loc>{DEFAULT_URL}{child}</loc></sitemap>'
        return f'<sitemapindex>{entry * 5}</sitemapindex>'.encode()

    client, fetched = _make_stream_client(body_for_url)
    items = [item async for item in parse_sitemap([{'type': 'url', 'url': f'{DEFAULT_URL}sitemap-a.xml'}], client)]

    assert fetched == [f'{DEFAULT_URL}sitemap-a.xml', f'{DEFAULT_URL}sitemap-b.xml', f'{DEFAULT_URL}sitemap-c.xml']
    assert [item.loc for item in items] == [f'{DEFAULT_URL}page']


async def test_duplicate_nested_sitemap_emitted_once() -> None:
    """A nested sitemap listed several times is emitted as a `NestedSitemap` only once."""
    index_url = f'{DEFAULT_URL}sitemap-index.xml'
    child_url = f'{DEFAULT_URL}sitemap-child.xml'

    def body_for_url(url: str) -> bytes:
        if url == child_url:
            return f'<urlset><url><loc>{DEFAULT_URL}page</loc></url></urlset>'.encode()
        entry = f'<sitemap><loc>{child_url}</loc></sitemap>'
        return f'<sitemapindex>{entry * 5}</sitemapindex>'.encode()

    client, _ = _make_stream_client(body_for_url)
    options = ParseSitemapOptions(emit_nested_sitemaps=True)
    items = [item async for item in parse_sitemap([{'type': 'url', 'url': index_url}], client, options=options)]

    assert [item.loc for item in items if isinstance(item, NestedSitemap)] == [child_url]


async def test_duplicate_initial_sources_fetched_once() -> None:
    """A sitemap URL given several times in the initial sources is fetched only once."""
    sitemap_url = f'{DEFAULT_URL}sitemap.xml'
    client, fetched = _make_stream_client(lambda _url: get_basic_sitemap().encode())
    sources: list[SitemapSource] = [{'type': 'url', 'url': sitemap_url}, {'type': 'url', 'url': sitemap_url}]
    items = [item async for item in parse_sitemap(sources, client)]

    assert fetched == [sitemap_url]
    assert len(items) == len(get_basic_results())


async def test_parse_sitemap_with_partial_options() -> None:
    """Test that missing keys in partial `ParseSitemapOptions` fall back to defaults."""
    options = ParseSitemapOptions(timeout=timedelta(seconds=10))
    items = [item async for item in parse_sitemap([{'type': 'raw', 'content': get_basic_sitemap()}], options=options)]

    assert {item.loc for item in items} == get_basic_results()


async def test_discover_sitemap_from_robots_txt() -> None:
    """Sitemap URL found in robots.txt is yielded."""
    robots_content = b'User-agent: *\nSitemap: http://example.com/custom-sitemap.xml'
    http_client = _make_mock_client({'robots.txt': (200, robots_content)})

    urls = [url async for url in discover_valid_sitemaps(['http://example.com/page'], http_client=http_client)]

    assert urls == ['http://example.com/custom-sitemap.xml']


async def test_discover_sitemap_continues_after_robots_txt_fetch_error() -> None:
    """A failed robots.txt fetch does not stop the discovery, and common paths are still checked."""
    http_client = _make_mock_client({'/sitemap.xml': (200, b'')})
    common_paths_send_request = http_client.send_request.side_effect

    async def send_request(url: str, **kwargs: Any) -> HttpResponse:
        if url.endswith('/robots.txt'):
            raise RuntimeError('The proxy failed.')
        return await common_paths_send_request(url, **kwargs)

    http_client.send_request.side_effect = send_request

    urls = [url async for url in discover_valid_sitemaps(['http://example.com/page'], http_client=http_client)]

    assert urls == ['http://example.com/sitemap.xml']


async def test_discover_sitemap_from_common_paths() -> None:
    """Sitemap is found at common paths when robots.txt has none."""
    http_client = _make_mock_client(
        {'/sitemap.xml': (200, b''), '/sitemap.txt': (200, b''), '/sitemap_index.xml': (200, b'')}
    )

    urls = [url async for url in discover_valid_sitemaps(['http://example.com/page'], http_client=http_client)]

    assert urls == [
        'http://example.com/sitemap.xml',
        'http://example.com/sitemap.txt',
        'http://example.com/sitemap_index.xml',
    ]


async def test_discover_sitemap_from_input_url() -> None:
    """Input URL that is already a sitemap is yielded directly without checking common paths."""
    http_client = _make_mock_client({'/sitemap.txt': (200, b'')})

    urls = [url async for url in discover_valid_sitemaps(['http://example.com/sitemap.xml'], http_client=http_client)]

    assert urls == ['http://example.com/sitemap.xml']


async def test_discover_sitemap_deduplication() -> None:
    """Sitemap URL found in robots.txt is not yielded again from common paths check."""
    robots_content = b'User-agent: *\nSitemap: http://example.com/sitemap.xml'
    http_client = _make_mock_client(
        {
            'robots.txt': (200, robots_content),
            '/sitemap.xml': (200, b''),
        }
    )

    urls = [url async for url in discover_valid_sitemaps(['http://example.com/page'], http_client=http_client)]

    assert urls == ['http://example.com/sitemap.xml']


async def test_discover_sitemaps_multiple_domains() -> None:
    """Sitemaps from multiple domains are all discovered."""
    http_client = _make_mock_client(
        {
            'domain-a.com/sitemap.xml': (200, b''),
            'domain-b.com/sitemap.xml': (200, b''),
        }
    )

    urls = [
        url
        async for url in discover_valid_sitemaps(
            ['http://domain-a.com/page', 'http://domain-b.com/page'],
            http_client=http_client,
        )
    ]

    assert set(urls) == {
        'http://domain-a.com/sitemap.xml',
        'http://domain-b.com/sitemap.xml',
    }


def test_xml_handler_resets_current_tag_on_end_element() -> None:
    """Closing a tracked tag resets the handler's current tag so stray text between elements is ignored."""
    handler = _XMLSaxSitemapHandler()
    handler.startElement('urlset', MagicMock())
    handler.startElement('url', MagicMock())
    handler.startElement('loc', MagicMock())
    handler.characters('https://example.com/')
    handler.endElement('loc')

    assert handler._current_tag is None

    # Stray text between elements must not be buffered.
    handler.characters('   stray text   ')
    assert handler._buffer == ['https://example.com/']


def test_xml_handler_joins_text_split_across_callbacks() -> None:
    """A text node delivered in many `characters()` callbacks is joined into one value."""
    handler = _XMLSaxSitemapHandler()
    handler.startElement('urlset', MagicMock())
    handler.startElement('url', MagicMock())
    handler.startElement('loc', MagicMock())
    handler.characters('  https://example.com/')
    for _ in range(1000):
        handler.characters('a')
    handler.characters('  ')
    handler.endElement('loc')
    handler.endElement('url')

    assert handler.items == [{'type': 'url', 'loc': 'https://example.com/' + 'a' * 1000}]


async def test_sitemap_with_entity_declaration_is_rejected(caplog: pytest.LogCaptureFixture) -> None:
    """A sitemap declaring an internal entity yields no URLs, so the entity is never expanded."""
    sitemap_xml = (
        '<?xml version="1.0"?>\n'
        '<!DOCTYPE urlset [<!ENTITY a "XXXXXXXXXX"><!ENTITY b "&a;&a;&a;&a;&a;&a;&a;&a;&a;&a;">]>\n'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        f'<url><loc>{DEFAULT_URL}&b;</loc></url>'
        '</urlset>'
    )

    with caplog.at_level(logging.WARNING):
        sitemap = await Sitemap.from_xml_string(sitemap_xml)

    assert sitemap.urls == []
    assert 'Entity declarations are not allowed in sitemaps' in caplog.text


@pytest.mark.parametrize(
    ('content', 'expected_urls'),
    [
        pytest.param(
            '<ns0:urlset xmlns:ns0="http://www.sitemaps.org/schemas/sitemap/0.9">'
            '<ns0:url><ns0:loc>https://example.com/a</ns0:loc></ns0:url>'
            '</ns0:urlset>',
            ['https://example.com/a'],
            id='prefixed-urlset',
        ),
        pytest.param(
            '<s:urlset xmlns:s="http://www.sitemaps.org/schemas/sitemap/0.9" '
            'xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            '<url><loc>https://example.com/a</loc></url>'
            '</s:urlset>',
            ['https://example.com/a'],
            id='prefixed-root-unprefixed-children',
        ),
        pytest.param(
            '<s:urlset xmlns:s="http://www.sitemaps.org/schemas/sitemap/0.9">'
            '<url><loc>https://example.com/a</loc></url>'
            '</s:urlset>',
            ['https://example.com/a'],
            id='prefixed-root-without-default-namespace',
        ),
        pytest.param(
            '<s:urlset xmlns:s="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns="">'
            '<url><loc>https://example.com/a</loc></url>'
            '</s:urlset>',
            ['https://example.com/a'],
            id='prefixed-root-empty-default-namespace',
        ),
        pytest.param(
            '<ns0:urlset xmlns:ns0="http://www.sitemaps.org/schemas/sitemap/0.9" '
            'xmlns:image="http://www.google.com/schemas/sitemap-image/1.1">'
            '<ns0:url><ns0:loc>https://example.com/a</ns0:loc>'
            '<image:image><image:loc>https://example.com/a.png</image:loc></image:image></ns0:url>'
            '</ns0:urlset>',
            ['https://example.com/a'],
            id='prefixed-urlset-extension-namespace-ignored',
        ),
        pytest.param(
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" '
            'xmlns:image="http://www.google.com/schemas/sitemap-image/1.1">'
            '<url><loc>https://example.com/a</loc>'
            '<image:image><image:loc>https://example.com/a.png</image:loc></image:image></url>'
            '</urlset>',
            ['https://example.com/a'],
            id='extension-namespace-ignored',
        ),
        pytest.param(
            '<ns0:urlset xmlns:ns0="http://www.sitemaps.org/schemas/sitemap/0.9" '
            'xmlns="http://www.google.com/schemas/sitemap-image/1.1">'
            '<ns0:url><ns0:loc>https://example.com/a</ns0:loc>'
            '<image><loc>https://example.com/a.png</loc></image></ns0:url>'
            '</ns0:urlset>',
            ['https://example.com/a'],
            id='prefixed-root-extension-default-namespace-ignored',
        ),
        pytest.param(
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" '
            'xmlns:sm="http://www.sitemaps.org/schemas/sitemap/0.9">'
            '<sm:url><sm:loc>https://example.com/a</sm:loc></sm:url>'
            '</urlset>',
            ['https://example.com/a'],
            id='unprefixed-root-prefixed-children',
        ),
        pytest.param(
            '<x:urlset xmlns:x="http://example.com/other"><x:url><x:loc>https://example.com/a</x:loc></x:url></x:urlset>',
            [],
            id='prefix-of-another-namespace-ignored',
        ),
    ],
)
async def test_sitemap_with_namespace_prefix(content: str, expected_urls: list[str]) -> None:
    """Unprefixed tags and tags with a prefix bound to the sitemap namespace are parsed, other tags are ignored."""
    sitemap = await Sitemap.from_xml_string(content)

    assert sitemap.urls == expected_urls


async def test_xml_parser_reads_prefixed_sitemap_index() -> None:
    """A sitemap index whose tags have a namespace prefix yields its nested sitemaps."""
    parser = _XmlSitemapParser()
    content = (
        '<ns0:sitemapindex xmlns:ns0="http://www.sitemaps.org/schemas/sitemap/0.9">'
        '<ns0:sitemap><ns0:loc>https://example.com/sitemap-1.xml</ns0:loc></ns0:sitemap>'
        '</ns0:sitemapindex>'
    )

    items = [item async for item in parser.process_chunk(content)]
    items += [item async for item in parser.flush()]

    assert items == [{'type': 'sitemap_url', 'url': 'https://example.com/sitemap-1.xml'}]


def test_xml_handler_reads_metadata_from_prefixed_url() -> None:
    """All tags of a <url> block with a namespace prefix are read."""
    handler = _XMLSaxSitemapHandler()
    parser = ExpatParser()
    parser.setContentHandler(handler)
    parser.feed(
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<ns0:urlset xmlns:ns0="http://www.sitemaps.org/schemas/sitemap/0.9">'
        '<ns0:url><ns0:loc>https://example.com/a</ns0:loc><ns0:lastmod>2005-01-01</ns0:lastmod>'
        '<ns0:changefreq>daily</ns0:changefreq><ns0:priority>0.4</ns0:priority></ns0:url>'
        '</ns0:urlset>'
    )

    assert handler.items == [
        {
            'type': 'url',
            'loc': 'https://example.com/a',
            'lastmod': datetime(2005, 1, 1),  # noqa: DTZ001
            'changefreq': 'daily',
            'priority': 0.4,
        }
    ]


def test_xml_handler_discards_metadata_from_url_without_loc() -> None:
    """A <url> block with metadata but no <loc> must not leak its metadata into the next <url>."""
    handler = _XMLSaxSitemapHandler()
    parser = ExpatParser()
    parser.setContentHandler(handler)
    parser.feed(
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        '<url><lastmod>2005-01-01</lastmod><priority>0.1</priority><changefreq>daily</changefreq></url>'
        '<url><loc>https://example.com/real-page</loc></url>'
        '</urlset>'
    )

    assert handler.items == [{'type': 'url', 'loc': 'https://example.com/real-page'}]


def test_xml_handler_discards_url_with_empty_loc() -> None:
    """A <url> block with an empty <loc></loc> must be discarded instead of emitting an empty-string URL."""
    handler = _XMLSaxSitemapHandler()
    parser = ExpatParser()
    parser.setContentHandler(handler)
    parser.feed(
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        '<url><loc></loc><priority>0.5</priority></url>'
        '<url><loc>https://example.com/real-page</loc></url>'
        '</urlset>'
    )

    assert handler.items == [{'type': 'url', 'loc': 'https://example.com/real-page'}]


def test_xml_handler_parses_lastmod_with_z_suffix() -> None:
    """A `lastmod` with a `Z` UTC designator is parsed into a UTC-aware datetime."""
    handler = _XMLSaxSitemapHandler()
    parser = ExpatParser()
    parser.setContentHandler(handler)
    parser.feed(
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        '<url><loc>https://example.com/page</loc><lastmod>2005-01-01T12:30:00Z</lastmod></url>'
        '</urlset>'
    )

    assert handler.items == [
        {'type': 'url', 'loc': 'https://example.com/page', 'lastmod': datetime(2005, 1, 1, 12, 30, tzinfo=UTC)}
    ]


async def test_txt_parser_flush_clears_buffer() -> None:
    """Feeding more data after flush() must not concatenate the previously flushed URL."""
    parser = _TxtSitemapParser()
    items = [item async for item in parser.process_chunk('https://a.com/\nhttps://b.com/')]
    items += [item async for item in parser.flush()]
    items += [item async for item in parser.process_chunk('https://c.com/\n')]

    assert [item['loc'] for item in items] == ['https://a.com/', 'https://b.com/', 'https://c.com/']


async def test_xml_parser_skips_missing_flush(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A parser without `flush` is flushed silently, as on CPython before 3.11.9 and 3.12.3."""
    monkeypatch.delattr(ExpatParser, 'flush', raising=False)
    parser = _XmlSitemapParser()

    with caplog.at_level(logging.WARNING, logger='crawlee._utils.sitemap'):
        items = [item async for item in parser.process_chunk(get_basic_sitemap())]
        items += [item async for item in parser.flush()]

    assert {item['loc'] for item in items} == get_basic_results()
    assert caplog.records == []


async def test_xml_parser_keeps_items_on_flush_error(caplog: pytest.LogCaptureFixture) -> None:
    """A failing `flush()` must not discard the items already collected."""
    parser = _XmlSitemapParser()
    parser._handler.items.append({'type': 'url', 'loc': f'{DEFAULT_URL}page'})

    # `create=True` covers interpreters where `ExpatParser` has no `flush` to replace.
    with (
        caplog.at_level(logging.WARNING, logger='crawlee._utils.sitemap'),
        patch.object(parser._parser, 'flush', side_effect=RuntimeError('Broken parser'), create=True),
    ):
        items = [item async for item in parser.flush()]

    assert items == [{'type': 'url', 'loc': f'{DEFAULT_URL}page'}]
    assert parser._handler.items == []
    assert 'Failed to parse remaining XML data: Broken parser' in caplog.text


async def test_discover_sitemap_url_without_host_skipped() -> None:
    """URLs without a host are skipped."""
    http_client = _make_mock_client({})

    urls = [url async for url in discover_valid_sitemaps(['not-a-valid-url'], http_client=http_client)]

    assert urls == []


async def test_discover_sitemap_unparsable_url_skipped() -> None:
    """URLs that cannot be parsed are skipped."""
    http_client = _make_mock_client({})

    urls = [url async for url in discover_valid_sitemaps(['//[]@'], http_client=http_client)]

    assert urls == []


async def test_discover_closes_checked_responses() -> None:
    """Test that sitemap discovery closes the response of every common path it checks."""
    response = MagicMock(spec=HttpResponse)
    response.status_code = 404
    http_client = AsyncMock(spec=IHttpClient)
    http_client.send_request.return_value = response

    urls = [url async for url in discover_valid_sitemaps(['http://example.com/page'], http_client=http_client)]

    assert urls == []
    # The robots.txt request gets the same response, which it closes with `async with` instead of `aclose`.
    assert response.aclose.await_count == len(COMMON_SITEMAP_PATHS)


async def test_raw_sitemap_index_processes_nested_sitemaps() -> None:
    """Test that nested sitemap respects source url."""
    raw_index = f"""
    <?xml version="1.0" encoding="UTF-8"?>
    <sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
    <sitemap>
    <loc>{DEFAULT_URL}child-sitemap.xml</loc>
    <lastmod>2004-12-23</lastmod>
    </sitemap>
    </sitemapindex>
    """.strip()

    # The child sitemap (same host as DEFAULT_URL) is fetched via the streaming client.
    client, _ = _make_flaky_stream_client(get_basic_sitemap().encode(), fail_times=0)

    items = [item async for item in parse_sitemap([{'type': 'raw', 'content': raw_index}], client)]

    assert {item.loc for item in items} == get_basic_results()


SITEMAP_PAGE_URLS = st.lists(
    st.builds(
        '{}{}'.format,
        st.sampled_from([DEFAULT_URL, DEFAULT_URL.replace('http://', 'https://')]),
        st.lists(
            st.sampled_from(['a', 'Z', '0', '-', '_', '.', '~', '/', '%20', '&', '<', '>', "'", '"', '\xe9', '\u4e2d']),
            max_size=8,
        ).map(''.join),
    ),
    max_size=6,
)
"""Lists of page URLs on the host of `DEFAULT_URL`, with characters that need escaping in XML or encoding in UTF-8."""

SITEMAP_BODY_ENCODINGS = ['utf-8', 'utf-8-sig', 'utf-16', 'latin-1', 'cp1252']

# The gzip magic number is looked for only in the first chunk, so a gzip body whose first chunk has 1 byte is not
# decompressed. Start at 2 until crawlee handles it.
SITEMAP_CHUNK_SIZES = st.integers(min_value=2, max_value=64)


@settings(deadline=None, max_examples=50)
@given(
    urls=SITEMAP_PAGE_URLS,
    line_break=st.sampled_from(['\n', '\r\n']),
    trailing_line_break=st.booleans(),
    bom=st.booleans(),
    compressed=st.booleans(),
    chunk_size=SITEMAP_CHUNK_SIZES,
)
async def test_text_sitemap_yields_every_url_it_lists(
    *, urls: list[str], line_break: str, trailing_line_break: bool, bom: bool, compressed: bool, chunk_size: int
) -> None:
    """A text sitemap yields its URLs in order for any line break, byte order mark, compression, and chunking."""
    text = line_break.join(urls) + (line_break if trailing_line_break else '')
    body = (b'\xef\xbb\xbf' if bom else b'') + text.encode()
    sitemap_url = f'{DEFAULT_URL}sitemap.txt{".gz" if compressed else ""}'
    client, _ = _make_stream_client(lambda _url: gzip.compress(body) if compressed else body, chunk_size=chunk_size)

    items = [item async for item in parse_sitemap([{'type': 'url', 'url': sitemap_url}], client)]

    assert [item.loc for item in items] == urls


@settings(deadline=None, max_examples=50)
@given(
    urls=SITEMAP_PAGE_URLS,
    declaration=st.sampled_from(['', '<?xml version="1.0" encoding="UTF-8"?>\n']),
    namespace=st.sampled_from(['', ' xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"']),
    padding=st.sampled_from(['', ' ', '\n  ']),
    bom=st.booleans(),
    compressed=st.booleans(),
    chunk_size=SITEMAP_CHUNK_SIZES,
)
async def test_xml_sitemap_yields_every_url_it_lists(
    *,
    urls: list[str],
    declaration: str,
    namespace: str,
    padding: str,
    bom: bool,
    compressed: bool,
    chunk_size: int,
) -> None:
    """An XML sitemap yields its escaped URLs in order for any byte order mark, compression, and chunking."""
    entries = ''.join(f'<url><loc>{padding}{escape(url)}{padding}</loc></url>' for url in urls)
    body = (b'\xef\xbb\xbf' if bom else b'') + f'{declaration}<urlset{namespace}>{entries}</urlset>'.encode()
    sitemap_url = f'{DEFAULT_URL}sitemap.xml{".gz" if compressed else ""}'
    client, _ = _make_stream_client(lambda _url: gzip.compress(body) if compressed else body, chunk_size=chunk_size)

    items = [item async for item in parse_sitemap([{'type': 'url', 'url': sitemap_url}], client)]

    assert [item.loc for item in items] == urls


@settings(deadline=None, max_examples=50)
@given(
    body=st.one_of(
        st.binary(max_size=400),
        st.builds(
            lambda text, encoding: text.encode(encoding, errors='replace'),
            st.text(max_size=200),
            st.sampled_from(SITEMAP_BODY_ENCODINGS),
        ),
    ),
    file_name=st.sampled_from(['sitemap.txt', 'sitemap.xml']),
    compressed=st.booleans(),
    chunk_size=st.integers(min_value=1, max_value=64),
)
async def test_sitemap_from_arbitrary_bytes_yields_only_same_host_http_urls(
    *, body: bytes, file_name: str, compressed: bool, chunk_size: int
) -> None:
    """Parsing any bytes as a sitemap does not raise and yields only http(s) URLs on the sitemap's host."""
    sitemap_url = f'{DEFAULT_URL}{file_name}'
    client, _ = _make_stream_client(lambda _url: gzip.compress(body) if compressed else body, chunk_size=chunk_size)

    items = [item async for item in parse_sitemap([{'type': 'url', 'url': sitemap_url}], client)]

    for item in items:
        assert filter_url(target=item.loc, strategy='same-hostname', origin=sitemap_url) == (True, None)


@pytest.mark.parametrize(
    'sitemap_url',
    [
        pytest.param('http://example.com/sitemap_index.xml', id='sitemap-index-xml'),
        pytest.param('http://example.com/nested/sitemap_index.xml.gz', id='nested-sitemap-index-xml-gz'),
        pytest.param('http://example.com/sitemap_index.txt', id='sitemap-index-txt'),
    ],
)
async def test_discover_sitemap_from_sitemap_index_input_url(sitemap_url: str) -> None:
    """Input URLs ending in `sitemap_index.*` are recognized directly without probing common paths."""
    http_client = _make_mock_client({'/sitemap.xml': (200, b''), '/sitemap.txt': (200, b'')})

    urls = [url async for url in discover_valid_sitemaps([sitemap_url], http_client=http_client)]

    assert urls == [sitemap_url]
    # Only robots.txt was requested; common fallback paths must not be probed.
    requested_urls = [call.args[0] for call in http_client.send_request.call_args_list]
    assert requested_urls == ['http://example.com/robots.txt']


async def test_discover_sitemap_probes_concurrently_and_accepts_redirects() -> None:
    """Common sitemap paths are probed concurrently and any status < 400 (including 3xx) counts as found."""
    statuses = {
        '/robots.txt': 404,
        '/sitemap.xml': 301,
        '/sitemap.txt': 404,
        '/sitemap_index.xml': 302,
    }
    in_flight = 0
    all_started = asyncio.Event()
    responses: list[MagicMock] = []

    async def send_request(url: str, **_kwargs: Any) -> HttpResponse:
        nonlocal in_flight
        if not url.endswith('/robots.txt'):
            in_flight += 1
            if in_flight == 3:
                all_started.set()
            await asyncio.wait_for(all_started.wait(), timeout=2)
        status = next((code for suffix, code in statuses.items() if url.endswith(suffix)), 404)
        response = MagicMock(spec=HttpResponse)
        response.status_code = status
        response.read = AsyncMock(return_value=b'')
        if not url.endswith('/robots.txt'):
            responses.append(response)
        return response

    http_client = AsyncMock(spec=IHttpClient)
    http_client.send_request.side_effect = send_request

    urls = [url async for url in discover_valid_sitemaps(['http://example.com/page'], http_client=http_client)]

    assert urls == ['http://example.com/sitemap.xml', 'http://example.com/sitemap_index.xml']
    assert len(responses) == len(COMMON_SITEMAP_PATHS)
    for resp in responses:
        resp.aclose.assert_awaited_once()


async def test_discover_sitemap_returns_cross_host_robots_entries() -> None:
    """Cross-host sitemaps from robots.txt are surfaced while non-HTTP schemes stay filtered."""
    robots_content = (
        b'User-agent: *\n'
        b'Sitemap: https://cdn.other.org/sitemap.xml\n'
        b'Sitemap: http://example.com/sitemap.xml\n'
        b'Sitemap: ftp://example.com/ignored.xml\n'
    )
    http_client = _make_mock_client({'robots.txt': (200, robots_content)})

    urls = [url async for url in discover_valid_sitemaps(['http://example.com/page'], http_client=http_client)]

    assert set(urls) == {'https://cdn.other.org/sitemap.xml', 'http://example.com/sitemap.xml'}


async def test_discover_sitemap_forwards_request_timeout_and_enforces_overall_timeout(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Discovery forwards `request_timeout` to robots.txt and stops cleanly when `timeout` elapses."""
    robots_timeouts: list[timedelta | None] = []
    slow_cancelled = asyncio.Event()

    async def send_request(url: str, **kwargs: Any) -> HttpResponse:
        if 'fast.example' in url and url.endswith('/robots.txt'):
            robots_timeouts.append(kwargs.get('timeout'))
            response = MagicMock(spec=HttpResponse)
            response.status_code = 200
            response.read = AsyncMock(return_value=b'Sitemap: http://fast.example/sitemap.xml\n')
            return response
        if 'slow.example' in url:
            try:
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                slow_cancelled.set()
                raise
        response = MagicMock(spec=HttpResponse)
        response.status_code = 404
        response.read = AsyncMock(return_value=b'')
        return response

    http_client = AsyncMock(spec=IHttpClient)
    http_client.send_request.side_effect = send_request
    req_timeout = timedelta(seconds=9)

    with caplog.at_level(logging.WARNING, logger='crawlee._utils.sitemap'):
        urls = [
            url
            async for url in discover_valid_sitemaps(
                ['http://fast.example/page', 'http://slow.example/page'],
                http_client=http_client,
                timeout=timedelta(milliseconds=80),
                request_timeout=req_timeout,
            )
        ]

    assert robots_timeouts == [req_timeout]
    assert urls == ['http://fast.example/sitemap.xml']
    assert slow_cancelled.is_set()
    assert 'timed out' in caplog.text


async def test_discover_sitemap_yields_completed_probe_when_sibling_hangs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """If `/sitemap.xml` responds before timeout while `/sitemap.txt` hangs, the hit is still yielded."""
    hanging_cancelled = asyncio.Event()

    async def send_request(url: str, **_kwargs: Any) -> HttpResponse:
        if url.endswith('/sitemap.txt'):
            try:
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                hanging_cancelled.set()
                raise
        response = MagicMock(spec=HttpResponse)
        response.status_code = 200 if url.endswith('/sitemap.xml') else 404
        response.read = AsyncMock(return_value=b'')
        return response

    http_client = AsyncMock(spec=IHttpClient)
    http_client.send_request.side_effect = send_request

    with caplog.at_level(logging.WARNING, logger='crawlee._utils.sitemap'):
        urls = [
            url
            async for url in discover_valid_sitemaps(
                ['http://example.com/page'],
                http_client=http_client,
                timeout=timedelta(milliseconds=80),
            )
        ]

    assert urls == ['http://example.com/sitemap.xml']
    assert hanging_cancelled.is_set()
    assert 'timed out' in caplog.text


async def test_discover_sitemap_slow_consumer_is_not_cancelled() -> None:
    """A consumer that awaits between items beyond `timeout` receives discovered URLs without CancelledError."""
    robots_content = b'Sitemap: http://example.com/a.xml\nSitemap: http://example.com/b.xml\n'
    http_client = _make_mock_client({'robots.txt': (200, robots_content)})

    urls: list[str] = []
    async for url in discover_valid_sitemaps(
        ['http://example.com/page'],
        http_client=http_client,
        timeout=timedelta(milliseconds=50),
    ):
        urls.append(url)
        await asyncio.sleep(0.15)

    assert urls == ['http://example.com/a.xml', 'http://example.com/b.xml']


async def test_discover_sitemap_robots_request_timeout_continues_discovery(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A per-request TimeoutError on robots.txt does not abort discovery or log overall timeout."""

    async def send_request(url: str, **_kwargs: Any) -> HttpResponse:
        if url.endswith('/robots.txt'):
            raise TimeoutError('robots.txt request timed out')
        response = MagicMock(spec=HttpResponse)
        response.status_code = 200 if url.endswith('/sitemap.xml') else 404
        response.read = AsyncMock(return_value=b'')
        response.aclose = AsyncMock()
        return response

    http_client = AsyncMock(spec=IHttpClient)
    http_client.send_request.side_effect = send_request

    with caplog.at_level('WARNING', logger='crawlee._utils.sitemap'):
        urls = [
            url
            async for url in discover_valid_sitemaps(
                ['http://example.com/page'],
                http_client=http_client,
                timeout=timedelta(seconds=5),
            )
        ]

    assert urls == ['http://example.com/sitemap.xml']
    assert 'Sitemap discovery timed out' not in caplog.text


async def test_discover_sitemap_cancels_cleanly_on_external_cancel() -> None:
    """Cancelling the task consuming `discover_valid_sitemaps` cancels in-flight common-path probes promptly."""
    probe_started = asyncio.Event()
    probe_cancelled = asyncio.Event()

    async def send_request(url: str, **_kwargs: Any) -> HttpResponse:
        if url.endswith('/sitemap.xml'):
            probe_started.set()
            try:
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                probe_cancelled.set()
                raise
        response = MagicMock(spec=HttpResponse)
        response.status_code = 404
        response.read = AsyncMock(return_value=b'')
        response.aclose = AsyncMock()
        return response

    http_client = AsyncMock(spec=IHttpClient)
    http_client.send_request.side_effect = send_request

    async def consume() -> list[str]:
        return [url async for url in discover_valid_sitemaps(['http://example.com/page'], http_client=http_client)]

    task = asyncio.create_task(consume())
    await probe_started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert probe_cancelled.is_set()
