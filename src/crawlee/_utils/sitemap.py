from __future__ import annotations

import asyncio
import re
import zlib
from codecs import getincrementaldecoder
from collections import defaultdict
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
from http import HTTPStatus
from logging import getLogger
from typing import TYPE_CHECKING, Literal, NotRequired, TypedDict
from xml.sax import SAXParseException
from xml.sax.expatreader import ExpatParser
from xml.sax.handler import ContentHandler

from typing_extensions import override
from yarl import URL

from crawlee._utils.docs import docs_group
from crawlee._utils.urls import filter_url
from crawlee._utils.web import is_status_code_server_error, is_status_code_successful
from crawlee.errors import ProxyError

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from xml.sax.xmlreader import AttributesImpl

    from crawlee import EnqueueStrategy
    from crawlee.http_clients._types import IHttpClient
    from crawlee.proxy_configuration import ProxyInfo

logger = getLogger(__name__)

VALID_CHANGE_FREQS = {'always', 'hourly', 'daily', 'weekly', 'monthly', 'yearly', 'never'}
SITEMAP_NAMESPACES = frozenset(
    {
        'http://www.sitemaps.org/schemas/sitemap/0.9',
        'https://www.sitemaps.org/schemas/sitemap/0.9',
        'http://www.google.com/schemas/sitemap/0.9',
        'http://www.google.com/schemas/sitemap/0.84',
    }
)
"""Namespaces of the sitemap protocol (https://www.sitemaps.org/protocol.html), including Google's legacy ones."""

SITEMAP_HEADERS = {'accept': 'text/plain, application/xhtml+xml, application/xml;q=0.9, */*;q=0.8'}
SITEMAP_URL_PATTERN = re.compile(r'\/sitemap\.(?:xml|txt)(?:\.gz)?$', re.IGNORECASE)
COMMON_SITEMAP_PATHS = ['/sitemap.xml', '/sitemap.txt', '/sitemap_index.xml']

MAX_SITEMAP_SIZE = 50 * 1024 * 1024
"""Maximum sitemap size in bytes after decompression, per the sitemap protocol; content beyond it is truncated."""

CONTENT_CHUNK_SIZE = 1024 * 1024
"""Maximum size of a single decompressed content piece fed to the parser, keeping memory usage flat."""

DEFAULT_MAX_DEPTH = 10
"""Default maximum depth of nested sitemaps to follow, guarding against malicious infinite sitemap chains."""

SITEMAP_RETRY_DELAY = 1
"""Seconds to wait before retrying a failed sitemap fetch."""


def _is_successful_sitemap_status(status_code: int) -> bool:
    """Return whether a sitemap response status is a successful 2xx."""
    return HTTPStatus.OK <= status_code < HTTPStatus.MULTIPLE_CHOICES


class _RetryableSitemapStatusError(Exception):
    """Internal signal that a sitemap fetch returned a retryable HTTP status.

    Raised inside the response context manager so the stream is closed before the retry delay.
    """

    def __init__(self, status_code: int) -> None:
        super().__init__(f'HTTP status {status_code}')
        self.status_code = status_code


def _raise_for_retryable_sitemap_status(status_code: int) -> None:
    """Raise `_RetryableSitemapStatusError` for HTTP statuses that warrant a fetch retry (408 and 5xx)."""
    if status_code == HTTPStatus.REQUEST_TIMEOUT or is_status_code_server_error(status_code):
        raise _RetryableSitemapStatusError(status_code)


@docs_group('Other')
@dataclass()
class SitemapUrl:
    """A page URL found in a sitemap, with the metadata the sitemap gives for it."""

    loc: str
    """URL of the page."""

    lastmod: datetime | None = None
    """Date and time of the last modification of the page."""

    changefreq: str | None = None
    """How often the page is likely to change, for example `daily`."""

    priority: float | None = None
    """Priority of the page relative to other pages of the site."""

    origin_sitemap_url: str | None = None
    """URL of the sitemap that lists the page, or a `raw://` identifier when the sitemap has no known URL."""


@docs_group('Other')
@dataclass()
class NestedSitemap:
    """A reference to another sitemap found in a sitemap index."""

    loc: str
    """URL of the nested sitemap."""

    origin_sitemap_url: str | None = None
    """URL of the sitemap index that lists the nested sitemap."""


@docs_group('Other')
class ParseSitemapOptions(TypedDict, total=False):
    """Options for `parse_sitemap` and the `Sitemap` constructors."""

    emit_nested_sitemaps: bool
    """Whether to also yield a `NestedSitemap` for each nested sitemap. Defaults to `False`."""

    max_depth: int
    """Maximum depth of nested sitemaps to follow. Defaults to 10."""

    sitemap_retries: int
    """Number of retries of a failed fetch after the first attempt. Defaults to 3."""

    enqueue_strategy: EnqueueStrategy
    """Strategy used to filter URLs relative to the URL of the sitemap that lists them. Defaults to `same-hostname`."""

    timeout: timedelta | None
    """Timeout of each attempt to fetch a sitemap, including its body. Defaults to 30 seconds, `None` disables it."""


@docs_group('Other')
class SitemapSource(TypedDict):
    """A sitemap to parse, given either by its URL or by its raw content."""

    type: Literal['url', 'raw']
    """Use `url` to fetch the sitemap from `url`, or `raw` to parse `content`."""

    url: NotRequired[str]
    """URL of the sitemap. For a `raw` source it is optional, and it turns on the filtering by `enqueue_strategy`."""

    content: NotRequired[str]
    """XML content of the sitemap, used by a `raw` source."""

    depth: NotRequired[int]
    """Depth of the sitemap among nested sitemaps. Defaults to 0."""


class _SitemapItem(TypedDict, total=False):
    type: Literal['url', 'sitemap_url']
    loc: str
    url: str
    lastmod: datetime | None
    changefreq: str | None
    priority: float | None


class _XMLSaxSitemapHandler(ContentHandler):
    def __init__(self) -> None:
        super().__init__()
        self._root_tag_name: str | None = None
        # Prefixes bound to a sitemap namespace, e.g. `ns0` for `<ns0:urlset xmlns:ns0="...">`.
        self._sitemap_prefixes: set[str] = set()
        self._unprefixed_tags_are_sitemap_tags = True
        self._current_tag: str | None = None
        self._current_url: _SitemapItem = {}
        self._buffer: list[str] = []
        self._items: list[_SitemapItem] = []

    @property
    def items(self) -> list[_SitemapItem]:
        return self._items

    def _sitemap_tag(self, name: str) -> str | None:
        """Return the local name of a sitemap protocol tag, or `None` for a tag of another namespace."""
        prefix, _, local_name = name.rpartition(':')
        if not prefix:
            return local_name if self._unprefixed_tags_are_sitemap_tags else None
        return local_name if prefix in self._sitemap_prefixes else None

    @override
    def startElement(self, name: str, attrs: AttributesImpl) -> None:
        for attribute, value in attrs.items():
            if attribute.startswith('xmlns:') and value.strip() in SITEMAP_NAMESPACES:
                self._sitemap_prefixes.add(attribute.removeprefix('xmlns:'))

        tag = self._sitemap_tag(name)

        if self._root_tag_name is None and tag in ('urlset', 'sitemapindex'):
            self._root_tag_name = tag
            # Under a prefixed root, unprefixed tags belong to the default namespace, which may be an extension's.
            default_namespace = attrs.get('xmlns')
            if ':' in name and default_namespace:
                self._unprefixed_tags_are_sitemap_tags = default_namespace.strip() in SITEMAP_NAMESPACES

        if tag in ('loc', 'lastmod', 'changefreq', 'priority'):
            self._current_tag = tag
            self._buffer = []

    def characters(self, content: str) -> None:
        # Expat splits one text node into many callbacks, so the pieces are joined once in `endElement`.
        if self._current_tag:
            self._buffer.append(content)

    @override
    def endElement(self, name: str) -> None:
        tag = self._sitemap_tag(name)
        if tag is not None and tag == self._current_tag:
            text = ''.join(self._buffer).strip()

            if tag == 'loc':
                if self._root_tag_name == 'sitemapindex':
                    self._items.append({'type': 'sitemap_url', 'url': text})
                elif text:
                    self._current_url['loc'] = text

            elif tag == 'lastmod' and text:
                with suppress(ValueError):
                    self._current_url['lastmod'] = datetime.fromisoformat(text)

            elif tag == 'priority' and text:
                with suppress(ValueError):
                    self._current_url['priority'] = float(text)

            elif tag == 'changefreq' and text in VALID_CHANGE_FREQS:
                self._current_url['changefreq'] = text

            self._current_tag = None

        if tag == 'url':
            if 'loc' in self._current_url:
                self.items.append({'type': 'url', **self._current_url})
            self._current_url = {}


class _SitemapExpatParser(ExpatParser):
    """Expat SAX parser that rejects entity declarations.

    Sitemaps never declare entities, and an internal entity lets a few kilobytes of input expand into megabytes of text.
    """

    @override
    def reset(self) -> None:
        super().reset()
        self._parser.EntityDeclHandler = self._reject_entity_declaration  # ty: ignore[missing-attribute]

    def _reject_entity_declaration(self, name: str, *_args: object) -> None:
        raise ValueError(f'Entity declarations are not allowed in sitemaps, found {name!r}')


class _TxtSitemapParser:
    """Parser for plaintext sitemaps that processes data as a stream."""

    def __init__(self) -> None:
        self._buffer = ''

    async def process_chunk(self, chunk: str) -> AsyncGenerator[_SitemapItem, None]:
        """Process a chunk of text data and yield items one by one."""
        self._buffer += chunk

        # Process complete lines
        if '\n' in self._buffer:
            lines = self._buffer.split('\n')
            # Last element might be incomplete, save for next chunk
            self._buffer = lines.pop()

            for line in lines:
                url = line.strip()
                if url:
                    yield {'type': 'url', 'loc': url}

    async def flush(self) -> AsyncGenerator[_SitemapItem, None]:
        """Process any remaining data in the buffer, yielding items one by one."""
        if self._buffer:
            url = self._buffer.strip()
            if url:
                yield {'type': 'url', 'loc': url}
            self._buffer = ''

    def close(self) -> None:
        """Clean up resources."""
        self._buffer = ''


class _XmlSitemapParser:
    """Parser for XML sitemaps using SAX to process data as a stream."""

    def __init__(self) -> None:
        self._parser = _SitemapExpatParser()
        self._handler = _XMLSaxSitemapHandler()
        self._parser.setContentHandler(self._handler)

    async def process_chunk(self, chunk: str) -> AsyncGenerator[_SitemapItem, None]:
        """Process a chunk of XML data and yield items one by one."""
        try:
            self._parser.feed(chunk)

            # If we get here, the XML was valid and complete
            for item in self._handler.items:
                yield item

            self._handler.items.clear()

        except Exception as e:
            logger.warning('Failed to parse XML data chunk: %s', e, exc_info=True)

    async def flush(self) -> AsyncGenerator[_SitemapItem, None]:
        """Process any remaining data in the buffer, yielding items one by one."""
        try:
            # `ExpatParser.flush` isn't part of the `IncrementalParser` interface and is missing before CPython
            # 3.11.9 and 3.12.3, whose bundled expat predates reparse deferral, so nothing stays buffered.
            if (flush := getattr(self._parser, 'flush', None)) is not None:
                flush()

        except Exception as e:
            logger.warning('Failed to parse remaining XML data: %s', e)

        finally:
            for item in self._handler.items:
                yield item

            self._handler.items.clear()

    def close(self) -> None:
        """Clean up resources."""
        with suppress(SAXParseException):
            self._parser.close()


def _get_parser(content_type: str = '', url: str | None = None) -> _XmlSitemapParser | _TxtSitemapParser:
    """Create appropriate parser based on content type and URL."""
    # Strip a trailing `.gz` so gzipped sitemaps are classified by their real extension (e.g. `sitemap.txt.gz`
    # is a text sitemap, not XML) even when the compressed response is served as `application/gzip`.
    path = URL(url).path.removesuffix('.gz') if url else ''
    if 'text/plain' in content_type.lower() or path.endswith('.txt'):
        return _TxtSitemapParser()
    # Default to XML parser for most cases
    return _XmlSitemapParser()


async def _process_sitemap_item(
    item: _SitemapItem,
    source: SitemapSource,
    depth: int,
    visited_sitemap_urls: set[str],
    sources: list[SitemapSource],
    *,
    origin_url: str,
    emit_nested_sitemaps: bool,
    enqueue_strategy: EnqueueStrategy,
) -> AsyncGenerator[SitemapUrl | NestedSitemap | None, None]:
    """Process a sitemap item and yield appropriate results."""
    item_copy = item.copy()  # Work with a copy to avoid modifying the original

    if 'type' not in item_copy:
        return

    item_type = item_copy.pop('type')

    # Handle sitemap URL references (nested sitemaps)
    if item_type == 'sitemap_url' and 'url' in item_copy:
        sitemap_url = item_copy['url']
        if sitemap_url and sitemap_url not in visited_sitemap_urls:
            if parent_url := source.get('url'):
                ok, reason = filter_url(target=sitemap_url, strategy=enqueue_strategy, origin=parent_url)
                if not ok:
                    logger.warning('Skipping nested sitemap %r (parent %r): %s.', sitemap_url, parent_url, reason)
                    return

            # Add to processing queue
            visited_sitemap_urls.add(sitemap_url)
            sources.append(SitemapSource(type='url', url=sitemap_url, depth=depth + 1))

            # Output the nested sitemap reference if requested
            if emit_nested_sitemaps:
                yield NestedSitemap(loc=sitemap_url, origin_sitemap_url=parent_url)

    # Handle individual URL entries
    elif item_type == 'url' and 'loc' in item_copy:
        loc = item_copy['loc']
        parent_url = source.get('url')
        if parent_url and loc:
            ok, reason = filter_url(target=loc, strategy=enqueue_strategy, origin=parent_url)
            if not ok:
                logger.warning('Skipping sitemap URL %r (parent %r): %s.', loc, parent_url, reason)
                return

        # Create and yield the sitemap URL object
        yield SitemapUrl(
            loc=loc,
            lastmod=item_copy.get('lastmod'),
            changefreq=item_copy.get('changefreq'),
            priority=item_copy.get('priority'),
            origin_sitemap_url=origin_url,
        )


async def _process_raw_source(
    source: SitemapSource,
    depth: int,
    visited_sitemap_urls: set[str],
    sources: list[SitemapSource],
    *,
    emit_nested_sitemaps: bool,
    enqueue_strategy: EnqueueStrategy,
) -> AsyncGenerator[SitemapUrl | NestedSitemap, None]:
    """Process a raw content sitemap source."""
    if 'content' not in source:
        logger.warning('Raw source missing content: %s', source)
        return

    content = source['content']
    parser = _get_parser('text/xml')

    try:
        # A raw source without a known URL gets a consistent content-derived identifier, the same for every item.
        origin_url = source.get('url') or f'raw://{sha256(content.encode()).hexdigest()}'

        # Process the content
        async for item in parser.process_chunk(content):
            async for result in _process_sitemap_item(
                item,
                source,
                depth,
                visited_sitemap_urls,
                sources,
                origin_url=origin_url,
                emit_nested_sitemaps=emit_nested_sitemaps,
                enqueue_strategy=enqueue_strategy,
            ):
                if result:
                    yield result

        # Process any remaining content
        async for item in parser.flush():
            async for result in _process_sitemap_item(
                item,
                source,
                depth,
                visited_sitemap_urls,
                sources,
                origin_url=origin_url,
                emit_nested_sitemaps=emit_nested_sitemaps,
                enqueue_strategy=enqueue_strategy,
            ):
                if result:
                    yield result
    except Exception as e:
        logger.warning('Failed to parse raw sitemap content: %s', e)
    finally:
        parser.close()


async def _fetch_and_process_sitemap(
    *,
    http_client: IHttpClient,
    source: SitemapSource,
    depth: int,
    visited_sitemap_urls: set[str],
    sources: list[SitemapSource],
    attempts_left: int,
    proxy_info: ProxyInfo | None = None,
    timeout: timedelta | None = None,
    emit_nested_sitemaps: bool,
    enqueue_strategy: EnqueueStrategy,
    parsed_ok: list[bool],
) -> AsyncGenerator[SitemapUrl | NestedSitemap, None]:
    """Fetch a sitemap from a URL and process its content."""
    if 'url' not in source:
        return

    sitemap_url = source['url']

    while attempts_left > 0:
        attempts_left -= 1
        try:
            response = await http_client.send_request(
                sitemap_url, method='GET', headers=SITEMAP_HEADERS, proxy_info=proxy_info, timeout=timeout
            )
            async with response:
                status_code = response.status_code
                if not _is_successful_sitemap_status(status_code):
                    # Retryable statuses raise and route to the retry handler below; the rest skip this source.
                    _raise_for_retryable_sitemap_status(status_code)
                    logger.warning('Skipping sitemap %s due to HTTP status code %s.', sitemap_url, status_code)
                    return

                # Determine content type and compression
                content_type = response.headers.get('content-type', '')

                # `utf-8-sig` drops a leading byte order mark, which would otherwise stick to the first line of a text
                # sitemap and make its first URL fail the scheme check.
                decoder = getincrementaldecoder('utf-8-sig')(errors='replace')

                # Create appropriate parser
                parser = _get_parser(content_type, sitemap_url)
                decompressor = None
                content_bytes = 0
                raw_bytes = 0
                truncated = False
                try:
                    # Process chunks as they arrive
                    first_chunk = True
                    async for raw_chunk in response.read_stream():
                        # Check if the first chunk is a valid gzip header
                        if first_chunk and raw_chunk.startswith(b'\x1f\x8b'):
                            decompressor = zlib.decompressobj(zlib.MAX_WBITS | 16)
                        first_chunk = False

                        raw_bytes += len(raw_chunk)

                        # Decompress and parse in bounded pieces, capping the total decompressed size,
                        # so that e.g. a gzip bomb cannot exhaust memory. Slice via a memoryview to avoid
                        # repeatedly copying the tail when a single chunk is much larger than a piece.
                        pending: memoryview | bytes = memoryview(raw_chunk)
                        while pending and content_bytes < MAX_SITEMAP_SIZE:
                            max_length = min(MAX_SITEMAP_SIZE - content_bytes, CONTENT_CHUNK_SIZE)
                            if decompressor:
                                chunk = decompressor.decompress(pending, max_length)
                                pending = decompressor.unconsumed_tail
                            else:
                                chunk, pending = pending[:max_length], pending[max_length:]
                            content_bytes += len(chunk)

                            text_chunk = decoder.decode(chunk)
                            async for item in parser.process_chunk(text_chunk):
                                async for result in _process_sitemap_item(
                                    item,
                                    source,
                                    depth,
                                    visited_sitemap_urls,
                                    sources,
                                    origin_url=sitemap_url,
                                    emit_nested_sitemaps=emit_nested_sitemaps,
                                    enqueue_strategy=enqueue_strategy,
                                ):
                                    if result:
                                        yield result

                        # Stop once the decompressed-size cap leaves unprocessed bytes, or the compressed input
                        # exceeds the cap (e.g. a stream that produces little or no output). Both are truncations.
                        if pending or raw_bytes > MAX_SITEMAP_SIZE:
                            truncated = True
                            break
                        # Stop once the gzip stream has ended; further bytes would only accumulate in the
                        # decompressor's `unused_data` (trailing garbage or extra members are not processed).
                        if decompressor and decompressor.eof:
                            break

                    if truncated:
                        logger.warning(
                            (
                                'Sitemap %s exceeded the maximum size of %s bytes, processing only the truncated '
                                'content.'
                            ),
                            sitemap_url,
                            MAX_SITEMAP_SIZE,
                        )

                    # Process any remaining content
                    async for item in parser.flush():
                        async for result in _process_sitemap_item(
                            item,
                            source,
                            depth,
                            visited_sitemap_urls,
                            sources,
                            origin_url=sitemap_url,
                            emit_nested_sitemaps=emit_nested_sitemaps,
                            enqueue_strategy=enqueue_strategy,
                        ):
                            if result:
                                yield result
                finally:
                    parser.close()
            parsed_ok.append(True)

        except _RetryableSitemapStatusError as e:
            if attempts_left > 0:
                logger.warning(
                    'Error fetching sitemap %s: HTTP status %s. Retries left: %s',
                    sitemap_url,
                    e.status_code,
                    attempts_left,
                )
                await asyncio.sleep(SITEMAP_RETRY_DELAY)
            else:
                logger.warning(
                    'Failed to fetch sitemap %s, no retries left: HTTP status %s.', sitemap_url, e.status_code
                )
        except Exception as e:
            if attempts_left > 0:
                logger.warning('Error fetching sitemap %s: %s. Retries left: %s', sitemap_url, e, attempts_left)
                await asyncio.sleep(SITEMAP_RETRY_DELAY)
            else:
                logger.exception('Failed to fetch sitemap %s, no retries left.', sitemap_url)
                raise
        else:
            return


@docs_group('Other')
class Sitemap:
    """Page URLs collected from one or more sitemaps, including nested ones.

    To get the metadata of each URL, or to process the URLs one by one, use `parse_sitemap`.
    """

    def __init__(self, urls: list[str]) -> None:
        """Initialize a new instance.

        In most cases, use `load`, `try_common_names`, or `from_xml_string` to create an instance.

        Args:
            urls: The page URLs.
        """
        self._urls = urls

    @property
    def urls(self) -> list[str]:
        """The page URLs found in the sitemaps."""
        return self._urls

    @classmethod
    async def try_common_names(
        cls,
        url: str,
        http_client: IHttpClient,
        *,
        proxy_info: ProxyInfo | None = None,
    ) -> Sitemap:
        """Load the sitemaps found at the common sitemap paths of a website, such as `/sitemap.xml`.

        Args:
            url: Any URL of the website.
            http_client: The `IHttpClient` instance used to fetch the sitemaps.
            proxy_info: Optional `ProxyInfo` to be used when fetching the sitemaps. If None, no proxy is used.
        """
        base_url = URL(url)
        sitemap_urls = [str(base_url.with_path(path)) for path in COMMON_SITEMAP_PATHS]
        return await cls.load(sitemap_urls, http_client, proxy_info=proxy_info)

    @classmethod
    async def load(
        cls,
        urls: str | list[str],
        http_client: IHttpClient,
        *,
        proxy_info: ProxyInfo | None = None,
        parse_sitemap_options: ParseSitemapOptions | None = None,
    ) -> Sitemap:
        """Load and parse the sitemaps at the given URLs.

        Args:
            urls: The URL of a sitemap, or a list of sitemap URLs.
            http_client: The `IHttpClient` instance used to fetch the sitemaps.
            proxy_info: Optional `ProxyInfo` to be used when fetching the sitemaps. If None, no proxy is used.
            parse_sitemap_options: Options for parsing, see `ParseSitemapOptions`.
        """
        if isinstance(urls, str):
            urls = [urls]
        return await cls.parse(
            [SitemapSource(type='url', url=url) for url in urls],
            http_client,
            proxy_info=proxy_info,
            parse_sitemap_options=parse_sitemap_options,
        )

    @classmethod
    async def from_xml_string(
        cls,
        content: str,
        *,
        sitemap_url: str | None = None,
        http_client: IHttpClient | None = None,
        proxy_info: ProxyInfo | None = None,
        parse_sitemap_options: ParseSitemapOptions | None = None,
    ) -> Sitemap:
        """Parse a sitemap from a raw XML string.

        Args:
            content: The sitemap XML content.
            sitemap_url: URL the content was retrieved from. Providing it enables the same URL filtering as for
                URL-loaded sitemaps: entries are kept only if they match the enqueue strategy (`same-hostname` by
                default) relative to this URL. Without it, no filtering is applied.
            http_client: The `IHttpClient` instance used to fetch nested sitemaps. Required if the content is a sitemap
                index.
            proxy_info: Optional `ProxyInfo` to be used when fetching nested sitemaps. If None, no proxy is used.
            parse_sitemap_options: Options for parsing, see `ParseSitemapOptions`.
        """
        source = SitemapSource(type='raw', content=content)
        if sitemap_url is not None:
            source['url'] = sitemap_url
        return await cls.parse(
            [source], http_client, proxy_info=proxy_info, parse_sitemap_options=parse_sitemap_options
        )

    @classmethod
    async def parse(
        cls,
        sources: list[SitemapSource],
        http_client: IHttpClient | None = None,
        *,
        proxy_info: ProxyInfo | None = None,
        parse_sitemap_options: ParseSitemapOptions | None = None,
    ) -> Sitemap:
        """Parse the given sitemap sources.

        Args:
            sources: The sitemaps to parse.
            http_client: The `IHttpClient` instance used to fetch sitemaps. Required for `url` sources and for nested
                sitemaps.
            proxy_info: Optional `ProxyInfo` to be used when fetching the sitemaps. If None, no proxy is used.
            parse_sitemap_options: Options for parsing, see `ParseSitemapOptions`.
        """
        items = parse_sitemap(sources, http_client, proxy_info=proxy_info, options=parse_sitemap_options)
        return cls([item.loc async for item in items])


@docs_group('Functions')
async def parse_sitemap(
    initial_sources: list[SitemapSource],
    http_client: IHttpClient | None = None,
    *,
    proxy_info: ProxyInfo | None = None,
    options: ParseSitemapOptions | None = None,
) -> AsyncGenerator[SitemapUrl | NestedSitemap, None]:
    """Parse sitemap(s) and yield URLs found in them.

    This function coordinates the process of fetching and parsing sitemaps,
    handling both URL-based and raw content sources. It follows nested sitemaps
    up to the specified maximum depth (`ParseSitemapOptions.max_depth`, 10 by default).

    Default `ParseSitemapOptions.enqueue_strategy` is `same-hostname` which will skip cross-host URLs.
    Use strategy `all` to process all links.

    URL sources answering with a non-2xx status are skipped: retryable statuses (408 and 5xx) are retried first,
    others are skipped immediately. If at least one source fails with a fetch error after all retries and no source
    succeeds, the first such error is raised once all sources have been processed.

    Args:
        initial_sources: The sitemaps to parse.
        http_client: The `IHttpClient` instance used to fetch sitemaps. Required for `url` sources and for nested
            sitemaps.
        proxy_info: Optional `ProxyInfo` to be used when fetching sitemaps. If None, no proxy is used.
        options: Options for parsing, see `ParseSitemapOptions`.
    """
    # Set default options
    options = options or {}
    emit_nested_sitemaps = options.get('emit_nested_sitemaps', False)
    max_depth = options.get('max_depth', DEFAULT_MAX_DEPTH)
    sitemap_retries = options.get('sitemap_retries', 3)
    timeout = options.get('timeout', timedelta(seconds=30))
    enqueue_strategy = options.get('enqueue_strategy', 'same-hostname')

    # Setup working state. Sitemap URLs are marked as visited when they are queued, so a sitemap listed several times
    # is queued and fetched once. The queue is breadth-first, so the queued copy is the shallowest one.
    visited_sitemap_urls: set[str] = set()
    sources: list[SitemapSource] = []
    for initial_source in initial_sources:
        if initial_source['type'] == 'url' and 'url' in initial_source:
            if initial_source['url'] in visited_sitemap_urls:
                continue
            visited_sitemap_urls.add(initial_source['url'])
        sources.append(initial_source)

    successful_sources = 0
    source_errors: list[Exception] = []

    # Process sources until the queue is empty
    while sources:
        source = sources.pop(0)
        depth = source.get('depth', 0)

        # Skip if we've reached max depth
        if depth > max_depth:
            logger.debug('Skipping sitemap %s - exceeded max depth %s', source.get('url', ''), max_depth)
            continue

        # Process based on source type
        if source['type'] == 'raw':
            async for result in _process_raw_source(
                source,
                depth,
                visited_sitemap_urls,
                sources,
                emit_nested_sitemaps=emit_nested_sitemaps,
                enqueue_strategy=enqueue_strategy,
            ):
                yield result
            # Raw sources cannot fetch-fail, so they always count as successful for the all-sources-failed check.
            successful_sources += 1

        elif source['type'] == 'url' and 'url' in source:
            if http_client is None:
                raise RuntimeError('An HTTP client must be provided for URL-based sitemap sources.')

            parsed_ok: list[bool] = []

            try:
                async for result in _fetch_and_process_sitemap(
                    http_client=http_client,
                    source=source,
                    depth=depth,
                    visited_sitemap_urls=visited_sitemap_urls,
                    sources=sources,
                    attempts_left=sitemap_retries + 1,
                    emit_nested_sitemaps=emit_nested_sitemaps,
                    enqueue_strategy=enqueue_strategy,
                    proxy_info=proxy_info,
                    timeout=timeout,
                    parsed_ok=parsed_ok,
                ):
                    yield result
                if parsed_ok:
                    successful_sources += 1
            except Exception as e:
                # Already logged by `_fetch_and_process_sitemap`; raised below only if no source succeeds.
                source_errors.append(e)
        else:
            logger.warning('Invalid source configuration: %s', source)

    if source_errors and successful_sources == 0:
        raise source_errors[0]


async def _merge_async_generators(*generators: AsyncGenerator) -> AsyncGenerator:
    queue: asyncio.Queue = asyncio.Queue()

    end_feed = object()

    async def feed(gen: AsyncGenerator) -> None:
        try:
            async for item in gen:
                await queue.put(item)
        except Exception:
            logger.warning('Error in generator: %s', gen, exc_info=True)
        finally:
            await queue.put(end_feed)

    tasks = [asyncio.create_task(feed(gen)) for gen in generators]
    remaining_tasks = len(tasks)

    try:
        while remaining_tasks > 0:
            item = await queue.get()
            if item is end_feed:
                remaining_tasks -= 1
            else:
                yield item
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def _discover_for_hostname(
    hostname: str,
    hostname_urls: list[str],
    *,
    http_client: IHttpClient,
    proxy_info: ProxyInfo | None = None,
    request_timeout: timedelta,
    method_for_checking: Literal['HEAD', 'GET'] = 'HEAD',
) -> AsyncGenerator[str, None]:
    # Import here to avoid circular imports.
    from crawlee._utils.robots import RobotsTxtFile  # noqa: PLC0415

    domain_seen: set[str] = set()
    hostname_urls = list(set(hostname_urls))  # Remove duplicates

    def _check_and_add(url: str) -> bool:
        if url in domain_seen:
            return False
        domain_seen.add(url)
        return True

    # Try getting sitemaps from robots.txt first
    try:
        robots = await RobotsTxtFile.find(url=hostname_urls[0], http_client=http_client, proxy_info=proxy_info)
    except Exception:  # noqa: S110
        # `RobotsTxtFile.load` already logged the error, and discovery goes on with the other sources.
        pass
    else:
        for sitemap_url in robots.get_sitemaps(enqueue_strategy='same-hostname'):
            if _check_and_add(sitemap_url):
                yield sitemap_url

    # Check maybe provided URLs have sitemap url
    matching_sitemap_urls = [url for url in hostname_urls if SITEMAP_URL_PATTERN.search(url)]

    if matching_sitemap_urls:
        for sitemap_url in matching_sitemap_urls:
            if _check_and_add(sitemap_url):
                yield sitemap_url
    else:
        # Check common sitemap locations
        base_url = URL(hostname_urls[0])
        for path in COMMON_SITEMAP_PATHS:
            candidate = str(base_url.with_path(path))
            if candidate in domain_seen:
                continue
            try:
                response = await http_client.send_request(
                    candidate, method=method_for_checking, proxy_info=proxy_info, timeout=request_timeout
                )
                # Only the status code is checked, the body is never read.
                await response.aclose()
                if is_status_code_successful(response.status_code) and _check_and_add(candidate):
                    yield candidate
            except ProxyError:
                logger.warning('Proxy error when checking %s with sitemap discovery for %s', candidate, hostname)
            except TimeoutError:
                logger.warning('Timeout when checking %s with sitemap discovery for %s', candidate, hostname)
            except Exception:
                logger.warning(
                    'Error when checking %s with sitemap discovery for %s', candidate, hostname, exc_info=True
                )


@docs_group('Functions')
async def discover_valid_sitemaps(
    urls: list[str],
    *,
    http_client: IHttpClient,
    proxy_info: ProxyInfo | None = None,
    request_timeout: timedelta = timedelta(seconds=20),
    method_for_checking: Literal['HEAD', 'GET'] = 'HEAD',
) -> AsyncGenerator[str, None]:
    """Discover related sitemaps for the given URLs.

    Args:
        urls: List of URLs to discover sitemaps for.
        http_client: The HTTP client to use for making requests.
        proxy_info: Proxy configuration to use for requests.
        request_timeout: Timeout for each request when checking for sitemaps.
        method_for_checking: HTTP method to use when checking for sitemap existence (HEAD or GET).
    """
    # Use a set to track seen sitemap URLs and avoid duplicates
    seen = set()

    grouped_urls = defaultdict(list)
    for url in urls:
        # TODO: Drop `IndexError` once yarl raises `ValueError` for malformed authorities such as `//[]@`.
        # https://github.com/aio-libs/yarl/issues/1822
        try:
            hostname = URL(url).host
        except (ValueError, IndexError):
            logger.warning('Invalid URL %s skipped', url)
            continue

        if not hostname:
            logger.warning('URL %s without host skipped', url)
            continue

        grouped_urls[hostname].append(url)

    generators = [
        _discover_for_hostname(
            hostname,
            hostname_urls,
            http_client=http_client,
            proxy_info=proxy_info,
            request_timeout=request_timeout,
            method_for_checking=method_for_checking,
        )
        for hostname, hostname_urls in grouped_urls.items()
    ]

    async for sitemap_url in _merge_async_generators(*generators):
        if sitemap_url not in seen:
            seen.add(sitemap_url)
            yield sitemap_url
