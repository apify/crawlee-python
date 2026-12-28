from __future__ import annotations

import asyncio
from collections import deque
from contextlib import aclosing, suppress
from datetime import timedelta
from logging import getLogger
from typing import TYPE_CHECKING, Annotated, Any

from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel
from typing_extensions import override
from yarl import URL

from crawlee import Request, RequestOptions
from crawlee._utils.docs import docs_group
from crawlee._utils.globs import Glob, check_url_patterns
from crawlee._utils.recoverable_state import RecoverableState
from crawlee._utils.sitemap import (
    DEFAULT_MAX_DEPTH,
    NestedSitemap,
    ParseSitemapOptions,
    SitemapSource,
    SitemapUrl,
    parse_sitemap,
)
from crawlee._utils.urls import filter_url
from crawlee.request_loaders._request_loader import RequestLoader

from ._types import FinishedStatus, ReadyStatus, WaitingStatus

if TYPE_CHECKING:
    import re
    from collections.abc import Callable
    from types import TracebackType

    from crawlee import RequestTransformAction
    from crawlee._types import EnqueueStrategy
    from crawlee.http_clients._types import IHttpClient
    from crawlee.proxy_configuration import ProxyInfo
    from crawlee.storage_backends.models import ProcessedRequest

    from ._types import RequestLoaderStatus


logger = getLogger(__name__)


class SitemapRequestLoaderState(BaseModel):
    """State model for persisting sitemap request loader data.

    The crawler processes one sitemap at a time. The current sitemap is stored in `in_progress_sitemap_url`.
    The `parse_sitemap` function parses the sitemap and returns elements as an async iterator. Each element retrieved
    from the iterator is processed based on its type. If the element is a `NestedSitemap`, its URL is added to
    `pending_sitemap_urls` if it hasn't been processed yet (not in `processed_sitemap_urls`). If the element is a
    `SitemapUrl`, the system checks whether it already exists in `current_sitemap_processed_urls`. If it exists,
    the loader was restarted from a saved state and the URL is skipped.

    If the URL is new, it is first added to `url_queue`, then to `current_sitemap_processed_urls`, and `total_count` is
    incremented by 1. When all elements from the current sitemap iterator have been processed, `in_progress_sitemap_url`
    is set to `None`, the sitemap URL is added to `processed_sitemap_urls`, and `current_sitemap_processed_urls` is
    cleared. The next sitemap is retrieved from `pending_sitemap_urls`, skipping any URLs that already exist in
    `processed_sitemap_urls`. If `pending_sitemap_urls` is empty, `completed` is set to `True`.

    When `fetch_next_request` is called, a request is built from the first URL in `url_queue`. If that raises an error,
    the URL stays in `url_queue`. Otherwise, the URL is removed from `url_queue`, the request is added to
    `request_data` and its URL to `in_progress`. The URL is skipped, and `total_count` is decremented by 1, if it is
    invalid, if `transform_request_function` leaves it out, or if another sitemap lists it too and it's still in
    `in_progress`. When `mark_request_as_handled` is called for the request, it is removed from both and
    `handled_count` is incremented by 1. A URL that another sitemap lists after its request is handled is served again.

    During initial startup or restart after persistence, state validation occurs in `_get_state`. If both
    `pending_sitemap_urls` and `in_progress_sitemap_url` are empty and `completed` is False, this indicates a
    fresh start. In this case, `self._sitemap_urls` are moved to `pending_sitemap_urls`. Otherwise, the system is
    restarting from a persisted state. If `in_progress` contains any URLs, they are moved back to `url_queue` and
    `in_progress` is cleared. Their requests stay in `request_data`, so `fetch_next_request` serves them again as
    they were, without `transform_request_function`.
    """

    model_config = ConfigDict(alias_generator=to_camel, validate_by_name=True, validate_by_alias=True)

    url_queue: deque[str]
    """Queue of URLs extracted from sitemaps and ready for processing."""

    in_progress: set[str] = set()
    """Set of request URLs currently being processed."""

    request_data: dict[str, Request] = {}
    """Requests returned by `fetch_next_request` and not handled yet, by URL."""

    pending_sitemap_urls: deque[str]
    """Queue of sitemap URLs that need to be fetched and processed."""

    in_progress_sitemap_url: str | None = None
    """The sitemap URL currently being processed."""

    current_sitemap_processed_urls: set[str] = set()
    """URLs from the current sitemap that have been added to the queue."""

    processed_sitemap_urls: set[str] = set()
    """Set of processed sitemap URLs."""

    sitemap_depths: dict[str, int] = {}
    """Nesting depth of each known sitemap URL, used to bound how far nested sitemap chains are followed."""

    completed: Annotated[bool, Field(alias='sitemapCompleted')] = False
    """Whether all sitemaps have been fully processed."""

    total_count: int = 0
    """Total number of URLs found and added to the queue from all processed sitemaps."""

    handled_count: int = 0
    """Number of URLs that have been successfully handled."""


@docs_group('Request loaders')
class SitemapRequestLoader(RequestLoader):
    """A request loader that reads URLs from sitemap(s).

    The loader is designed to handle sitemaps that follow the format described in the Sitemaps protocol
    (https://www.sitemaps.org/protocol.html). It supports both XML and plain text sitemap formats.
    Note that HTML pages containing links are not supported - those should be handled by regular crawlers
    and the `enqueue_links` functionality.

    The loader fetches and parses sitemaps in the background, allowing crawling to start
    before all URLs are loaded. It supports filtering URLs using glob and regex patterns.

    The loader persists its state by default, allowing it to resume from where it left off after interruption.
    """

    def __init__(
        self,
        sitemap_urls: list[str],
        http_client: IHttpClient,
        *,
        proxy_info: ProxyInfo | None = None,
        include: list[re.Pattern[Any] | Glob] | None = None,
        exclude: list[re.Pattern[Any] | Glob] | None = None,
        enqueue_strategy: EnqueueStrategy = 'same-hostname',
        sitemap_retries: int = 3,
        sitemap_timeout: timedelta | None = timedelta(seconds=30),
        max_buffer_size: int = 200,
        persistence_enabled: bool = True,
        persist_state_key: str = 'CRAWLEE_SITEMAP_REQUEST_LOADER_STATE',
        transform_request_function: Callable[[RequestOptions], RequestOptions | RequestTransformAction] | None = None,
    ) -> None:
        """Initialize the sitemap request loader.

        Args:
            sitemap_urls: List of sitemap URLs to fetch and parse for request URLs.
            proxy_info: Optional proxy to use for fetching sitemaps.
            include: List of glob or regex patterns to include URLs. A regex may match anywhere in the URL, like
                `re.search`. A glob must match the whole URL and is case-insensitive.
            exclude: List of glob or regex patterns to exclude URLs, matched the same way as `include`.
            enqueue_strategy: Strategy used to decide which sitemap-derived URLs (both nested-sitemap entries and
                URL entries) are kept relative to the parent sitemap URL. Defaults to `'same-hostname'`, matching
                the sitemap protocol's same-host expectation and the `enqueue_links` default; pass `'all'` to
                disable filtering. Note: regardless of `enqueue_strategy`, entries with non-`http(s)` schemes are
                always filtered out.
            sitemap_retries: Maximum number of retries of a failed sitemap fetch.
            sitemap_timeout: Timeout for each attempt to fetch a sitemap, including reading its body, or `None` for no
                timeout. Reading pauses while the buffer is full, so a slow crawl of a large sitemap needs a higher
                one, or the rest of the sitemap is skipped.
            max_buffer_size: Maximum number of URLs to buffer in memory, at least 1.
            http_client: the HTTP client to use for fetching sitemaps.
            persistence_enabled: Whether to persist the loader's state in the default `KeyValueStore`, allowing it to
                resume from where it left off after interruption.
            persist_state_key: The key under which the loader's state is stored in the `KeyValueStore`. All loaders
                share the default key, so give each loader its own when you use more than one.
            transform_request_function: An optional function to transform requests
                generated by the loader. It receives `RequestOptions` with `url` and should return either
                modified `RequestOptions` or a `RequestTransformAction`. An invalid URL is skipped with a warning. An
                error in the function or in the options it returns is raised from `fetch_next_request`, and the next
                call tries the same URL again.

        Raises:
            ValueError: If `sitemap_retries` is negative or `max_buffer_size` is less than 1.
        """
        if sitemap_retries < 0:
            raise ValueError(f'sitemap_retries must not be negative, got {sitemap_retries}.')
        if max_buffer_size < 1:
            raise ValueError(f'max_buffer_size must be at least 1, got {max_buffer_size}.')

        self._http_client = http_client
        self._sitemap_urls = sitemap_urls
        self._include = include
        self._exclude = exclude
        self._enqueue_strategy = enqueue_strategy
        self._sitemap_retries = sitemap_retries
        self._sitemap_timeout = sitemap_timeout
        self._proxy_info = proxy_info
        self._max_buffer_size = max_buffer_size
        self._transform_request_function = transform_request_function

        # Synchronization for queue operations
        self._queue_has_capacity = asyncio.Event()
        self._queue_has_capacity.set()
        self._queue_lock = asyncio.Lock()

        # Initialize recoverable state
        self._state = RecoverableState(
            default_state=SitemapRequestLoaderState(
                url_queue=deque(),
                pending_sitemap_urls=deque(),
            ),
            persistence_enabled=persistence_enabled,
            persist_state_key=persist_state_key,
            logger=logger,
        )

        # Kept apart from `self._state.is_initialized`, which `close` resets, so that a call after `close` doesn't
        # set the state up again.
        self._initialized = False
        self._closed = False

        # Start background loading
        self._loading_task = asyncio.create_task(self._load_sitemaps())

    async def __aenter__(self) -> SitemapRequestLoader:
        """Enter the context manager."""
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        """Exit the context manager."""
        await self.close()

    @override
    async def get_total_count(self) -> int:
        """Return the total number of URLs found so far."""
        state = await self._get_state()
        return state.total_count

    @override
    async def get_handled_count(self) -> int:
        """Return the number of URLs that have been handled."""
        state = await self._get_state()
        return state.handled_count

    @override
    async def get_pending_count(self) -> int:
        """Return the number of URLs found so far that haven't been handled yet."""
        state = await self._get_state()
        return len(state.url_queue) + len(state.in_progress)

    @override
    async def check_readiness(self) -> RequestLoaderStatus:
        state = await self._get_state()
        if state.url_queue:
            return ReadyStatus()

        # More URLs may arrive while the sitemaps are still being loaded.
        if not self._loading_task.done():
            return WaitingStatus()

        return WaitingStatus() if state.in_progress else FinishedStatus()

    @override
    async def fetch_next_request(self) -> Request | None:
        """Fetch the next request to process.

        With no URL buffered, the call waits for the sitemaps to provide one. A call that skipped every buffered URL
        returns `None` right away, even if the sitemaps may still provide more.
        """
        has_skipped = False
        while True:
            state = await self._get_state()
            if not state.url_queue:
                # More URLs may arrive while the sitemaps are still being loaded. After skipping the buffered URLs, the
                # call returns without waiting for them, since a crawler limits how long a fetch can take.
                if has_skipped or self._loading_task.done():
                    return None
                await asyncio.sleep(0.1)
                continue

            async with self._queue_lock:
                # Double-check if the queue is still not empty after acquiring the lock
                if not state.url_queue:
                    continue

                # The URL is taken only once its request exists, so an error in `transform_request_function` doesn't
                # lose it. A request restored as in progress is served again as it was.
                url = state.url_queue[0]
                request = state.request_data.get(url) or self._create_request(url)
                state.url_queue.popleft()

                if len(state.url_queue) < self._max_buffer_size:
                    self._queue_has_capacity.set()

                # The URL is to be skipped, or its request is still being processed, because the URL was listed again or
                # `transform_request_function` returned it for another one.
                if request is None or request.url in state.in_progress:
                    state.total_count -= 1
                    has_skipped = True
                    continue
                state.in_progress.add(request.url)
                state.request_data[request.url] = request

            return request

    @override
    async def mark_request_as_handled(self, request: Request) -> ProcessedRequest | None:
        """Mark a request as successfully handled.

        Raises:
            ValueError: If the request isn't being processed.
        """
        state = await self._get_state()
        if request.url not in state.in_progress:
            raise ValueError(f'The request is not being processed (url: {request.url}).')

        state.in_progress.remove(request.url)
        del state.request_data[request.url]
        state.handled_count += 1
        return None

    async def start(self) -> None:
        """Start the sitemap loading process."""
        if self._loading_task and not self._loading_task.done():
            return
        self._loading_task = asyncio.create_task(self._load_sitemaps())

    async def abort_loading(self) -> None:
        """Abort the sitemap loading process."""
        if self._loading_task and not self._loading_task.done():
            self._loading_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._loading_task

    async def persist_state(self) -> None:
        """Persist the loader's state to the key-value store, raising if the write fails.

        Does nothing with persistence disabled.
        """
        # Loads the persisted record first, so that a call before the first use writes the restored state.
        await self._get_state()
        await self._state.persist_state()

    async def close(self) -> None:
        """Close the request loader."""
        self._closed = True
        await self.abort_loading()
        await self._state.teardown()

    async def _get_state(self) -> SitemapRequestLoaderState:
        """Initialize and return the current state."""
        if self._initialized:
            return self._state.current_value

        async with self._queue_lock:
            # Re-check if state got initialized while waiting for the lock
            if self._initialized:
                return self._state.current_value

            await self._state.initialize()

            # Initialize pending sitemaps on first run
            has_sitemap_for_processing = (
                self._state.current_value.pending_sitemap_urls or self._state.current_value.in_progress_sitemap_url
            )
            if not has_sitemap_for_processing and not self._state.current_value.completed:
                self._state.current_value.pending_sitemap_urls.extend(self._sitemap_urls)
                for sitemap_url in self._sitemap_urls:
                    self._state.current_value.sitemap_depths.setdefault(sitemap_url, 0)

            if self._state.current_value.in_progress:
                self._state.current_value.url_queue.extendleft(self._state.current_value.in_progress)
                self._state.current_value.in_progress.clear()

            if len(self._state.current_value.url_queue) >= self._max_buffer_size:
                # Notify that the queue is full
                self._queue_has_capacity.clear()

            self._initialized = True

            # A loader closed before its first use had no listener to remove then, so it's removed right away.
            if self._closed:
                await self._state.teardown()

            return self._state.current_value

    def _create_request(self, url: str) -> Request | None:
        """Create the request for `url`, or return `None` if the URL is to be skipped."""
        request_options = RequestOptions(url=url, enqueue_strategy=self._enqueue_strategy)

        if self._transform_request_function:
            transformed_options = self._transform_request_function(request_options)
            if transformed_options == 'skip':
                return None
            if transformed_options != 'unchanged':
                request_options = transformed_options

        # `transform_request_function` can return an invalid URL, and a restored state can hold one.
        request_url = request_options['url']
        ok, reason = filter_url(target=request_url, strategy='all', origin=request_url)
        if not ok:
            logger.warning('Skipping sitemap URL %r (request URL %r): %s', url, request_url, reason)
            return None

        return Request.from_url(**request_options)

    def _passes_filters(self, target: str, parent: URL, kind: str) -> bool:
        """Filter `target` by URL scheme and enqueue strategy, logging the reason if rejected."""
        ok, reason = filter_url(target=target, strategy=self._enqueue_strategy, origin=parent)
        if not ok:
            logger.warning('Skipping %s %r (parent %r): %s.', kind, target, str(parent), reason)
            return False
        return True

    async def _load_sitemaps(self) -> None:
        """Load URLs from sitemaps in the background."""
        try:
            # Get actual state
            while (state := await self._get_state()) and (state.pending_sitemap_urls or state.in_progress_sitemap_url):
                # Get sitemap URL for parsing
                sitemap_url = state.in_progress_sitemap_url
                if not sitemap_url:
                    sitemap_url = state.pending_sitemap_urls.popleft()
                    # Skip processed urls
                    if sitemap_url in state.processed_sitemap_urls:
                        continue
                    state.in_progress_sitemap_url = sitemap_url

                # Depth of the sitemap currently being processed; nested sitemaps found in it are one level deeper.
                # This bounds a malicious chain of unique nested sitemap URLs, which exact-URL dedup alone cannot.
                current_depth = state.sitemap_depths.get(sitemap_url, 0)

                parse_options = ParseSitemapOptions(
                    max_depth=0,
                    emit_nested_sitemaps=True,
                    sitemap_retries=self._sitemap_retries,
                    enqueue_strategy=self._enqueue_strategy,
                    timeout=self._sitemap_timeout,
                )
                try:
                    parsed_sitemap_url = URL(sitemap_url)
                    async with aclosing(
                        parse_sitemap(
                            [SitemapSource(type='url', url=sitemap_url)],
                            self._http_client,
                            proxy_info=self._proxy_info,
                            options=parse_options,
                        )
                    ) as sitemap_items:
                        async for item in sitemap_items:
                            if isinstance(item, NestedSitemap):
                                # Add nested sitemap to queue
                                if (
                                    item.loc not in state.pending_sitemap_urls
                                    and item.loc not in state.processed_sitemap_urls
                                ):
                                    if current_depth >= DEFAULT_MAX_DEPTH:
                                        logger.warning(
                                            'Skipping nested sitemap %r: max depth %s reached.',
                                            item.loc,
                                            DEFAULT_MAX_DEPTH,
                                        )
                                        continue
                                    if not self._passes_filters(item.loc, parsed_sitemap_url, 'nested sitemap'):
                                        continue
                                    state.pending_sitemap_urls.append(item.loc)
                                    state.sitemap_depths[item.loc] = current_depth + 1
                                continue

                            if isinstance(item, SitemapUrl):
                                url = item.loc

                                state = await self._get_state()

                                # Skip if already processed
                                if url in state.current_sitemap_processed_urls:
                                    continue

                                # Check if URL should be included
                                if not check_url_patterns(url, self._include, self._exclude):
                                    continue

                                if not self._passes_filters(url, parsed_sitemap_url, 'sitemap URL'):
                                    continue

                                # Check if we have capacity in the queue
                                await self._queue_has_capacity.wait()

                                async with self._queue_lock:
                                    state.url_queue.append(url)
                                    state.current_sitemap_processed_urls.add(url)
                                    state.total_count += 1
                                    if len(state.url_queue) >= self._max_buffer_size:
                                        # Notify that the queue is full
                                        self._queue_has_capacity.clear()
                except Exception:
                    # A sitemap that fails to load is marked processed and skipped, so one dead sitemap
                    # does not abandon the remaining pending sitemaps.
                    logger.warning('Failed to load sitemap %s, skipping it.', sitemap_url)

                # Clear current sitemap after processing
                state = await self._get_state()
                current_sitemap_url = state.in_progress_sitemap_url
                state.in_progress_sitemap_url = None
                if current_sitemap_url:
                    state.processed_sitemap_urls.add(current_sitemap_url)
                    state.sitemap_depths.pop(current_sitemap_url, None)
                state.current_sitemap_processed_urls.clear()

            # Mark as completed after processing all sitemap urls
            state.completed = True

        except Exception:
            # Not re-raised: nothing retrieves the task's exception (`check_readiness` only checks doneness), so it
            # would only resurface as an "exception was never retrieved" asyncio error when the task is collected.
            logger.exception('Error loading sitemaps')
