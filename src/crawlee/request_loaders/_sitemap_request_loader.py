from __future__ import annotations

import asyncio
from collections import deque
from contextlib import aclosing, suppress
from datetime import timedelta
from itertools import chain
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

    Each active sitemap has its own set of emitted URLs in `sitemap_progress`. On restart the loader processes
    those sources before `pending_sitemap_urls`, skipping the URLs each has already queued. Finishing a sitemap
    releases its set and moves the source to `processed_sitemap_urls`.

    When `fetch_next_request` is called, a URL is extracted from `url_queue`, and the request built from it is added
    to `request_data` and its URL to `in_progress`. A URL that another sitemap lists too is skipped while it's still
    in `in_progress`, and `total_count` is decremented by 1. When `mark_request_as_handled` is called for the request,
    it is removed from both and `handled_count` is incremented by 1. A URL that another sitemap lists after its
    request is handled is served again.

    On restart, requests in `in_progress` move back to `url_queue`. They stay in `request_data`, so
    `fetch_next_request` serves them again as they were, without `transform_request_function`.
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

    sitemap_progress: dict[str, set[str]] = {}
    """URLs already queued per unfinished sitemap."""

    in_progress_sitemap_url: str | None = Field(default=None, exclude=True)
    """Source from the earlier state format, moved into `sitemap_progress` by `_get_state`."""

    current_sitemap_processed_urls: set[str] = Field(default_factory=set, exclude=True)
    """URLs already queued from that source in the earlier state format."""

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
        concurrency: int = 1,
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
            concurrency: Maximum number of sitemaps to load at once within one nesting level. Defaults to 1.
                Pages can arrive in any order. The next level waits for the slowest sitemap at this level.
                All downloads share one buffer. Waiting for space counts towards `sitemap_timeout`, so a slow
                consumer can cause more timeouts. Increase `sitemap_timeout` or `max_buffer_size` as needed.
            max_buffer_size: Maximum number of URLs to buffer in memory across all sources.
            http_client: the HTTP client to use for fetching sitemaps.
            persistence_enabled: Whether to persist the loader's state in the default `KeyValueStore`, allowing it to
                resume from where it left off after interruption.
            persist_state_key: The key under which the loader's state is stored in the `KeyValueStore`. All loaders
                share the default key, so give each loader its own when you use more than one.
            transform_request_function: An optional function to transform requests
                generated by the loader. It receives `RequestOptions` with `url` and should return either
                modified `RequestOptions` or a `RequestTransformAction`.

        Raises:
            ValueError: If `sitemap_retries` is negative or either `concurrency` or `max_buffer_size` is less than 1.
        """
        if sitemap_retries < 0:
            raise ValueError(f'sitemap_retries must not be negative, got {sitemap_retries}.')

        if concurrency < 1:
            raise ValueError(f'concurrency must be at least 1, got {concurrency}.')

        if max_buffer_size < 1:
            raise ValueError(f'max_buffer_size must be at least 1, got {max_buffer_size}.')

        self._concurrency = concurrency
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

        self._queue_condition = asyncio.Condition()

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
        self._aborting = False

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
        """Fetch the next request to process."""
        while True:
            state = await self._get_state()
            if not state.url_queue:
                # More URLs may arrive while the sitemaps are still being loaded.
                if self._loading_task.done():
                    return None
                await asyncio.sleep(0.1)
                continue

            async with self._queue_condition:
                # Double-check if the queue is still not empty after acquiring the lock
                if not state.url_queue:
                    continue

                url = state.url_queue.popleft()
                request_option = RequestOptions(url=url, enqueue_strategy=self._enqueue_strategy)

                self._queue_condition.notify()

                # The URL was listed again while its request is still being processed.
                if url in state.in_progress:
                    state.total_count -= 1
                    continue

                # A request restored as in progress is served again as it was.
                if (restored_request := state.request_data.get(url)) is not None:
                    state.in_progress.add(url)
                    return restored_request

                if self._transform_request_function:
                    transform_request_option = self._transform_request_function(request_option)
                    if transform_request_option == 'skip':
                        state.total_count -= 1
                        continue
                    if transform_request_option != 'unchanged':
                        request_option = transform_request_option

                request = Request.from_url(**request_option)
                # `transform_request_function` returned the URL of a request that's still being processed.
                if request.url in state.in_progress:
                    state.total_count -= 1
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

    async def is_sitemap_fully_loaded(self) -> bool:
        """Return whether loading has finished, even if requests are still waiting to be handled.

        Returns `False` while loading or after an interrupted load. It can return `True` even if the loader skipped a
        sitemap after exhausting its retries or read only part of it.
        """
        return (await self._get_state()).completed

    async def start(self) -> None:
        """Start the sitemap loading process."""
        if self._loading_task and not self._loading_task.done():
            return
        self._aborting = False
        self._loading_task = asyncio.create_task(self._load_sitemaps())

    async def abort_loading(self) -> None:
        """Abort the sitemap loading process."""
        if self._loading_task and not self._loading_task.done():
            self._aborting = True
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

        async with self._queue_condition:
            # Re-check if state got initialized while waiting for the lock
            if self._initialized:
                return self._state.current_value

            state = await self._state.initialize()
            if state.in_progress_sitemap_url:
                state.sitemap_progress[state.in_progress_sitemap_url] = state.current_sitemap_processed_urls
                state.in_progress_sitemap_url = None
                state.current_sitemap_processed_urls = set()

            if not state.pending_sitemap_urls and not state.sitemap_progress and not state.completed:
                state.pending_sitemap_urls.extend(self._sitemap_urls)
            for url in chain(state.sitemap_progress, state.pending_sitemap_urls):
                state.sitemap_depths.setdefault(url, 0)

            if state.in_progress:
                state.url_queue.extendleft(state.in_progress)
                state.in_progress.clear()

            self._initialized = True

            # A loader closed before its first use had no listener to remove then, so it's removed right away.
            if self._closed:
                await self._state.teardown()

            return self._state.current_value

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
            state = await self._get_state()
            # Resume interrupted sources first, even when restarting with fewer workers.
            state.pending_sitemap_urls = deque(dict.fromkeys(chain(state.sitemap_progress, state.pending_sitemap_urls)))
            while state.pending_sitemap_urls:
                # Finish each depth before descending so the first visit to a shared child always takes
                # the shortest path, regardless of which parent responds first.
                depth = state.sitemap_depths.get(state.pending_sitemap_urls[0], 0)
                async with asyncio.TaskGroup() as group:
                    for _ in range(min(self._concurrency, len(state.pending_sitemap_urls))):
                        group.create_task(self._load_at_depth(state, depth))

            # TaskGroup allows an individually cancelled worker to leave unfinished progress.
            state.completed = not state.sitemap_progress
        except Exception:
            # Not re-raised: nothing retrieves the task's exception (`check_readiness` only checks doneness), so it
            # would only resurface as an "exception was never retrieved" asyncio error when the task is collected.
            logger.exception('Error loading sitemaps')

    async def _load_at_depth(self, state: SitemapRequestLoaderState, depth: int) -> None:
        """Take one sitemap at a time from the current level until only deeper sitemaps remain."""
        pending = state.pending_sitemap_urls
        while pending and state.sitemap_depths.get(pending[0], 0) == depth:
            sitemap_url = pending.popleft()
            if sitemap_url in state.processed_sitemap_urls:
                continue

            seen = state.sitemap_progress.setdefault(sitemap_url, set())
            try:
                await self._load_sitemap(state, sitemap_url, depth, seen)
            except Exception:
                # One dead sitemap must not abandon the remaining pending sitemaps.
                logger.warning('Failed to load sitemap %s, skipping it.', sitemap_url)

            # Cancellation leaves this sitemap and its emitted URLs available for the next start.
            state.processed_sitemap_urls.add(sitemap_url)
            state.sitemap_depths.pop(sitemap_url, None)
            del state.sitemap_progress[sitemap_url]

    async def _load_sitemap(
        self, state: SitemapRequestLoaderState, sitemap_url: str, depth: int, seen: set[str]
    ) -> None:
        """Queue the pages and child sitemaps from one source."""
        parent = URL(sitemap_url)
        options = ParseSitemapOptions(
            max_depth=0,
            emit_nested_sitemaps=True,
            sitemap_retries=self._sitemap_retries,
            enqueue_strategy=self._enqueue_strategy,
            timeout=self._sitemap_timeout,
        )
        async with aclosing(
            parse_sitemap(
                [SitemapSource(type='url', url=sitemap_url)],
                self._http_client,
                proxy_info=self._proxy_info,
                options=options,
            )
        ) as items:
            async for item in items:
                url = item.loc
                if isinstance(item, NestedSitemap):
                    if url in state.sitemap_depths or url in state.processed_sitemap_urls:
                        continue
                    # This bounds a malicious chain of unique nested sitemap URLs, which exact-URL dedup alone cannot.
                    if depth >= DEFAULT_MAX_DEPTH:
                        logger.warning('Skipping nested sitemap %r: max depth %s reached.', url, DEFAULT_MAX_DEPTH)
                        continue
                    if self._passes_filters(url, parent, 'nested sitemap'):
                        state.pending_sitemap_urls.append(url)
                        state.sitemap_depths[url] = depth + 1
                    continue

                if url in seen or not check_url_patterns(url, self._include, self._exclude):
                    continue
                if not self._passes_filters(url, parent, 'sitemap URL'):
                    continue

                async with self._queue_condition:
                    await self._queue_condition.wait_for(lambda: len(state.url_queue) < self._max_buffer_size)
                    # A producer woken by the last fetch can run before TaskGroup propagates cancellation.
                    if self._aborting:
                        raise asyncio.CancelledError
                    state.url_queue.append(url)
                    seen.add(url)
                    state.total_count += 1
