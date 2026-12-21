from __future__ import annotations

import asyncio
import gzip
import threading
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Iterable, Iterator
from logging import getLogger
from typing import TYPE_CHECKING, Annotated, Any, Self

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError
from pydantic.alias_generators import to_camel
from typing_extensions import override

from crawlee._request import Request
from crawlee._service_locator import active_service_locator
from crawlee._utils.docs import docs_group
from crawlee._utils.ids import validate_key
from crawlee.request_loaders._request_loader import RequestLoader

from ._types import FinishedStatus, ReadyStatus, WaitingStatus

if TYPE_CHECKING:
    from types import TracebackType

    from ._types import RequestLoaderStatus

logger = getLogger(__name__)

# The most items that one read of the source takes. The list transforms the items of a read at once, so a larger read
# would hold up the event loop for longer.
_MAX_READ_SIZE = 1000

_REQUESTS_ADAPTER = TypeAdapter(list[Request])


def _retrieve_exception(read: asyncio.Future[Any]) -> None:
    if not read.cancelled():
        read.exception()


@docs_group('Request loaders')
class RequestListState(BaseModel):
    """The crawling position of a `RequestList`, as returned by `RequestList.get_state`."""

    model_config = ConfigDict(alias_generator=to_camel, validate_by_name=True, validate_by_alias=True)

    next_index: Annotated[int, Field(ge=0)] = 0
    """The number of requests fetched from the list."""

    next_unique_key: str | None = None
    """The unique key of the request at `next_index`, used to check that the list hasn't changed."""

    in_progress: set[str] = set()
    """The unique keys of the fetched requests that haven't been handled yet."""


class RequestListData(BaseModel):
    requests: Annotated[list[Request], Field()]


@docs_group('Request loaders')
class RequestList(RequestLoader):
    """Represents a (potentially very large) list of URLs to crawl."""

    def __init__(
        self,
        requests: Iterable[str | Request] | AsyncIterable[str | Request] | None = None,
        *,
        name: str | None = None,
        persist_state_key: str | None = None,
        persist_requests_key: str | None = None,
        state: RequestListState | None = None,
        keep_duplicate_urls: bool = False,
    ) -> None:
        """Initialize a new instance.

        Args:
            requests: The request objects (or their string representations) to be added to the provider. The list
                serves only the first request with a given unique key.
            name: A name of the request list.
            persist_state_key: A key for persisting the progress information of the RequestList. If you do not pass a
                key but pass a `name`, the key is `CRAWLEE_REQUEST_LIST_STATE_{name}`. Otherwise, state will not be
                persisted.
            persist_requests_key: A key for persisting the request data loaded from the `requests` iterator. If
                specified, the request data will be stored in the KeyValueStore to make sure that they don't change over
                time. This is useful if the `requests` iterator pulls the data dynamically. The list then reads the
                whole iterator on first use, so the iterator must be finite. If you do not pass a key but pass a `name`,
                the key is `CRAWLEE_REQUEST_LIST_REQUESTS_{name}`. Pass an empty string to keep the `name` without
                persisting the requests.
            state: The crawling position to start from when there is no persisted state to restore, such as one
                returned by `get_state`.
            keep_duplicate_urls: Prefix the unique key of each URL given as a string with its position among the
                requests the list serves, so that a URL listed more than once is served each time. A `Request` keeps
                its unique key. An endless source that repeats URL strings needs this option. Turning it on or off
                changes the unique keys, so it needs a fresh persisted state and requests record.

        Raises:
            ValueError: If a persistence key, including one built from `name`, isn't a valid key-value store key.
        """
        from crawlee._utils.recoverable_state import RecoverableState  # noqa: PLC0415

        self._name = name

        self._next: tuple[Request | None, Request | None] = (None, None)
        self._requests_to_retry = deque[Request]()

        if name is not None:
            if persist_state_key is None:
                persist_state_key = f'CRAWLEE_REQUEST_LIST_STATE_{name}'
            if persist_requests_key is None:
                persist_requests_key = f'CRAWLEE_REQUEST_LIST_REQUESTS_{name}'

        self._persist_state_key = persist_state_key
        # Taken at creation, so that the list keeps its data in one storage backend, whichever crawler uses it.
        self._service_locator = active_service_locator.get()
        self._state = RecoverableState(
            default_state=state if state is not None else RequestListState(),
            persistence_enabled=bool(persist_state_key),
            persist_state_key=persist_state_key or '',
            logger=logger,
        )

        if persist_requests_key:
            validate_key(persist_requests_key)

        self._persist_requests_key = persist_requests_key
        self._keep_duplicate_urls = keep_duplicate_urls
        self._unique_keys = set[str]()
        self._kept_count = 0

        self._requests: Iterable[str | Request] | AsyncIterator[str | Request]
        if isinstance(requests, AsyncIterable):
            self._requests = requests.__aiter__()
        elif requests is None:
            self._requests = []
        else:
            self._requests = requests

        self._sync_iterator: Iterator[str | Request] | None = None
        self._source_buffer = deque[str | Request]()
        self._source_ended = False
        self._requests_lock: asyncio.Lock | None = None
        self._pending_read: asyncio.Future[list[str | Request]] | None = None
        self._initialized = False
        self._load_error: BaseException | None = None
        self._source_read_started = False
        self._closed = False
        self._initialize_lock = asyncio.Lock()

    async def __aenter__(self) -> Self:
        """Enter the context manager."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        """Exit the context manager and close the request list."""
        await self.close()

    async def _get_state(self) -> RequestListState:
        if not self._initialized:
            async with self._initialize_lock:
                if not self._initialized:
                    # A load that failed after it started reading the source can't run again, since it would persist
                    # only the rest of the source, or skip to the saved position from the wrong place.
                    if self._load_error is not None:
                        raise RuntimeError(
                            "The request list failed to load, so it can't be used."
                        ) from self._load_error
                    try:
                        await self._initialize()
                        self._initialized = True
                    except BaseException as error:
                        if self._source_read_started:
                            self._load_error = error
                            # Nothing reads the source after a failed load, so the load cancels a read it left running.
                            if self._pending_read is not None:
                                self._pending_read.cancel()
                        raise
                    finally:
                        # A list closed before its first use had no listener to remove then, so it's removed right away.
                        if self._closed:
                            await self._state.teardown()

        return self._state.current_value

    @staticmethod
    def _parse_persisted_requests(value: Any) -> RequestListData:
        """Parse the requests record: a gzipped JSON array of requests, or a JSON object with a `requests` field."""
        if isinstance(value, bytes):
            return RequestListData(requests=_REQUESTS_ADAPTER.validate_json(gzip.decompress(value)))
        return RequestListData.model_validate(value)

    async def _initialize(self) -> None:
        from crawlee.storages import KeyValueStore  # noqa: PLC0415

        state = await self._state.initialize()
        requests_to_persist: RequestListData | None = None

        # If the RequestList is configured to persist request data, ensure that a copy of request data is used
        if self._persist_requests_key:
            key_value_store = await KeyValueStore.open(
                configuration=self._service_locator.get_configuration(),
                storage_backend=self._service_locator.get_storage_backend(),
            )
            persisted_requests = await key_value_store.get_value(self._persist_requests_key)

            if persisted_requests is None:
                requests_data = RequestListData(requests=[])
                # Not `self._unique_keys`, since the requests after the position are read through it again.
                unique_keys = set[str]()
                self._source_read_started = True
                # Not through `_read_source`, where `close()` ends the source, which would persist only a part of it.
                while not self._source_ended:
                    for processing_request in await self._read_items(_MAX_READ_SIZE):
                        try:
                            request = self._to_unique_request(
                                processing_request, unique_keys, len(requests_data.requests)
                            )
                        except ValidationError:
                            logger.warning('Invalid request encountered in the request list: %s', processing_request)
                            continue
                        if request is not None:
                            requests_data.requests.append(request)
                requests_to_persist = requests_data
            else:
                requests_data = self._parse_persisted_requests(persisted_requests)
                # A record that v1 persisted can hold a unique key more than once.
                requests_data.requests = self._transform_requests(requests_data.requests)
                logger.debug('Restored the requests of the request list from the key %s.', self._persist_requests_key)

            fetched_requests = requests_data.requests[: state.next_index]
            fetched_count = len(fetched_requests)
            # The persisted requests take the place of the source, so the rest is served from memory.
            self._source_buffer.extend(requests_data.requests[state.next_index :])
            self._source_ended = True
        # If not using persistent request data, advance the request iterator
        else:
            # Only the in-progress requests are kept, so that skipping a large source doesn't hold all of it in memory.
            fetched_requests = []
            fetched_count = 0
            async for request in self._dequeue_requests(state.next_index):
                fetched_count += 1
                if request.unique_key in state.in_progress:
                    fetched_requests.append(request)

        # Check consistency of the stored state and the request iterator: the list must reach the saved position, and
        # the request at the position must have the saved unique key.
        if fetched_count < state.next_index:
            raise RuntimeError(
                f'Too few requests to restore the position at index {state.next_index}, the list has {fetched_count}'
            )
        if (unique_key_to_check := state.next_unique_key) is not None:
            await self._ensure_next_request()

            next_unique_key = self._next[0].unique_key if self._next[0] is not None else None
            if next_unique_key != unique_key_to_check:
                raise RuntimeError(
                    f"""Mismatch at index {state.next_index} in persisted requests - Expected unique key `{
                        unique_key_to_check
                    }`, got `{next_unique_key}`"""
                )

        # Persisted only after the checks above, so that a mismatch doesn't persist requests that the saved position
        # doesn't fit.
        if self._persist_requests_key and requests_to_persist is not None:
            key_value_store = await KeyValueStore.open(
                configuration=self._service_locator.get_configuration(),
                storage_backend=self._service_locator.get_storage_backend(),
            )
            # A gzipped JSON array of the requests, the same as in Crawlee JS, keeps the record of a large list small.
            serialized_requests = _REQUESTS_ADAPTER.dump_json(requests_to_persist.requests, by_alias=True)
            await key_value_store.set_value(
                self._persist_requests_key,
                gzip.compress(serialized_requests),
                content_type='application/octet-stream',
            )

        # The requests that were in progress when the state was persisted are served again first. An in-progress key
        # missing among the fetched requests can't be served again, so it's dropped: it's either ahead of `next_index`,
        # to be fetched anyway, or unknown. Dropping waits for the checks above, so a mismatch leaves the record intact.
        requests_to_retry = {
            request.unique_key: request for request in fetched_requests if request.unique_key in state.in_progress
        }
        if dropped_keys := state.in_progress.difference(requests_to_retry):
            logger.warning(
                "RequestList's in-progress field is not consistent, skipping invalid in-progress entries",
                extra={'delete_from_in_progress': sorted(dropped_keys)},
            )
        self._requests_to_retry.extend(requests_to_retry.values())
        state.in_progress.intersection_update(requests_to_retry)

    @property
    def name(self) -> str | None:
        return self._name

    @override
    async def get_handled_count(self) -> int:
        state = await self._get_state()
        return state.next_index - len(state.in_progress)

    @override
    async def get_total_count(self) -> int:
        state = await self._get_state()
        return state.next_index

    @override
    async def get_pending_count(self) -> int:
        # The source is read lazily, so like the total count, this leaves out the requests not fetched yet.
        state = await self._get_state()
        return len(state.in_progress)

    @override
    async def check_readiness(self) -> RequestLoaderStatus:
        state = await self._get_state()
        if self._requests_to_retry or self._next[0] is not None:
            return ReadyStatus()

        # A read in flight, such as one left behind by a cancelled fetch, can take as long as the source does, so the
        # list reports waiting instead of waiting for it.
        if self._pending_read is not None and not self._pending_read.done():
            return WaitingStatus()

        await self._ensure_next_request()
        if self._next[0] is not None:
            return ReadyStatus()

        return WaitingStatus() if state.in_progress else FinishedStatus()

    @override
    async def fetch_next_request(self) -> Request | None:
        state = await self._get_state()
        if self._requests_to_retry:
            return self._requests_to_retry.popleft()

        # Both requests are read before the state changes, so that a failing or cancelled read can't leave a request in
        # progress without returning it.
        await self._ensure_next_request()

        if self._next[0] is None:
            return None

        state.in_progress.add(self._next[0].unique_key)

        next_request = self._next[0]
        state.next_index += 1
        state.next_unique_key = self._next[1].unique_key if self._next[1] is not None else None

        self._next = (self._next[1], None)

        return next_request

    @override
    async def mark_request_as_handled(self, request: Request) -> None:
        """Mark a request as successfully handled.

        Raises:
            ValueError: If the request isn't being processed.
        """
        state = await self._get_state()
        if request.unique_key not in state.in_progress:
            raise ValueError(f'The request is not being processed (unique key: {request.unique_key}).')

        state.in_progress.remove(request.unique_key)

    async def get_state(self) -> RequestListState:
        """Return a copy of the crawling position, which the `state` option of another request list accepts."""
        state = await self._get_state()
        return state.model_copy(deep=True)

    async def persist_state(self) -> None:
        """Persist the crawling position to the key-value store, raising if the write fails.

        Does nothing without a `persist_state_key`.
        """
        if not self._persist_state_key:
            return

        # Loads the persisted record first, so that a call before the first use writes the restored position.
        await self._get_state()
        await self._state.persist_state()

    async def close(self) -> None:
        """Stop persisting the crawling position on PERSIST_STATE events and persist it one last time.

        Call this, or use the request list as an async context manager, once you're done with it, so that it doesn't
        stay registered on the event manager.
        """
        self._closed = True
        await self._state.teardown()
        # A read in flight would keep the source open. A finished one is skipped, since it may belong to an event loop
        # that has ended.
        if self._pending_read is not None and not self._pending_read.done():
            self._pending_read.cancel()
            # Not every cancel ends the source, such as one that an async iterator ignores or one before the read
            # starts, so the list stops reading it here.
            self._source_ended = True
            await asyncio.wait([self._pending_read])

    async def _ensure_next_request(self) -> None:
        if self._requests_lock is None:
            self._requests_lock = asyncio.Lock()

        async with self._requests_lock:
            # Each request is kept as soon as it's read, so that a failing read doesn't drop the one read before it.
            if self._next[0] is None:
                async for request in self._dequeue_requests(1):
                    self._next = (request, None)
            if self._next[1] is None:
                async for request in self._dequeue_requests(1):
                    self._next = (self._next[0], request)

    async def _dequeue_requests(self, count: int) -> AsyncGenerator[Request]:
        while count > 0:
            try:
                processing_request = await self._read_source(count)
                try:
                    request = self._to_unique_request(processing_request, self._unique_keys, self._kept_count)
                except ValidationError:
                    logger.warning('Invalid request encountered in the request list: %s', processing_request)
                    continue
                if request is None:
                    continue
                self._kept_count += 1
                yield request
            except StopAsyncIteration:
                return
            count -= 1

    def _to_unique_request(self, item: str | Request, unique_keys: set[str], position: int) -> Request | None:
        """Transform a source item into a request and add its key to `unique_keys`, or return `None` if it's there.

        A URL string under `keep_duplicate_urls` gets `position` as a key prefix instead, which makes the key unique and
        different from the key of any URL.
        """
        request = self._transform_request(item)
        if self._keep_duplicate_urls and isinstance(item, str):
            return request.model_copy(update={'unique_key': f'{position}|{request.unique_key}'})

        if request.unique_key in unique_keys:
            if self._keep_duplicate_urls:
                logger.warning(
                    'Duplicate unique key %s found while `keep_duplicate_urls` is set. Check the unique keys of your '
                    'requests.',
                    request.unique_key,
                )
            return None

        unique_keys.add(request.unique_key)
        return request

    async def _read_source(self, read_size: int) -> str | Request:
        """Read the next item of the source, raising `StopAsyncIteration` at its end.

        Up to `read_size` items are read at once and buffered. A failed read loses the items read with it, so only a
        load, which a failure makes final, reads more than one. A cancelled call leaves the read running and the next
        call takes its items, so that the cancel neither loses them nor closes the source.
        """
        self._source_read_started = True
        if self._source_buffer:
            return self._source_buffer.popleft()

        # A read that `close()` couldn't stop still hands over its items, so the end counts only without one.
        if self._pending_read is None:
            if self._source_ended:
                raise StopAsyncIteration
            self._pending_read = asyncio.ensure_future(self._read_items(min(read_size, _MAX_READ_SIZE)))
            # A list abandoned after a cancelled read never takes its result, so asyncio would log its exception.
            self._pending_read.add_done_callback(_retrieve_exception)

        # Unlike awaiting the read, `asyncio.wait` doesn't cancel it when the caller is cancelled.
        if not self._pending_read.done():
            await asyncio.wait([self._pending_read])

        read = self._pending_read
        self._pending_read = None
        # A cancelled read returns no items, so a new read takes its place, unless the source has ended, as it does on
        # `close()` and after a cancelled read of a sync source.
        if read.cancelled():
            return await self._read_source(read_size)

        self._source_buffer.extend(read.result())
        if not self._source_buffer:
            raise StopAsyncIteration
        return self._source_buffer.popleft()

    async def _read_items(self, count: int) -> list[str | Request]:
        """Read up to `count` items of the source, fewer only at its end. A sync source is read in a worker thread."""
        source = self._requests
        if isinstance(source, AsyncIterator):
            items = list[str | Request]()
            while len(items) < count:
                try:
                    items.append(await anext(source))
                except StopAsyncIteration:
                    break
        else:
            stop = threading.Event()
            try:
                items = await asyncio.to_thread(self._read_sync_items, source, count, stop)
            except asyncio.CancelledError:
                # The cancel doesn't stop the worker thread, so `stop` makes it return after the item it's reading. Any
                # item it has read is lost, so the source ends here, since reading on past the gap would make a saved
                # position point at the wrong request.
                stop.set()
                self._source_ended = True
                raise

        if len(items) < count:
            self._source_ended = True
        return items

    def _read_sync_items(
        self, source: Iterable[str | Request], count: int, stop: threading.Event
    ) -> list[str | Request]:
        """Read up to `count` items of a sync source, stopping early once `stop` is set."""
        if self._sync_iterator is None:
            # Created on the first read, so that a source that a requests record replaces is never iterated.
            self._sync_iterator = iter(source)

        items = list[str | Request]()
        for item in self._sync_iterator:
            items.append(item)
            if len(items) == count or stop.is_set():
                break
        return items
