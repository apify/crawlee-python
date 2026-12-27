from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from logging import getLogger
from typing import TYPE_CHECKING, NamedTuple, cast

from cachetools import LRUCache
from typing_extensions import override

from crawlee import service_locator
from crawlee._utils.docs import docs_group
from crawlee._utils.wait import as_error_unless_cancelled
from crawlee.request_loaders import AddRequestsResult, FinishedStatus, ReadyStatus, RequestManager, WaitingStatus
from crawlee.storage_backends.models import ProcessedRequest

from ._base import Storage
from ._transaction import active_storage_transaction, reject_in_storage_transaction
from ._utils import validate_storage_name

if TYPE_CHECKING:
    from collections.abc import Awaitable, Sequence

    from crawlee import Request
    from crawlee.configuration import Configuration
    from crawlee.request_loaders import PacingSignal, RequestLoaderStatus
    from crawlee.storage_backends import StorageBackend
    from crawlee.storage_backends._base import RequestQueueBackend
    from crawlee.storage_backends.models import AddRequestsResponse, RequestQueueMetadata

    from ._transaction import StorageTransaction

logger = getLogger(__name__)

_BACKGROUND_BATCH_ERROR_MESSAGE = 'Failed to add a batch of requests to the request queue in the background'

_MAX_KNOWN_REQUESTS = 1_000_000
"""The maximum number of requests that a queue remembers as stored by the storage backend."""


class _KnownRequest(NamedTuple):
    """What a queue remembers about a request that the storage backend already has."""

    id: str | None
    was_already_handled: bool


@docs_group('Storages')
class RequestQueue(Storage, RequestManager):
    """Request queue is a storage for managing HTTP requests.

    The request queue class serves as a high-level interface for organizing and managing HTTP requests
    during web crawling. It provides methods for adding, retrieving, and manipulating requests throughout
    the crawling lifecycle, abstracting away the underlying storage implementation details.

    Request queue maintains the state of each URL to be crawled, tracking whether it has been processed,
    is currently being handled, or is waiting in the queue. Each URL in the queue is uniquely identified
    by a `unique_key` property, which prevents duplicate processing unless explicitly configured otherwise.

    The queue remembers up to a million requests that it added, reclaimed, marked as handled or looked up to apply
    `max_new_requests`. Adding one of them again doesn't call the storage backend, unless `forefront=True` has to move
    it to the front. When several clients share the queue, it doesn't notice that another client purged or dropped it,
    so adding such a request again can have no effect. It also doesn't notice that another client handled one, so an add
    can report it as not handled yet.

    The class supports both breadth-first and depth-first crawling strategies through its `forefront` parameter
    when adding requests. It also provides mechanisms for error handling and request reclamation when
    processing fails.

    You can open a request queue using the `open` class method, specifying either a name or ID to identify
    the queue. The underlying storage implementation is determined by the configured storage backend.

    ### Usage

    ```python
    from crawlee.storages import RequestQueue

    # Open a request queue
    rq = await RequestQueue.open(name='my-queue')

    # Add a request
    await rq.add_request('https://example.com')

    # Process requests
    request = await rq.fetch_next_request()
    if request:
        try:
            # Process the request
            # ...
            await rq.mark_request_as_handled(request)
        except Exception:
            await rq.reclaim_request(request)
    ```
    """

    def __init__(self, backend: RequestQueueBackend, id: str, name: str | None) -> None:
        """Initialize a new instance.

        Preferably use the `RequestQueue.open` constructor to create a new instance.

        Args:
            backend: The request queue backend to use.
            id: The unique identifier of the storage.
            name: The name of the storage, if available.
        """
        validate_storage_name(name)

        self._backend = backend
        self._id = id
        self._name = name

        self._add_requests_tasks = list[asyncio.Task]()
        """A list of tasks for adding requests to the queue."""

        self._known_requests: LRUCache[str, _KnownRequest] = LRUCache(maxsize=_MAX_KNOWN_REQUESTS)
        """The requests that the storage backend already has, by unique key."""

        self._unique_keys_being_added = set[str]()
        """The unique keys of the requests that the backend is adding."""

        self._expected_request_processing_time = timedelta(0)
        """The longest expected processing time passed to the backend since the last purge."""

    @property
    @override
    def id(self) -> str:
        return self._id

    @property
    @override
    def name(self) -> str | None:
        return self._name

    @override
    async def get_metadata(self) -> RequestQueueMetadata:
        metadata = await self._backend.get_metadata()

        # The new requests that the current storage transaction holds back until it commits count as added.
        deferred_count = len(self._get_new_deferred_keys())
        if deferred_count == 0:
            return metadata

        return metadata.model_copy(
            update={
                'pending_request_count': metadata.pending_request_count + deferred_count,
                'total_request_count': metadata.total_request_count + deferred_count,
            }
        )

    @override
    async def get_handled_count(self) -> int:
        metadata = await self._backend.get_metadata()
        return metadata.handled_request_count

    @override
    async def get_total_count(self) -> int:
        metadata = await self.get_metadata()
        return metadata.total_request_count

    @override
    async def get_pending_count(self) -> int:
        metadata = await self._backend.get_metadata()
        # The backend counts a request only once it's added, so concurrent adds would each see room for their requests.
        being_added = {key for key in self._unique_keys_being_added if key not in self._known_requests}
        deferred = self._get_new_deferred_keys() - being_added
        # The backend may already hold some of the requests being added, and the queue can't tell which. As many of them
        # as it holds without the queue knowing them don't count, since a request counted twice takes up room for a new
        # one, which is then left out for good.
        unknown_count = max(0, metadata.total_request_count - len(self._known_requests))
        new_count = max(0, len(being_added) - unknown_count) + len(deferred)
        return metadata.total_request_count - metadata.handled_request_count + new_count

    @override
    @classmethod
    async def open(
        cls,
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
        configuration: Configuration | None = None,
        storage_backend: StorageBackend | None = None,
    ) -> RequestQueue:
        configuration = service_locator.get_configuration() if configuration is None else configuration
        storage_backend = service_locator.get_storage_backend() if storage_backend is None else storage_backend

        backend_opener_coro = storage_backend.create_rq_backend(
            id=id, name=name, alias=alias, configuration=configuration
        )
        additional_cache_key = storage_backend.get_storage_backend_cache_key(configuration=configuration)

        return await service_locator.storage_instance_manager.open_storage_instance(
            cls,
            id=id,
            name=name,
            alias=alias,
            backend_opener_coro=backend_opener_coro,
            register_close_callback=storage_backend.on_close,
            storage_backend_cache_key=additional_cache_key,
        )

    @override
    async def drop(self) -> None:
        reject_in_storage_transaction('`RequestQueue.drop()`')

        # Remove from cache before dropping
        storage_instance_manager = service_locator.storage_instance_manager
        storage_instance_manager.remove_from_cache(self)

        try:
            await self._backend.drop()
        finally:
            self._forget_known_requests()

    @override
    async def purge(self) -> None:
        reject_in_storage_transaction('`RequestQueue.purge()`')
        # An add during the purge has to reach the storage backend, which may have already removed the request.
        self._forget_known_requests()
        try:
            await self._backend.purge()
        finally:
            # The purge may have removed requests added since, also when it failed midway.
            self._forget_known_requests()
        self._expected_request_processing_time = timedelta(0)

    @override
    async def add_request(
        self,
        request: str | Request,
        *,
        forefront: bool = False,
    ) -> ProcessedRequest | None:
        request = self._transform_request(request)

        transaction = active_storage_transaction()
        if transaction is not None and transaction.defer_request_queue_adds:
            known_request = self._get_known_request(request, forefront=False)
            return self._record_request(transaction, request, forefront=forefront, stored_request=known_request)

        known_request = self._get_known_request(request, forefront=forefront)
        if known_request is not None:
            return known_request

        # Route through `_process_batch` so a single add warns about an unprocessed request just like a batched one.
        response = await self._process_batch([request], forefront=forefront)

        if response.processed_requests:
            return response.processed_requests[0]

        # `_process_batch` already warns about unprocessed requests; only an empty response (neither processed nor
        # unprocessed) is unexpected here.
        if not response.unprocessed_requests:
            logger.warning(
                'Request %s was not processed by storage backend "%s" (received an empty response).',
                request.url,
                self._backend.__class__.__name__,
            )
        return None

    @override
    async def add_requests(
        self,
        requests: Sequence[str | Request],
        *,
        forefront: bool = False,
        batch_size: int = 1000,
        wait_time_between_batches: timedelta = timedelta(seconds=1),
        wait_for_all_requests_to_be_added: bool = False,
        wait_for_all_requests_to_be_added_timeout: timedelta | None = None,
        max_new_requests: int | None = None,
    ) -> AddRequestsResult:
        if batch_size < 1:
            raise ValueError(f'`batch_size` must be at least 1, got {batch_size}.')
        if max_new_requests is not None and max_new_requests < 0:
            raise ValueError(f'`max_new_requests` must not be negative, got {max_new_requests}.')

        transformed_requests = self._transform_requests(requests)

        transaction = active_storage_transaction()
        if transaction is not None and transaction.defer_request_queue_adds:
            return await self._record_requests(
                transaction,
                transformed_requests,
                forefront=forefront,
                batch_size=batch_size,
                max_new_requests=max_new_requests,
            )

        processed_requests = list[ProcessedRequest]()
        requests_to_add: list[Request] = []

        # Known requests are left out before batching, so that they don't make up batches with a pause after each.
        for request in transformed_requests:
            known_request = self._get_known_request(request, forefront=forefront)
            if known_request is None:
                requests_to_add.append(request)
            else:
                processed_requests.append(known_request)

        wait_time_secs = wait_time_between_batches.total_seconds()
        next_index = 0
        remaining = max_new_requests
        requests_over_limit: list[Request] = []

        def leave_out_over_limit() -> None:
            """Once the limit is used up, keep only the known requests, which a forefront add still moves."""
            nonlocal requests_to_add, next_index
            if remaining != 0:
                return

            rest = requests_to_add[next_index:]
            requests_to_add = [request for request in rest if request.unique_key in self._known_requests]
            requests_over_limit.extend(request for request in rest if request.unique_key not in self._known_requests)
            next_index = 0

        def take_batch() -> list[Request]:
            nonlocal next_index
            # A batch never holds more requests than the limit still allows, so it can't overshoot it.
            size = min(batch_size, remaining) if remaining else batch_size
            batch = requests_to_add[next_index : next_index + size]
            next_index += len(batch)
            return batch

        async def add_batch(batch: list[Request]) -> None:
            nonlocal remaining
            response = await self._process_batch(batch, forefront=forefront)
            processed_requests.extend(response.processed_requests)
            if remaining is not None:
                new_count = sum(not request.was_already_present for request in response.processed_requests)
                remaining = max(0, remaining - new_count)
                leave_out_over_limit()

        def build_result() -> AddRequestsResult:
            return AddRequestsResult(
                processed_requests=list(processed_requests), requests_over_limit=list(requests_over_limit)
            )

        leave_out_over_limit()

        # Wait for the first batch to be added
        first_batch = take_batch()
        if first_batch:
            await add_batch(first_batch)

        # Taken before the background task starts, which an eager task factory does right away.
        first_batch_result = build_result()

        async def _process_remaining_batches() -> None:
            # An eager task factory runs this before `remaining_batches_task` is assigned.
            task = cast('asyncio.Task[None]', asyncio.current_task())
            sent_since_pause = 0
            while batch := take_batch():
                try:
                    try:
                        await add_batch(batch)
                    except asyncio.CancelledError as exc:
                        # A backend that awaits a future that something else cancelled raises a `CancelledError` that
                        # no cancel of this task explains. It fails the batch like any other error.
                        if (error := as_error_unless_cancelled(exc)) is None:
                            raise
                        raise error from exc
                except Exception:
                    if wait_for_all_requests_to_be_added and not task.cancelling():
                        raise
                    # Nobody raises the error of this batch: the caller doesn't wait for it, or the wait already ended.
                    logger.exception(_BACKGROUND_BATCH_ERROR_MESSAGE)
                # A backend can swallow the cancel of this task or turn it into an error, and the task stops anyway.
                if task.cancelling():
                    return
                # A limit makes the batches smaller, so the pause comes after at least `batch_size` requests.
                sent_since_pause += len(batch)
                if next_index < len(requests_to_add) and sent_since_pause >= batch_size:
                    sent_since_pause = 0
                    await asyncio.sleep(wait_time_secs)

        # Create and start the task to process remaining batches in the background
        remaining_batches_task = asyncio.create_task(
            _process_remaining_batches(),
            name='request_queue_process_remaining_batches_task',
        )

        self._add_requests_tasks.append(remaining_batches_task)
        remaining_batches_task.add_done_callback(lambda _: self._add_requests_tasks.remove(remaining_batches_task))

        # Wait for all tasks to finish if requested
        if wait_for_all_requests_to_be_added:

            async def _cancel_remaining_batches() -> None:
                if (
                    remaining_batches_task.done()
                    and not remaining_batches_task.cancelled()
                    and (error := remaining_batches_task.exception()) is not None
                ):
                    # The batch failed on its own just as the wait ended, so nobody raises its error. A batch that
                    # fails after the cancel below logs its error itself.
                    logger.error(_BACKGROUND_BATCH_ERROR_MESSAGE, exc_info=error)
                remaining_batches_task.cancel()
                # Unlike awaiting the task, `asyncio.wait` lets another cancel of the caller through.
                await asyncio.wait((remaining_batches_task,))

            timeout = wait_for_all_requests_to_be_added_timeout
            timeout_secs = timeout.total_seconds() if timeout is not None else None
            try:
                done, _ = await asyncio.wait((remaining_batches_task,), timeout=timeout_secs)
            except asyncio.CancelledError:
                logger.warning('Asyncio wait was cancelled; canceling unfinished tasks.')
                await _cancel_remaining_batches()
                raise

            if done:
                # Raises the error of the batch that failed.
                remaining_batches_task.result()
            else:
                logger.warning('Waiting timeout reached; canceling unfinished tasks.')
                await _cancel_remaining_batches()

            return build_result()

        return first_batch_result

    async def fetch_next_request(self) -> Request | None:
        """Return the next request in the queue to be processed.

        Once you successfully finish processing of the request, you need to call `RequestQueue.mark_request_as_handled`
        to mark the request as handled in the queue. If there was some error in processing the request, call
        `RequestQueue.reclaim_request` instead, so that the queue will give the request to some other consumer
        in another call to the `fetch_next_request` method.

        Note that the `None` return value does not mean the queue processing finished, it means there are currently
        no pending requests. To check whether all requests in queue were finished, use `RequestQueue.check_readiness`
        instead.

        Returns:
            The next request to process, or `None` if there are no more pending requests.

        Raises:
            RuntimeError: If called inside a storage transaction.
        """
        reject_in_storage_transaction('`RequestQueue.fetch_next_request()`')
        return await self._backend.fetch_next_request()

    async def get_request(self, unique_key: str) -> Request | None:
        """Retrieve a specific request from the queue by its ID.

        Args:
            unique_key: Unique key of the request to retrieve.

        Returns:
            The request with the specified ID, or `None` if no such request exists.
        """
        transaction = active_storage_transaction()
        if transaction is not None and (request := transaction.get_request_queue_add(self, unique_key)) is not None:
            return request.model_copy(deep=True)

        return await self._backend.get_request(unique_key)

    async def mark_request_as_handled(self, request: Request) -> ProcessedRequest | None:
        """Mark a request as handled after successful processing.

        This method should be called after a request has been successfully processed.
        Once marked as handled, the request will be removed from the queue and will
        not be returned in subsequent calls to `fetch_next_request` method.

        The given request gets its `handled_at` only once the backend has marked it, so a call that fails or is
        cancelled midway doesn't leave it looking handled.

        Args:
            request: The request to mark as handled.

        Returns:
            Information about the queue operation.

        Raises:
            RuntimeError: If called inside a storage transaction.
        """
        reject_in_storage_transaction('`RequestQueue.mark_request_as_handled()`')
        handled_at = request.handled_at or datetime.now(UTC)
        request_copy = request.model_copy(update={'handled_at': handled_at})
        processed_request = await self._remember_result(
            request, self._backend.mark_request_as_handled(request_copy), was_already_handled=True
        )
        if processed_request is not None:
            request.handled_at = handled_at
        return processed_request

    async def reclaim_request(
        self,
        request: Request,
        *,
        forefront: bool = False,
    ) -> ProcessedRequest | None:
        """Reclaim a failed request back to the queue for later processing.

        If a request fails during processing, this method can be used to return it to the queue.
        The request will be returned for processing again in a subsequent call
        to `RequestQueue.fetch_next_request`.

        Args:
            request: The request to return to the queue.
            forefront: If true, the request will be added to the beginning of the queue.
                Otherwise, it will be added to the end.

        Returns:
            Information about the queue operation. `None` if the request isn't in progress in this client, for example
            because another client fetched it after its lock expired.

        Raises:
            RuntimeError: If called inside a storage transaction.
        """
        reject_in_storage_transaction('`RequestQueue.reclaim_request()`')
        return await self._remember_result(
            request, self._backend.reclaim_request(request, forefront=forefront), was_already_handled=False
        )

    @override
    def record_pacing_signal(self, signal: PacingSignal) -> bool:
        """Refuse the signal, since a queue hands requests out as fast as they're asked for.

        Pacing is the job of a manager wrapped around the queue, such as `ThrottlingRequestManager`.
        """
        return False

    @override
    async def check_readiness(self) -> RequestLoaderStatus:
        """Report whether the queue has a request to hand over, is waiting for one, or is done.

        The queue waits while requests are in progress, possibly in another client sharing it, or while requests are
        still being added in the background. Neither has a clock, so `WaitingStatus.ready_at` stays `None`.
        """
        # A fetchable request outranks everything below, so this is the only backend call a ready queue needs.
        if not await self._backend.is_empty():
            return ReadyStatus()

        if self._add_requests_tasks:
            return WaitingStatus()

        if await self._backend.is_finished():
            return FinishedStatus()

        return WaitingStatus()

    @override
    async def set_expected_request_processing_time(self, processing_time: timedelta) -> None:
        """Set how long a consumer expects to hold a fetched request before marking it handled or reclaiming it.

        Several consumers may share one queue, so the value only grows until the queue is purged. A shorter one would
        cut short the locks of a consumer that holds its requests longer.

        Args:
            processing_time: The expected time between fetching a request and marking it handled or reclaiming it.
        """
        if processing_time <= self._expected_request_processing_time:
            return

        self._expected_request_processing_time = processing_time
        await self._backend.set_expected_request_processing_time(processing_time)

    @override
    async def extend_request_processing_time(self, request: Request, delta: timedelta) -> bool:
        """Give a fetched request that's still being processed `delta` more time before its lock expires.

        Unlike `set_expected_request_processing_time`, which sizes every future lock, this only touches the given
        request.

        Args:
            request: The request returned by `fetch_next_request` and not yet marked handled or reclaimed.
            delta: How much longer the request stays locked.

        Returns:
            `True` if the lock was extended. `False` if the backend doesn't lock requests or no longer holds this one,
            so the request may be processed twice.
        """
        return await self._backend.extend_request_processing_time(request, delta)

    def _get_new_deferred_keys(self) -> set[str]:
        """Return the unique keys of the requests that the current transaction holds back and the queue doesn't know."""
        transaction = active_storage_transaction()
        if transaction is None:
            return set()
        return {key for key in transaction.get_request_queue_add_keys(self) if key not in self._known_requests}

    def _get_known_request(self, request: Request, *, forefront: bool) -> ProcessedRequest | None:
        """Return the result of adding a known request again, or `None` if the storage backend has to add it."""
        known_request = self._known_requests.get(request.unique_key)

        if known_request is None:
            return None

        # A forefront add moves a request that isn't handled yet to the front.
        if forefront and not known_request.was_already_handled:
            return None

        return ProcessedRequest(
            id=known_request.id,
            unique_key=request.unique_key,
            was_already_present=True,
            was_already_handled=known_request.was_already_handled,
        )

    async def _remember_result(
        self, request: Request, backend_call: Awaitable[ProcessedRequest | None], *, was_already_handled: bool
    ) -> ProcessedRequest | None:
        """Await a call that marks or reclaims the request, and remember the request in its new state.

        The state isn't read from the result, since a storage backend can return the one from before the call.
        """
        known_requests = self._known_requests
        processed_request = None
        try:
            processed_request = await backend_call
        finally:
            if processed_request is not None:
                known_requests[request.unique_key] = _KnownRequest(processed_request.id, was_already_handled)
            else:
                # The call may have changed the request before it failed, such as on a timeout.
                known_requests.pop(request.unique_key, None)
        return processed_request

    def _forget_known_requests(self) -> None:
        """Replace the known requests, so that a call that's still running doesn't add removed requests to them."""
        self._known_requests = LRUCache(maxsize=_MAX_KNOWN_REQUESTS)

    def _record_request(
        self,
        transaction: StorageTransaction,
        request: Request,
        *,
        forefront: bool,
        stored_request: ProcessedRequest | None,
    ) -> ProcessedRequest:
        """Record the request in a transaction that defers the adds, as new to the queue without `stored_request`.

        A stored request is recorded too, since the commit moves it to the front for a forefront add.
        """
        was_recorded = transaction.record_request_queue_add(self, request, forefront=forefront)
        return ProcessedRequest(
            unique_key=request.unique_key,
            was_already_present=was_recorded or stored_request is not None,
            was_already_handled=stored_request is not None and stored_request.was_already_handled,
        )

    async def _record_requests(
        self,
        transaction: StorageTransaction,
        requests: list[Request],
        *,
        forefront: bool,
        batch_size: int,
        max_new_requests: int | None,
    ) -> AddRequestsResult:
        """Record the requests in a transaction that defers the adds, up to `max_new_requests` new ones.

        With a limit, a request that neither the transaction nor the queue knows is looked up in the storage backend,
        since only a new one counts.
        """
        processed_requests = list[ProcessedRequest]()
        requests_over_limit: list[Request] = []
        remaining = max_new_requests

        for index, request in enumerate(requests):
            stored_request = self._get_known_request(request, forefront=False)
            is_recorded = transaction.get_request_queue_add(self, request.unique_key) is not None
            if remaining is not None and stored_request is None and not is_recorded:
                if remaining == 0:
                    requests_over_limit.append(request)
                    continue
                stored_request = await self._look_up_request(request)

            if not transaction.is_active:
                # The transaction closed during the lookup, and a closed transaction lets the writes through.
                result = await self.add_requests(
                    requests[index:],
                    forefront=forefront,
                    batch_size=batch_size,
                    wait_time_between_batches=timedelta(0),
                    wait_for_all_requests_to_be_added=True,
                    max_new_requests=remaining,
                )
                return AddRequestsResult(
                    processed_requests=[*processed_requests, *result.processed_requests],
                    requests_over_limit=result.requests_over_limit,
                )

            processed_request = self._record_request(
                transaction, request, forefront=forefront, stored_request=stored_request
            )
            processed_requests.append(processed_request)
            if remaining is not None and not processed_request.was_already_present:
                remaining -= 1

        return AddRequestsResult(processed_requests=processed_requests, requests_over_limit=requests_over_limit)

    async def _look_up_request(self, request: Request) -> ProcessedRequest | None:
        """Return the result of adding the request again if the storage backend already has it."""
        known_requests = self._known_requests
        stored_request = await self._backend.get_request(request.unique_key)
        if stored_request is None:
            return None

        # An add or a mark during the lookup knows the request better.
        known_requests.setdefault(
            request.unique_key, _KnownRequest(id=None, was_already_handled=stored_request.handled_at is not None)
        )
        return self._get_known_request(request, forefront=False)

    async def _process_batch(
        self,
        batch: Sequence[Request],
        *,
        forefront: bool = False,
    ) -> AddRequestsResponse:
        """Add a batch of requests and warn about the ones that the storage backend didn't add."""
        known_requests = self._known_requests
        unique_keys = {request.unique_key for request in batch}
        self._unique_keys_being_added |= unique_keys
        try:
            response = await self._backend.add_batch_of_requests(batch, forefront=forefront)
        finally:
            self._unique_keys_being_added -= unique_keys

        for processed_request in response.processed_requests:
            known_request = known_requests.get(processed_request.unique_key)
            # A request marked as handled during the call stays so, since the backend may have answered before the mark.
            if known_request is None or not known_request.was_already_handled:
                known_requests[processed_request.unique_key] = _KnownRequest(
                    processed_request.id, processed_request.was_already_handled
                )

        request_count = len(batch) - len(response.unprocessed_requests)
        if request_count:
            logger.debug(
                'Added %s requests to the queue. Processed requests: %s', request_count, response.processed_requests
            )

        if response.unprocessed_requests:
            logger.warning('Following requests were not added to the request queue:\n%s', response.unprocessed_requests)

        return response
