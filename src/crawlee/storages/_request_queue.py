from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from logging import getLogger
from typing import TYPE_CHECKING, cast

from typing_extensions import override

from crawlee import service_locator
from crawlee._utils.docs import docs_group
from crawlee._utils.wait import as_error_unless_cancelled
from crawlee.request_loaders import FinishedStatus, ReadyStatus, RequestManager, WaitingStatus
from crawlee.storage_backends.models import AddRequestsResponse, ProcessedRequest

from ._base import Storage
from ._transaction import active_storage_transaction, reject_in_storage_transaction
from ._utils import validate_storage_name

if TYPE_CHECKING:
    from collections.abc import Sequence

    from crawlee import Request
    from crawlee.configuration import Configuration
    from crawlee.request_loaders import PacingSignal, RequestLoaderStatus
    from crawlee.storage_backends import StorageBackend
    from crawlee.storage_backends._base import RequestQueueBackend
    from crawlee.storage_backends.models import RequestQueueMetadata

logger = getLogger(__name__)

_BACKGROUND_BATCH_ERROR_MESSAGE = 'Failed to add a batch of requests to the request queue in the background'

_BASE_RETRY_WAIT = timedelta(seconds=1)
"""The wait before the first retry of the requests that the storage backend didn't process, longer on each later
retry."""


@docs_group('Storages')
class RequestQueue(Storage, RequestManager):
    """Request queue is a storage for managing HTTP requests.

    The request queue class serves as a high-level interface for organizing and managing HTTP requests
    during web crawling. It provides methods for adding, retrieving, and manipulating requests throughout
    the crawling lifecycle, abstracting away the underlying storage implementation details.

    Request queue maintains the state of each URL to be crawled, tracking whether it has been processed,
    is currently being handled, or is waiting in the queue. Each URL in the queue is uniquely identified
    by a `unique_key` property, which prevents duplicate processing unless explicitly configured otherwise.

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
        return await self._backend.get_metadata()

    @override
    async def get_handled_count(self) -> int:
        metadata = await self._backend.get_metadata()
        return metadata.handled_request_count

    @override
    async def get_total_count(self) -> int:
        metadata = await self._backend.get_metadata()
        return metadata.total_request_count

    @override
    async def get_pending_count(self) -> int:
        metadata = await self._backend.get_metadata()
        return metadata.total_request_count - metadata.handled_request_count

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

        await self._backend.drop()

    @override
    async def purge(self) -> None:
        reject_in_storage_transaction('`RequestQueue.purge()`')
        await self._backend.purge()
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
            was_already_present = transaction.record_request_queue_add(self, request, forefront=forefront)
            return ProcessedRequest(
                unique_key=request.unique_key, was_already_present=was_already_present, was_already_handled=False
            )

        # Route through `_process_batch` so a single add retries unprocessed requests just like a batched one.
        response = await self._process_batch([request], base_retry_wait=_BASE_RETRY_WAIT, forefront=forefront)

        if response.processed_requests:
            return response.processed_requests[0]

        # `_process_batch` already warns about requests left unprocessed after retries; only an empty response
        # (neither processed nor unprocessed) is unexpected here.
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
    ) -> None:
        if batch_size < 1:
            raise ValueError(f'`batch_size` must be at least 1, got {batch_size}.')

        transformed_requests = self._transform_requests(requests)

        transaction = active_storage_transaction()
        if transaction is not None and transaction.defer_request_queue_adds:
            for request in transformed_requests:
                transaction.record_request_queue_add(self, request, forefront=forefront)
            return

        wait_time_secs = wait_time_between_batches.total_seconds()

        # Wait for the first batch to be added
        first_batch = transformed_requests[:batch_size]
        if first_batch:
            await self._process_batch(
                first_batch,
                base_retry_wait=_BASE_RETRY_WAIT,
                forefront=forefront,
            )

        async def _process_remaining_batches() -> None:
            # An eager task factory runs this before `remaining_batches_task` is assigned.
            task = cast('asyncio.Task[None]', asyncio.current_task())
            for i in range(batch_size, len(transformed_requests), batch_size):
                batch = transformed_requests[i : i + batch_size]
                try:
                    try:
                        await self._process_batch(
                            batch,
                            base_retry_wait=_BASE_RETRY_WAIT,
                            forefront=forefront,
                        )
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
                if i + batch_size < len(transformed_requests):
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
        processed_request = await self._backend.mark_request_as_handled(request_copy)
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
            Information about the queue operation.

        Raises:
            RuntimeError: If called inside a storage transaction.
        """
        reject_in_storage_transaction('`RequestQueue.reclaim_request()`')
        return await self._backend.reclaim_request(request, forefront=forefront)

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

    async def _process_batch(
        self,
        batch: Sequence[Request],
        *,
        base_retry_wait: timedelta,
        attempt: int = 1,
        forefront: bool = False,
    ) -> AddRequestsResponse:
        """Process a batch of requests with automatic retry mechanism.

        Returns:
            A response aggregating all requests processed across attempts plus any still unprocessed once the
            retries are exhausted.
        """
        max_attempts = 5
        response = await self._backend.add_batch_of_requests(batch, forefront=forefront)

        request_count = len(batch) - len(response.unprocessed_requests)
        if request_count:
            logger.debug(
                'Added %s requests to the queue. Processed requests: %s', request_count, response.processed_requests
            )

        if not response.unprocessed_requests:
            return response

        logger.debug('Following requests were not processed: %s.', response.unprocessed_requests)
        if attempt > max_attempts:
            logger.warning(
                'Following requests were not processed even after %s attempts:\n%s',
                max_attempts,
                response.unprocessed_requests,
            )
            return response

        logger.debug('Retry to add requests.')
        unprocessed_requests_unique_keys = {request.unique_key for request in response.unprocessed_requests}
        retry_batch = [request for request in batch if request.unique_key in unprocessed_requests_unique_keys]
        await asyncio.sleep((base_retry_wait * attempt).total_seconds())
        retry_response = await self._process_batch(
            retry_batch,
            base_retry_wait=base_retry_wait,
            attempt=attempt + 1,
            forefront=forefront,
        )

        # Merge the retry outcome: processed requests accumulate, unprocessed is whatever the last attempt left.
        return AddRequestsResponse(
            processed_requests=[*response.processed_requests, *retry_response.processed_requests],
            unprocessed_requests=retry_response.unprocessed_requests,
        )
