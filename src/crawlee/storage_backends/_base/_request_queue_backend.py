from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import timedelta

    from crawlee import Request
    from crawlee.storage_backends.models import AddRequestsResponse, ProcessedRequest, RequestQueueMetadata


class RequestQueueBackend(ABC):
    """An abstract class for request queue backends.

    These backends are specific to the type of resource they manage and operate under a designated storage
    backend, like a memory storage backend.
    """

    @abstractmethod
    async def get_metadata(self) -> RequestQueueMetadata:
        """Get the metadata of the request queue."""

    @abstractmethod
    async def drop(self) -> None:
        """Drop the whole request queue and remove all its values.

        The backend method for the `RequestQueue.drop` call.
        """

    @abstractmethod
    async def purge(self) -> None:
        """Purge all items from the request queue.

        The backend method for the `RequestQueue.purge` call.
        """

    @abstractmethod
    async def add_batch_of_requests(
        self,
        requests: Sequence[Request],
        *,
        forefront: bool = False,
    ) -> AddRequestsResponse:
        """Add batch of requests to the queue.

        This method adds a batch of requests to the queue. Each request is processed based on its uniqueness
        (determined by `unique_key`). Duplicates will be identified but not re-added to the queue.

        Args:
            requests: The collection of requests to add to the queue.
            forefront: Whether to put the added requests at the beginning (True) or the end (False) of the queue.
                When True, the requests will be processed sooner than previously added requests.

        Returns:
            A response object containing information about which requests were successfully
            processed and which failed (if any).
        """

    @abstractmethod
    async def get_request(self, unique_key: str) -> Request | None:
        """Retrieve a request from the queue.

        Args:
            unique_key: Unique key of the request to retrieve.

        Returns:
            The retrieved request, or None, if it did not exist.
        """

    @abstractmethod
    async def fetch_next_request(self) -> Request | None:
        """Return the next request in the queue to be processed.

        Once you successfully finish processing of the request, you need to call `RequestQueue.mark_request_as_handled`
        to mark the request as handled in the queue. If there was some error in processing the request, call
        `RequestQueue.reclaim_request` instead, so that the queue will give the request to some other consumer
        in another call to the `fetch_next_request` method.

        Note that the `None` return value does not mean the queue processing finished, it means there are currently
        no pending requests. To check whether all requests in queue were finished, use `is_finished` instead.

        Returns:
            The request or `None` if there are no more pending requests.
        """

    @abstractmethod
    async def mark_request_as_handled(self, request: Request) -> ProcessedRequest | None:
        """Mark a request as handled after successful processing.

        Handled requests will never again be returned by the `RequestQueue.fetch_next_request` method.

        Args:
            request: The request to mark as handled.

        Returns:
            Information about the queue operation. `None` if the given request was not in progress.
        """

    @abstractmethod
    async def reclaim_request(
        self,
        request: Request,
        *,
        forefront: bool = False,
    ) -> ProcessedRequest | None:
        """Reclaim a failed request back to the queue.

        The request will be returned for processing later again by another call to `RequestQueue.fetch_next_request`.

        Args:
            request: The request to return to the queue.
            forefront: Whether to add the request to the head or the end of the queue.

        Returns:
            Information about the queue operation. `None` if the given request was not in progress.
        """

    @abstractmethod
    async def is_empty(self) -> bool:
        """Check if the request queue is empty. That means there are no requests available to fetch.

        Returns:
            True if the request queue is empty, False otherwise.
        """

    @abstractmethod
    async def is_finished(self) -> bool:
        """Check if the request queue is finished.

        A finished queue is empty and has no requests currently being processed.

        Returns:
            True if the request queue is finished, False otherwise.
        """

    async def set_expected_request_processing_time(self, processing_time: timedelta) -> None:  # noqa: B027
        """Set how long a consumer expects to hold a fetched request before marking it handled or reclaiming it.

        A backend that locks fetched requests keeps each lock at least this long, so a request isn't handed out again
        while it's still being processed. Backends that don't lock ignore it.

        The backend method for the `RequestQueue.set_expected_request_processing_time` call.

        Args:
            processing_time: The expected time between fetching a request and marking it handled or reclaiming it.
        """

    async def extend_request_processing_time(self, request: Request, delta: timedelta) -> bool:  # noqa: ARG002
        """Extend the lock this backend holds on a fetched request by `delta`.

        The backend method for the `RequestQueue.extend_request_processing_time` call. Backends that don't lock
        return `False`.

        Args:
            request: The request returned by `fetch_next_request` and not yet marked handled or reclaimed.
            delta: How much longer the request stays locked.

        Returns:
            `True` if the lock was extended. `False` if this backend doesn't lock requests or no longer holds the lock
            on this one, so the request may be processed twice.
        """
        return False

    async def close(self) -> None:  # noqa: B027
        """Release resources held by a backend instance that was discarded before use.

        Only called by `StorageInstanceManager` when a newly opened backend is discarded right after opening (for
        example when the storage is already open under its ID, or when registering its close callback fails).
        `StorageBackend.close()` and `drop()` never call it, and implementations skip persisting state because the
        backend never became active.
        """
