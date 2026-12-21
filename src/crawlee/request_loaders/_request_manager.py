from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import timedelta
from typing import TYPE_CHECKING

from crawlee._utils.docs import docs_group
from crawlee.request_loaders._request_loader import RequestLoader

from ._types import AddRequestsResult

if TYPE_CHECKING:
    from collections.abc import Sequence

    from crawlee._request import Request
    from crawlee.storage_backends.models import ProcessedRequest

    from ._types import PacingSignal


@docs_group('Request loaders')
class RequestManager(RequestLoader, ABC):
    """Base class that extends `RequestLoader` with the capability to enqueue new requests and reclaim failed ones."""

    @abstractmethod
    async def drop(self) -> None:
        """Remove persistent state either from the Apify Cloud storage or from the local database."""

    async def purge(self) -> None:
        """Remove all queued requests from this manager while keeping it usable.

        Default implementation is a no-op. Subclasses with persistent state should override to clear it.
        """

    async def set_expected_request_processing_time(self, processing_time: timedelta) -> None:
        """Set how long a consumer expects to hold a fetched request before marking it handled or reclaiming it.

        A manager backed by a storage that locks fetched requests uses it so a request isn't handed out again while
        it's still being processed. Default implementation is a no-op.

        Args:
            processing_time: The expected time between fetching a request and marking it handled or reclaiming it.
        """

    async def extend_request_processing_time(self, request: Request, delta: timedelta) -> bool:  # noqa: ARG002
        """Give a fetched request that's still being processed `delta` more time before its lock expires.

        Default implementation is a no-op that returns `False`.

        Args:
            request: The request returned by `fetch_next_request` and not yet marked handled or reclaimed.
            delta: How much longer the request stays locked.

        Returns:
            `True` if the lock was extended. `False` if the manager doesn't lock requests or no longer holds this one,
            so the request may be processed twice.
        """
        return False

    @abstractmethod
    async def add_request(
        self,
        request: str | Request,
        *,
        forefront: bool = False,
    ) -> ProcessedRequest | None:
        """Add a single request to the manager and store it in underlying resource client.

        Args:
            request: The request object (or its string representation) to be added to the manager.
            forefront: Determines whether the request should be added to the beginning (if True) or the end (if False)
                of the manager.

        Returns:
            Information about the request addition to the manager or None if the request was not added.
        """

    async def add_requests(
        self,
        requests: Sequence[str | Request],
        *,
        forefront: bool = False,
        batch_size: int = 1000,  # noqa: ARG002
        wait_time_between_batches: timedelta = timedelta(seconds=1),  # noqa: ARG002
        wait_for_all_requests_to_be_added: bool = False,  # noqa: ARG002
        wait_for_all_requests_to_be_added_timeout: timedelta | None = None,  # noqa: ARG002
        max_new_requests: int | None = None,
    ) -> AddRequestsResult:
        """Add requests to the manager in batches.

        Args:
            requests: Requests to enqueue.
            forefront: If True, add requests to the beginning of the queue.
            batch_size: The number of requests to add in one batch, at least 1.
            wait_time_between_batches: Time to wait between adding batches.
            wait_for_all_requests_to_be_added: If True, wait for all requests to be added before returning, and raise
                the error of the first batch that fails, without adding the batches after it. Otherwise, only the first
                batch is awaited, and a later batch that fails is logged.
            wait_for_all_requests_to_be_added_timeout: Timeout for waiting for all requests to be added. `None` waits
                without a limit, zero cancels the requests still being added right away.
            max_new_requests: The maximum number of requests to add that the manager doesn't hold yet. Once it's
                reached, no more new requests are added. `None` means no limit.

        Returns:
            The requests the call processed and the requests over `max_new_requests`.
        """
        if max_new_requests is not None and max_new_requests < 0:
            raise ValueError(f'`max_new_requests` must not be negative, got {max_new_requests}.')

        # Default and dumb implementation.
        result = AddRequestsResult()
        remaining = max_new_requests
        # Deduplicated up front, so that a later copy of a request added before the limit isn't over it.
        transformed_requests = self._transform_requests(requests)
        for index, request in enumerate(transformed_requests):
            if remaining == 0:
                result.requests_over_limit.extend(transformed_requests[index:])
                break

            processed_request = await self.add_request(request, forefront=forefront)
            if processed_request is None:
                continue

            result.processed_requests.append(processed_request)
            if remaining is not None and not processed_request.was_already_present:
                remaining -= 1

        return result

    @abstractmethod
    async def reclaim_request(self, request: Request, *, forefront: bool = False) -> ProcessedRequest | None:
        """Reclaims a failed request back to the source, so that it can be returned for processing later again.

        It is possible to modify the request data by supplying an updated request as a parameter.
        """

    @abstractmethod
    def record_pacing_signal(self, signal: PacingSignal) -> bool:
        """Record a signal about the pace at which requests may go out.

        A manager that doesn't pace its requests, or doesn't handle the signal's `reason`, returns `False`. More signals
        may be added in a minor release. A manager wrapping another forwards every signal to it without inspecting it,
        so a pacer nested in a composition still receives it. A manager may apply a signal to a wider scope than the one
        given, but never to a narrower one, and raises for a scope it can't honor.

        Args:
            signal: The signal to record.

        Returns:
            `True` if anything in the composition took responsibility for the signal. For a `RateLimitedSignal`, the URL
                then isn't dispatched again until a positive delay has passed.
        """
