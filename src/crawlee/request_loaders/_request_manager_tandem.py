from __future__ import annotations

import asyncio
import time
from collections import deque
from datetime import timedelta
from logging import getLogger
from typing import TYPE_CHECKING

from typing_extensions import override

from crawlee._utils.docs import docs_group
from crawlee.request_loaders import RequestManager

from ._types import ReadyStatus
from ._utils import join_request_source_statuses

if TYPE_CHECKING:
    from collections.abc import Sequence

    from crawlee import Request
    from crawlee.request_loaders import RequestLoader
    from crawlee.storage_backends.models import ProcessedRequest

    from ._types import PacingSignal, RequestSourceStatus


logger = getLogger(__name__)


class _InFlight:
    """Counts the `with` blocks being executed, so that others can wait until none is."""

    def __init__(self) -> None:
        self._count = 0
        self._idle = asyncio.Event()

    def __enter__(self) -> None:
        if self._count == 0:
            # An event stays bound to the event loop it was waited for in, so it isn't reused.
            self._idle = asyncio.Event()
        self._count += 1

    def __exit__(self, *_: object) -> None:
        self._count -= 1
        if self._count == 0:
            self._idle.set()

    @property
    def is_idle(self) -> bool:
        return self._count == 0

    async def wait_until_idle(self) -> None:
        if not self.is_idle:
            await self._idle.wait()


@docs_group('Request loaders')
class RequestManagerTandem(RequestManager):
    """Implements a tandem behaviour for a pair of `RequestLoader` and `RequestManager`.

    In this scenario, the contents of the "loader" get transferred into the "manager", allowing processing the requests
    from both sources and also enqueueing new requests (not possible with plain `RequestManager`).
    """

    _MAX_SKIP_DURATION = timedelta(seconds=10)
    """How long one fetch keeps skipping loader requests that the manager has already handled."""

    def __init__(self, request_loader: RequestLoader, request_manager: RequestManager) -> None:
        self._read_only_loader = request_loader
        self._read_write_manager = request_manager

        self._loader_reads = _InFlight()
        """Fetches taking a request from the loader, which still reports that request as ready."""

        self._transfers = _InFlight()
        """Fetches moving requests to the manager. Each ends by taking a request, which the manager reports as ready
        until then, or, when it fails or is interrupted, by leaving the request in the manager, in `_unmoved` or in
        progress in the loader.
        """

        # Not `_unmoved`, since the loader can be another tandem, whose `_unmoved` holds its own loader's requests.
        # `vars` works also for a loader that refuses new attributes.
        self._unmoved: deque[Request] = vars(request_loader).setdefault('_tandem_unmoved_requests', deque())
        """Requests that interrupted fetches, such as cancelled ones, took from the loader without finishing their move.
        The loader still holds them in progress, so the next fetches move them first. The queue is stored on the loader
        object, so every tandem over that loader shares it.
        """

    @override
    async def get_handled_count(self) -> int:
        return await self._read_write_manager.get_handled_count()

    @override
    async def get_total_count(self) -> int:
        # A request moved into the manager counts as handled in the loader, so only the loader's pending ones are added.
        loader_pending = await self._read_only_loader.get_pending_count()
        return loader_pending + (await self._read_write_manager.get_total_count())

    @override
    async def get_pending_count(self) -> int:
        loader_pending = await self._read_only_loader.get_pending_count()
        return loader_pending + (await self._read_write_manager.get_pending_count())

    @override
    async def check_readiness(self) -> RequestSourceStatus:
        loader_readiness = await self._read_only_loader.check_readiness()

        # The ready request may be the one a concurrent fetch is taking. A loader that isn't ready has no such request,
        # and a fetch can wait in it for long, so the manager's requests don't wait for that fetch.
        if loader_readiness.status == 'ready' and not self._loader_reads.is_idle:
            await self._loader_reads.wait_until_idle()
            loader_readiness = await self._read_only_loader.check_readiness()

        if loader_readiness.status == 'ready':
            return loader_readiness

        await self._transfers.wait_until_idle()
        if self._unmoved:
            return ReadyStatus()

        manager_readiness = await self._read_write_manager.check_readiness()
        return join_request_source_statuses(loader_readiness, manager_readiness)

    @override
    async def add_request(self, request: str | Request, *, forefront: bool = False) -> ProcessedRequest | None:
        return await self._read_write_manager.add_request(request, forefront=forefront)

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
        return await self._read_write_manager.add_requests(
            requests,
            forefront=forefront,
            batch_size=batch_size,
            wait_time_between_batches=wait_time_between_batches,
            wait_for_all_requests_to_be_added=wait_for_all_requests_to_be_added,
            wait_for_all_requests_to_be_added_timeout=wait_for_all_requests_to_be_added_timeout,
        )

    @override
    async def fetch_next_request(self) -> Request | None:
        request = await self._fetch_from_loader()

        if not request:
            return await self._read_write_manager.fetch_next_request()

        skip_deadline = time.monotonic() + self._MAX_SKIP_DURATION.total_seconds()
        with self._transfers:
            while request:
                try:
                    processed = await self._move_to_manager(request)
                except Exception:
                    # A failed mark isn't retried, since one that fails every time would fail every later fetch.
                    raise
                except BaseException:
                    # The loader can't take the request back, so the next fetch finishes the move.
                    self._unmoved.append(request)
                    raise

                if processed is None or not processed.was_already_handled:
                    break

                # A resumed crawl can start with any number of handled requests, and the caller may limit the time of a
                # fetch, so the next fetches skip the rest.
                if time.monotonic() >= skip_deadline:
                    break

                # The manager doesn't return a request it has already handled, so the loader's next one takes its place.
                request = await self._fetch_from_loader()

            return await self._read_write_manager.fetch_next_request()

    async def _move_to_manager(self, request: Request) -> ProcessedRequest | None:
        processed: ProcessedRequest | None = None
        try:
            # A copy, since a manager may keep the object it's given, and the loader's mark may change it.
            processed = await self._read_write_manager.add_request(request.model_copy(deep=True), forefront=True)
        except Exception:
            logger.exception(
                'Adding request from the RequestLoader to the RequestManager failed, the request has been dropped',
                extra={'url': request.url, 'unique_key': request.unique_key},
            )
        else:
            if processed is None:
                logger.error(
                    'The RequestManager did not add the request from the RequestLoader, the request has been dropped',
                    extra={'url': request.url, 'unique_key': request.unique_key},
                )

        # Mark it as processed so that the `request` doesn't get stuck in the `in_progress` status in `RequestLoader`
        await self._read_only_loader.mark_request_as_handled(request)
        return processed

    async def _fetch_from_loader(self) -> Request | None:
        # Taken without an await, so `check_readiness` sees the request either here or in a fetch it waits for. Another
        # tandem over the same loader doesn't wait for this fetch, but the loader doesn't report finished before the
        # mark.
        if self._unmoved:
            return self._unmoved.popleft()

        with self._loader_reads:
            # Only the loader's own readiness decides the transfer, so a loader that's still loading doesn't block the
            # manager's requests.
            if (await self._read_only_loader.check_readiness()).status == 'ready':
                return await self._read_only_loader.fetch_next_request()

        return None

    @override
    async def reclaim_request(self, request: Request, *, forefront: bool = False) -> ProcessedRequest | None:
        return await self._read_write_manager.reclaim_request(request, forefront=forefront)

    @override
    def record_pacing_signal(self, signal: PacingSignal) -> bool:
        """Forward the signal to the manager. The loader side is read-only and dispatches nothing of its own."""
        return self._read_write_manager.record_pacing_signal(signal)

    @override
    async def mark_request_as_handled(self, request: Request) -> ProcessedRequest | None:
        return await self._read_write_manager.mark_request_as_handled(request)

    @override
    async def drop(self) -> None:
        await self._read_write_manager.drop()

    @override
    async def purge(self) -> None:
        """Purge the wrapped request manager.

        The loader can't be purged. Requests it already passed to the manager don't come back, and the ones it still
        holds are fetched as usual.
        """
        await self._read_write_manager.purge()

    @override
    async def set_expected_request_processing_time(self, processing_time: timedelta) -> None:
        # Every request is fetched from the manager, even one that came from the loader.
        await self._read_write_manager.set_expected_request_processing_time(processing_time)

    @override
    async def extend_request_processing_time(self, request: Request, delta: timedelta) -> bool:
        return await self._read_write_manager.extend_request_processing_time(request, delta)
