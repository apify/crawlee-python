from __future__ import annotations

import asyncio
import weakref
from collections import OrderedDict
from logging import getLogger
from typing import TYPE_CHECKING, Any, Generic, TypeVar

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

TKey = TypeVar('TKey')
TClient = TypeVar('TClient')

logger = getLogger(__name__)


class ClientLease(Generic[TClient]):
    """Keeps an evicted client of the library open while the lease is alive."""

    def __init__(self, client: TClient, release: Callable[[TClient], object]) -> None:
        self.client = client
        # Runs once: when the lease is gone, or earlier in `ClientCache.close_all`.
        self.release = weakref.finalize(self, release, client)


class ClientCache(Generic[TKey, TClient]):
    """LRU cache of the clients of the underlying library, such as one per proxy URL.

    The cache and every response that needs its client open hold the same lease. A client that left the cache is closed
    once its lease is gone, on the next `get` or `add`, or in `close_all`. Without `close`, such a client is only
    dropped.
    """

    def __init__(self, max_size: int | None, *, close: Callable[[TClient], Coroutine[Any, Any, object]] | None) -> None:
        if max_size is not None and max_size < 0:
            raise ValueError(f'`client_cache_size` must not be negative, got {max_size}.')

        self._max_size = max_size
        self._close = close
        self._cache = OrderedDict[TKey, ClientLease[TClient]]()
        self._leases = weakref.WeakSet[ClientLease[TClient]]()
        # A lease can be gone in any thread, so its client waits here for `get`, `add` or `close_all` to close it.
        self._released = list[TClient]()
        self._closing = set[asyncio.Task[object]]()

    def __len__(self) -> int:
        return len(self._cache)

    def get(self, key: TKey) -> ClientLease[TClient] | None:
        """Return the lease of the client for `key`, or `None` if there's no such client."""
        lease = self._cache.get(key)
        if lease is not None:
            self._cache.move_to_end(key)

        self._close_released()
        return lease

    def add(self, key: TKey, client: TClient) -> ClientLease[TClient]:
        """Store `client` for `key` and return its lease."""
        lease = ClientLease(client, self._released.append)
        self._leases.add(lease)

        self._cache[key] = lease
        if self._max_size is not None and len(self._cache) > self._max_size:
            # With a size of 0 the new client leaves at once, and the returned lease keeps it open.
            self._cache.popitem(last=False)

        self._close_released()
        return lease

    async def close_all(self) -> None:
        """Close every client, including the leased ones, and wait until they're closed."""
        for lease in list(self._leases):
            lease.release()
        self._cache.clear()
        self._close_released()

        if self._closing:
            await asyncio.gather(*self._closing, return_exceptions=True)

    def _close_released(self) -> None:
        while self._released:
            client = self._released.pop()
            if self._close is None:
                continue

            # `get` and `add` are synchronous, so a task closes the client, and `close_all` waits for the task.
            task = asyncio.create_task(self._close(client))
            self._closing.add(task)
            task.add_done_callback(self._on_closed)

    def _on_closed(self, task: asyncio.Task[object]) -> None:
        self._closing.discard(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            logger.warning('Failed to close a client of the HTTP library.', exc_info=error)
