from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from logging import getLogger
from typing import TYPE_CHECKING, ClassVar
from weakref import WeakValueDictionary

from crawlee._utils.docs import docs_group

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Hashable

    from crawlee.configuration import Configuration

    from ._dataset_backend import DatasetBackend
    from ._key_value_store_backend import KeyValueStoreBackend
    from ._request_queue_backend import RequestQueueBackend

logger = getLogger(__name__)


async def _run_close_callback(callback: Callable[[], Awaitable[None]]) -> None:
    """Await a callback registered with `StorageBackend.on_close`, and log its error."""
    try:
        await callback()
    except Exception:
        logger.exception('A close callback of the storage backend failed.')


@docs_group('Storage backends')
class StorageBackend(ABC):
    """Base class for storage backends.

    The `StorageBackend` serves as an abstract base class that defines the interface for accessing Crawlee's
    storage types: datasets, key-value stores, and request queues. It provides methods to open backends for
    each of these storage types and handles common functionality.

    Storage backend implementations can be provided for various systems (file system, memory, databases,
    various cloud providers, etc.) to support different use cases from development to production environments.

    Each storage backend implementation is responsible for ensuring proper initialization, data persistence
    (where applicable), and consistent access patterns across all storage types it supports.
    """

    closes_storages: ClassVar[bool] = False
    """Whether `close` also releases the storages opened through the storage backend.

    Only such a storage backend keeps the callbacks registered with `on_close`. Its `get_storage_backend_cache_key` has
    to differ between its instances, so that one instance never gets the storages of another from the cache.
    """

    _close_callbacks: list[Callable[[], Awaitable[None]]] | None = None
    """Callbacks registered with `on_close`. Created on the first one, so subclasses don't need `super().__init__()`."""

    _close_started = False
    """Whether `close` was called."""

    _purged_storages: set[tuple[Hashable, type, str]] | None = None
    """Cache key, backend type and ID of each storage that `_purge_if_needed` purged. Created on the first purge."""

    _purge_locks: WeakValueDictionary[tuple[Hashable, type, str], asyncio.Lock] | None = None
    """A lock per key of `_purged_storages`, held while `_purge_if_needed` purges the storage. A lock lives only while
    an open uses it. Created on the first purge.
    """

    def on_close(self, callback: Callable[[], Awaitable[None]]) -> None:
        """Register a callback that `close` awaits before the storage backend releases its resources.

        Each storage created through the storage backend registers one, which removes the storage from the cache of
        storage instances, lets a key-value store save its autosaved values and lets an RQ finish adding requests in
        the background. Unless `closes_storages` is set, the callback is dropped, since the storages stay usable after
        `close`.

        Args:
            callback: The callback to await.

        Raises:
            RuntimeError: If `closes_storages` is set and `close` was called.
        """
        if not self.closes_storages:
            return

        self._raise_if_closing()

        if self._close_callbacks is None:
            self._close_callbacks = []

        self._close_callbacks.append(callback)

    async def close(self) -> None:
        """Close the storage backend.

        Awaits the callbacks registered with `on_close` concurrently, each one once, logging those that fail. A call
        made while another one runs doesn't wait for its callbacks, and a cancelled call cancels those still running. A
        storage backend that holds connections releases them after calling this method, so that the callbacks can still
        use them.
        """
        self._close_started = True
        callbacks = self._close_callbacks or []
        self._close_callbacks = None

        # An RQ can take long to finish its background adds, and the other storages must not wait for it. With
        # `return_exceptions`, a cancelled call returns only once every callback has stopped.
        callback_runs = [_run_close_callback(callback) for callback in callbacks]
        await asyncio.gather(*callback_runs, return_exceptions=True)

    def get_storage_backend_cache_key(self, configuration: Configuration) -> Hashable:  # noqa: ARG002
        """Return a cache key that can differentiate between different storages of this and other backends.

        Can be based on configuration or on the backend itself. By default, returns a module and name of the backend
        class.
        """
        return f'{self.__class__.__module__}.{self.__class__.__name__}'

    @abstractmethod
    async def create_dataset_backend(
        self,
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
        configuration: Configuration | None = None,
    ) -> DatasetBackend:
        """Create a dataset backend."""

    @abstractmethod
    async def create_kvs_backend(
        self,
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
        configuration: Configuration | None = None,
    ) -> KeyValueStoreBackend:
        """Create a key-value store backend."""

    @abstractmethod
    async def create_rq_backend(
        self,
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
        configuration: Configuration | None = None,
    ) -> RequestQueueBackend:
        """Create a request queue backend."""

    def get_rate_limit_errors(self) -> dict[int, int]:
        """Return statistics about rate limit errors encountered by the HTTP client in storage backend."""
        return {}

    def _raise_if_closing(self) -> None:
        """Raise if `close` was called."""
        if self._close_started:
            raise RuntimeError(f'The {self.__class__.__name__} is closed.')

    async def _purge_if_needed(
        self,
        backend: DatasetBackend | KeyValueStoreBackend | RequestQueueBackend,
        configuration: Configuration,
    ) -> None:
        """Purge the storage behind the backend if needed.

        The purge is only performed if the configuration indicates that it should be done and the storage
        is not a named storage. Named storages are considered global and will typically outlive the run,
        so they are not purged. The storage backend purges each storage once, so that opening a storage again,
        such as by alias after by ID, keeps what was written to it since the first open returned. An open that
        runs during the purge waits for it to finish.

        Args:
            backend: The dataset, key-value store, or request queue backend to potentially purge.
            configuration: Configuration that determines whether purging should occur.
        """
        metadata = await backend.get_metadata()
        if not configuration.purge_on_start or metadata.name is not None:
            return

        if self._purged_storages is None or self._purge_locks is None:
            self._purged_storages = set()
            self._purge_locks = WeakValueDictionary()

        storage_key = (self.get_storage_backend_cache_key(configuration), type(backend), metadata.id)
        lock = self._purge_locks.setdefault(storage_key, asyncio.Lock())

        # A concurrent open of the same storage waits here, so that the purge can't delete what its caller writes.
        async with lock:
            if storage_key in self._purged_storages:
                return
            await backend.purge()
            self._purged_storages.add(storage_key)
