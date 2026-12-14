from __future__ import annotations

from asyncio import Lock
from collections import defaultdict
from collections.abc import Awaitable, Callable, Coroutine, Hashable
from dataclasses import dataclass, field
from functools import partial
from typing import TYPE_CHECKING, TypeVar
from weakref import WeakValueDictionary, ref

from crawlee._utils.raise_if_too_many_kwargs import raise_if_too_many_kwargs
from crawlee.storage_backends._base import DatasetBackend, KeyValueStoreBackend, RequestQueueBackend

from ._utils import validate_storage_alias, validate_storage_name

if TYPE_CHECKING:
    from ._base import Storage

T = TypeVar('T', bound='Storage')


@dataclass
class _StorageCache:
    """Cache for storage instances."""

    by_id: defaultdict[type[Storage], defaultdict[str, defaultdict[Hashable, Storage]]] = field(
        default_factory=lambda: defaultdict(lambda: defaultdict(defaultdict))
    )
    """Cache for storage instances by ID. Example: by_id[Dataset]['some_id']['some_additional_cache_key']."""

    by_name: defaultdict[type[Storage], defaultdict[str, defaultdict[Hashable, Storage]]] = field(
        default_factory=lambda: defaultdict(lambda: defaultdict(defaultdict))
    )
    """Cache for storage instances by name. Example: by_name[Dataset]['some_name']['some_additional_cache_key']"""

    by_alias: defaultdict[type[Storage], defaultdict[str, defaultdict[Hashable, Storage]]] = field(
        default_factory=lambda: defaultdict(lambda: defaultdict(defaultdict))
    )
    """Cache for storage instances by alias. Example: by_alias[Dataset]['some_alias']['some_additional_cache_key']"""

    def remove_from_cache(self, storage_instance: Storage) -> None:
        """Remove a storage instance from the cache.

        Args:
            storage_instance: The storage instance to remove.
        """
        storage_type = type(storage_instance)

        # Remove from ID cache
        for additional_key, cached in list(self.by_id[storage_type][storage_instance.id].items()):
            if cached is storage_instance:
                del self.by_id[storage_type][storage_instance.id][additional_key]

        # Remove from name cache or alias cache. It can never be in both.
        if storage_instance.name is not None:
            for additional_key, cached in list(self.by_name[storage_type][storage_instance.name].items()):
                if cached is storage_instance:
                    del self.by_name[storage_type][storage_instance.name][additional_key]
        else:
            for alias_key in self.by_alias[storage_type]:
                for additional_key, cached in list(self.by_alias[storage_type][alias_key].items()):
                    if cached is storage_instance:
                        del self.by_alias[storage_type][alias_key][additional_key]


BackendOpenerCoro = Coroutine[None, None, DatasetBackend | KeyValueStoreBackend | RequestQueueBackend]
"""Type alias for the backend opener function."""

CloseCallbackRegistrar = Callable[[Callable[[], Awaitable[None]]], None]
"""Type alias for the function that registers a callback awaited when the storage backend closes."""


async def _release_nothing(_storage: Storage) -> None:
    """Release nothing, for storages that hold no resources."""


class StorageInstanceManager:
    """Manager for caching and managing storage instances.

    This class centralizes the caching logic for all storage types (Dataset, KeyValueStore, RequestQueue)
    and provides a unified interface for opening and managing storage instances.
    """

    _DEFAULT_STORAGE_ALIAS = '__default__'
    """Reserved alias for default unnamed storage."""

    def __init__(self) -> None:
        self._cache: _StorageCache = _StorageCache()
        self._opener_locks: WeakValueDictionary[tuple, Lock] = WeakValueDictionary()

    async def open_storage_instance(
        self,
        cls: type[T],
        *,
        id: str | None,
        name: str | None,
        alias: str | None,
        backend_opener_coro: BackendOpenerCoro,
        register_close_callback: CloseCallbackRegistrar,
        release_resources: Callable[[T], Awaitable[None]] = _release_nothing,
        storage_backend_cache_key: Hashable = '',
    ) -> T:
        """Open a storage instance with caching support.

        Args:
            cls: The storage class to instantiate.
            id: Storage ID.
            name: Storage name. (global scope, persists across runs). Name can only contain letters "a" through "z",
                the digits "0" through "9", and the hyphen ("-") but only in the middle of the string
                (e.g. "my-value-1").
            alias: Storage alias (run scope, creates unnamed storage).
            backend_opener_coro: Coroutine to open the dataset, KVS or RQ backend when the instance is not cached under
                `id`, `name` or `alias`.
            register_close_callback: Function that registers a callback awaited when the storage backend closes. The
                callback removes the storage from the cache and releases its resources.
            release_resources: Function that the close callback awaits with the storage after removing it from the
                cache. Does nothing by default.
            storage_backend_cache_key: Additional optional key from storage backend to differentiate cache entries.

        Returns:
            The storage instance.

        Raises:
            ValueError: If multiple parameters out of `id`, `name`, and `alias` are specified.
        """
        try:
            if name == self._DEFAULT_STORAGE_ALIAS:
                raise ValueError(
                    f'Storage name cannot be "{self._DEFAULT_STORAGE_ALIAS}" as it is reserved for default alias.'
                )

            # Validate input parameters.
            raise_if_too_many_kwargs(id=id, name=name, alias=alias)

            # Auto-set alias='__default__' when no parameters are specified.
            if not any([name, alias, id]):
                alias = self._DEFAULT_STORAGE_ALIAS

            # Check cache without lock first for performance.
            if cached_instance := self._get_from_cache(
                cls,
                id=id,
                name=name,
                alias=alias,
                storage_backend_cache_key=storage_backend_cache_key,
            ):
                return cached_instance

            # Validate storage name
            if name is not None:
                validate_storage_name(name)

            # Validate storage alias
            if alias is not None:
                validate_storage_alias(alias)

            # Acquire lock for this opener
            opener_lock_key = (cls, str(id or name or alias), storage_backend_cache_key)
            if not (lock := self._opener_locks.get(opener_lock_key)):
                lock = Lock()
                self._opener_locks[opener_lock_key] = lock

            async with lock:
                # Another task could have created the storage while we were waiting for the lock - check if that
                # happened
                if cached_instance := self._get_from_cache(
                    cls,
                    id=id,
                    name=name,
                    alias=alias,
                    storage_backend_cache_key=storage_backend_cache_key,
                ):
                    return cached_instance

                # Check for conflicts between named and alias storages
                self._check_name_alias_conflict(
                    cls,
                    name=name,
                    alias=alias,
                    storage_backend_cache_key=storage_backend_cache_key,
                )

                # Create new instance
                backend: KeyValueStoreBackend | DatasetBackend | RequestQueueBackend
                backend = await backend_opener_coro
                close_backend = True

                try:
                    metadata = await backend.get_metadata()

                    # The storage may already be open under another identifier, such as by ID before by alias.
                    if cached_instance := self._get_from_cache(
                        cls,
                        id=metadata.id,
                        storage_backend_cache_key=storage_backend_cache_key,
                    ):
                        close_backend = False
                        await backend.close()
                        if alias is not None:
                            self._cache.by_alias[cls][alias][storage_backend_cache_key] = cached_instance
                        return cached_instance

                    instance = cls(backend, metadata.id, metadata.name)  # ty: ignore[too-many-positional-arguments]
                    instance_name = getattr(instance, 'name', None)

                    # A weak reference, so that a dropped storage isn't kept alive until the storage backend closes. The
                    # registration raises when the storage backend is closing, so it comes before caching.
                    register_close_callback(partial(self._close_storage_instance, ref(instance), release_resources))
                    close_backend = False
                finally:
                    if close_backend:
                        await backend.close()

                # Cache the instance.
                # Note: No awaits in this section. All cache entries must be written
                # atomically to ensure pre-checks outside the lock see consistent state.

                # Always cache by id.
                self._cache.by_id[cls][instance.id][storage_backend_cache_key] = instance

                # Cache named storage.
                if instance_name is not None:
                    self._cache.by_name[cls][instance_name][storage_backend_cache_key] = instance

                # Cache unnamed storage.
                if alias is not None:
                    self._cache.by_alias[cls][alias][storage_backend_cache_key] = instance

                return instance

        finally:
            # Make sure the backend opener is closed.
            # If it was awaited, then closing is no operation, if it was not awaited, this is the cleanup.
            backend_opener_coro.close()

    def remove_from_cache(self, storage_instance: Storage) -> None:
        """Remove a storage instance from the cache.

        Args:
            storage_instance: The storage instance to remove.
        """
        self._cache.remove_from_cache(storage_instance)

    def clear_cache(self) -> None:
        """Clear all cached storage instances."""
        self._cache = _StorageCache()

    async def _close_storage_instance(
        self, instance_ref: ref[T], release_resources: Callable[[T], Awaitable[None]]
    ) -> None:
        """Remove a storage of a closing storage backend from the cache and release its resources."""
        instance = instance_ref()
        if instance is None:
            return

        self.remove_from_cache(instance)
        await release_resources(instance)

    def _get_from_cache(
        self,
        cls: type[T],
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
        storage_backend_cache_key: Hashable = '',
    ) -> T | None:
        """Get a storage instance from the cache."""
        if id is not None and (cached_instance := self._cache.by_id[cls][id].get(storage_backend_cache_key)):
            if isinstance(cached_instance, cls):
                return cached_instance
            raise RuntimeError('Cached instance type mismatch.')

        if name is not None and (cached_instance := self._cache.by_name[cls][name].get(storage_backend_cache_key)):
            if isinstance(cached_instance, cls):
                return cached_instance
            raise RuntimeError('Cached instance type mismatch.')

        if alias is not None and (cached_instance := self._cache.by_alias[cls][alias].get(storage_backend_cache_key)):
            if isinstance(cached_instance, cls):
                return cached_instance
            raise RuntimeError('Cached instance type mismatch.')

        return None

    def _check_name_alias_conflict(
        self,
        cls: type[T],
        *,
        name: str | None = None,
        alias: str | None = None,
        storage_backend_cache_key: Hashable = '',
    ) -> None:
        """Check for conflicts between named and alias storages."""
        if alias and (self._cache.by_name[cls][alias].get(storage_backend_cache_key)):
            raise ValueError(
                f'Cannot create alias storage "{alias}" because a named storage with the same name already exists. '
                f'Use a different alias or drop the existing named storage first.'
            )

        if name and (self._cache.by_alias[cls][name].get(storage_backend_cache_key)):
            raise ValueError(
                f'Cannot create named storage "{name}" because an alias storage with the same name already exists. '
                f'Use a different name or drop the existing alias storage first.'
            )
