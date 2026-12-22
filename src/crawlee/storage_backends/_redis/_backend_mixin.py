from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from logging import getLogger
from typing import TYPE_CHECKING, Any, ClassVar, TypedDict, overload

from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ReadOnlyError
from redis.exceptions import TimeoutError as RedisTimeoutError

from crawlee._utils.crypto import crypto_random_object_id
from crawlee.storage_backends._utils import TimestampThrottle

from ._utils import await_redis_response, read_lua_script

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from typing import NotRequired, Self

    from redis.asyncio import Redis
    from redis.asyncio.client import Pipeline
    from redis.commands.core import AsyncScript

    from crawlee.storage_backends.models import DatasetMetadata, KeyValueStoreMetadata, RequestQueueMetadata

    from ._storage_backend import RedisStorageBackend


logger = getLogger(__name__)

# Errors that another attempt at the same Redis call can get past, such as a lost connection, a full connection pool, a
# server that is still loading its data or a write to a server that a failover turned into a replica. Any other error
# reply, such as one for a key of the wrong type, is raised at once.
TRANSIENT_ERRORS: tuple[type[Exception], ...] = (RedisConnectionError, RedisTimeoutError, ReadOnlyError)


class MetadataUpdateParams(TypedDict, total=False):
    """Parameters for updating metadata."""

    update_accessed_at: NotRequired[bool]
    update_modified_at: NotRequired[bool]


class RedisBackendMixin:
    """Mixin class for Redis storage backends.

    This mixin provides common Redis operations and basic methods for Redis storage backends.
    """

    _DEFAULT_NAME = 'default'
    """Default storage name in key prefix when none provided."""

    _MAIN_KEY: ClassVar[str]
    """Main Redis key prefix for this storage type."""

    _STORAGE_TYPE: ClassVar[str]
    """Human-readable storage type for error messages."""

    def __init__(self, storage_name: str, storage_id: str, storage_backend: RedisStorageBackend) -> None:
        self._storage_name = storage_name
        self._storage_id = storage_id
        self._storage_backend = storage_backend

        self._scripts_loaded = False

        self._timestamp_throttle = TimestampThrottle()
        """Spares the metadata writes of timestamps alone that aren't due yet."""

    @property
    def redis(self) -> Redis:
        """Return the Redis client instance."""
        return self._storage_backend.redis

    @property
    def metadata_key(self) -> str:
        """Return the Redis key for the metadata of this storage."""
        return f'{self._MAIN_KEY}:{self._storage_name}:metadata'

    @classmethod
    async def _get_metadata_by_name(cls, name: str, redis: Redis, *, with_wait: bool = False) -> dict | None:
        """Retrieve metadata by storage name.

        Args:
            name: The name of the storage.
            redis: The Redis client instance.
            with_wait: Whether to wait for the storage to be created if it doesn't exist.
        """
        if with_wait:
            # Wait for the creation signal (max 30 seconds)
            await await_redis_response(redis.blpop([f'{cls._MAIN_KEY}:{name}:created_signal'], timeout=30))
            # Signal consumed, push it back for other waiters
            await await_redis_response(redis.lpush(f'{cls._MAIN_KEY}:{name}:created_signal', 1))

        response = await await_redis_response(redis.json().get(f'{cls._MAIN_KEY}:{name}:metadata'))
        data = response[0] if response is not None and isinstance(response, list) else response
        if data is not None and not isinstance(data, dict):
            raise TypeError('The metadata data was received in an incorrect format.')
        return data

    @classmethod
    async def _get_metadata_name_by_id(cls, id: str, redis: Redis) -> str | None:
        """Retrieve storage name by ID from id_to_name index.

        Args:
            id: The ID of the storage.
            redis: The Redis client instance.
        """
        name = await await_redis_response(redis.hget(f'{cls._MAIN_KEY}:id_to_name', id))
        if isinstance(name, str) or name is None:
            return name
        if isinstance(name, bytes):
            return name.decode('utf-8')
        return None

    @classmethod
    async def _open(
        cls,
        *,
        id: str | None,
        name: str | None,
        alias: str | None,
        metadata_model: type[DatasetMetadata | KeyValueStoreMetadata | RequestQueueMetadata],
        storage_backend: RedisStorageBackend,
        extra_metadata_fields: dict[str, Any],
        instance_kwargs: dict[str, Any],
    ) -> Self:
        """Open or create a new Redis storage backend.

        Args:
            id: The ID of the storage. If not provided, a random ID will be generated.
            name: The name of the storage for named (global scope) storages.
            alias: The alias of the storage for unnamed (run scope) storages.
            storage_backend: The storage backend providing the Redis client.
            metadata_model: Pydantic model for metadata validation.
            extra_metadata_fields: Storage-specific metadata fields.
            instance_kwargs: Additional arguments for the backend constructor.

        Returns:
            An instance for the opened or created storage backend.
        """
        internal_name = name or alias or cls._DEFAULT_NAME
        storage_id: str | None = None
        # Determine if storage exists by ID or name
        if id:
            storage_name = await cls._get_metadata_name_by_id(id=id, redis=storage_backend.redis)
            storage_id = id
            if storage_name is None:
                raise ValueError(f'{cls._STORAGE_TYPE} with ID "{id}" does not exist.')
        else:
            metadata_data = await cls._get_metadata_by_name(name=internal_name, redis=storage_backend.redis)
            storage_name = internal_name if metadata_data is not None else None
            storage_id = metadata_data['id'] if metadata_data is not None else None
        # If both storage_name and storage_id are found, open existing storage
        if storage_name and storage_id:
            backend = cls(
                storage_name=storage_name, storage_id=storage_id, storage_backend=storage_backend, **instance_kwargs
            )
            async with backend._get_pipeline() as pipe:
                await backend._update_metadata(pipe, update_accessed_at=True)
        # Otherwise, create a new storage
        else:
            now = datetime.now(UTC)
            metadata = metadata_model(
                id=crypto_random_object_id(),
                name=name,
                created_at=now,
                accessed_at=now,
                modified_at=now,
                **extra_metadata_fields,
            )
            backend = cls(
                storage_name=internal_name, storage_id=metadata.id, storage_backend=storage_backend, **instance_kwargs
            )
            created = await backend._create_metadata_and_storage(internal_name, metadata.model_dump())
            # The storage was probably not created due to a race condition. Let's try to open it using the name.
            if not created:
                metadata_data = await cls._get_metadata_by_name(
                    name=internal_name, redis=storage_backend.redis, with_wait=True
                )
                if metadata_data is None:
                    raise RuntimeError(
                        f'{cls._STORAGE_TYPE} "{internal_name}" is being created by another client, but its metadata '
                        'did not appear in time.'
                    )

                # The storage that won the race has its own ID, which the backend must use to drop it.
                backend = cls(
                    storage_name=internal_name,
                    storage_id=metadata_data['id'],
                    storage_backend=storage_backend,
                    **instance_kwargs,
                )

        # Ensure Lua scripts are loaded
        await backend._ensure_scripts_loaded()
        return backend

    async def _load_scripts(self) -> None:
        """Load Lua scripts in Redis."""
        return

    async def _ensure_scripts_loaded(self) -> None:
        """Ensure Lua scripts are loaded in Redis."""
        if not self._scripts_loaded:
            await self._load_scripts()
            self._scripts_loaded = True

    @asynccontextmanager
    async def _get_pipeline(self, *, with_execute: bool = True) -> AsyncGenerator[Pipeline]:
        """Create a new Redis pipeline."""
        try:
            async with self.redis.pipeline() as pipe:
                try:
                    pipe.multi()
                    yield pipe
                finally:
                    if with_execute:
                        await pipe.execute()
        except BaseException:
            # The timestamps of a failed or cancelled transaction never reach Redis, so the next write, such as a retry,
            # writes them at once.
            self._timestamp_throttle.reset()
            raise

    async def _create_storage(self, pipeline: Pipeline) -> None:
        """Create the actual storage structure in Redis."""

    async def _create_script(self, script_name: str) -> AsyncScript:
        """Load a Lua script from a file and return a Script object."""
        script_content = await asyncio.to_thread(read_lua_script, script_name)

        return self.redis.register_script(script_content)

    async def _create_metadata_and_storage(self, storage_name: str, metadata: dict) -> bool:
        index_id_to_name = f'{self._MAIN_KEY}:id_to_name'
        index_name_to_id = f'{self._MAIN_KEY}:name_to_id'
        metadata['created_at'] = metadata['created_at'].isoformat()
        metadata['accessed_at'] = metadata['accessed_at'].isoformat()
        metadata['modified_at'] = metadata['modified_at'].isoformat()

        # Try to create name_to_id index entry, if it already exists, return False.
        name_to_id = await await_redis_response(self.redis.hsetnx(index_name_to_id, storage_name, metadata['id']))
        # If name already exists, return False. Probably an attempt at parallel creation.
        if not name_to_id:
            return False

        # Create id_to_name index entry, metadata, and storage structure in a transaction.
        async with self._get_pipeline() as pipe:
            await await_redis_response(pipe.hsetnx(index_id_to_name, metadata['id'], storage_name))
            await await_redis_response(pipe.json().set(self.metadata_key, '$', metadata))
            await await_redis_response(pipe.lpush(f'{self._MAIN_KEY}:{storage_name}:created_signal', 1))

            await self._create_storage(pipe)

        return True

    async def _drop(self, extra_keys: list[str]) -> None:
        async with self._get_pipeline() as pipe:
            await pipe.delete(self.metadata_key)
            await await_redis_response(pipe.hdel(f'{self._MAIN_KEY}:id_to_name', self._storage_id))
            await await_redis_response(pipe.hdel(f'{self._MAIN_KEY}:name_to_id', self._storage_name))
            await pipe.delete(f'{self._MAIN_KEY}:{self._storage_name}:created_signal')
            for key in extra_keys:
                await pipe.delete(key)

    async def _purge(self, extra_keys: list[str], metadata_kwargs: MetadataUpdateParams) -> None:
        async with self._get_pipeline() as pipe:
            for key in extra_keys:
                await pipe.delete(key)
            await self._update_metadata(pipe, force=True, **metadata_kwargs)
            await self._create_storage(pipe)

    @overload
    async def _get_metadata(self, metadata_model: type[DatasetMetadata]) -> DatasetMetadata: ...
    @overload
    async def _get_metadata(self, metadata_model: type[KeyValueStoreMetadata]) -> KeyValueStoreMetadata: ...
    @overload
    async def _get_metadata(self, metadata_model: type[RequestQueueMetadata]) -> RequestQueueMetadata: ...

    async def _get_metadata(
        self, metadata_model: type[DatasetMetadata | KeyValueStoreMetadata | RequestQueueMetadata]
    ) -> DatasetMetadata | KeyValueStoreMetadata | RequestQueueMetadata:
        """Retrieve the storage metadata."""
        metadata_dict = await self._get_metadata_by_name(name=self._storage_name, redis=self.redis)
        if metadata_dict is None:
            raise ValueError(f'{self._STORAGE_TYPE} with name "{self._storage_name}" does not exist.')
        async with self._get_pipeline() as pipe:
            await self._update_metadata(pipe, update_accessed_at=True)

        return metadata_model.model_validate(metadata_dict)

    async def _specific_update_metadata(self, pipeline: Pipeline, **kwargs: Any) -> None:
        """Pipeline operations storage-specific metadata updates.

        Must be implemented by concrete classes.

        Args:
            pipeline: The Redis pipeline to use for the update.
            **kwargs: Storage-specific update parameters.
        """

    async def _update_metadata(
        self,
        pipeline: Pipeline,
        *,
        update_accessed_at: bool = False,
        update_modified_at: bool = False,
        force: bool = False,
        **kwargs: Any,
    ) -> None:
        """Update storage metadata combining common and specific fields.

        Args:
            pipeline: The Redis pipeline to use for the update.
            update_accessed_at: Whether to update accessed_at timestamp when it's due.
            update_modified_at: Whether to update modified_at timestamp when it's due.
            force: Whether to update the requested timestamps also when they aren't due.
            **kwargs: Additional arguments for _specific_update_metadata.
        """
        now = datetime.now(UTC)

        if update_accessed_at or update_modified_at:
            update_accessed_at, update_modified_at = self._timestamp_throttle.to_write(
                now, modified=update_modified_at, with_other_changes=bool(kwargs) or force
            )

        if update_accessed_at:
            await await_redis_response(
                pipeline.json().set(self.metadata_key, '$.accessed_at', now.isoformat(), nx=False, xx=True)
            )
        if update_modified_at:
            await await_redis_response(
                pipeline.json().set(self.metadata_key, '$.modified_at', now.isoformat(), nx=False, xx=True)
            )

        await self._specific_update_metadata(pipeline, **kwargs)
