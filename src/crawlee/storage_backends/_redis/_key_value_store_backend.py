from __future__ import annotations

import json
from logging import getLogger
from typing import TYPE_CHECKING, Any

from redis.exceptions import RedisError
from typing_extensions import override

from crawlee._utils.file import infer_mime_type
from crawlee._utils.retry import retry_on_error
from crawlee.storage_backends._base import KeyValueStoreBackend
from crawlee.storage_backends._utils import batch_records_by_size
from crawlee.storage_backends.models import KeyValueStoreMetadata, KeyValueStoreRecord, KeyValueStoreRecordMetadata

from ._backend_mixin import MetadataUpdateParams, RedisBackendMixin
from ._utils import await_redis_response, expect_bytes

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from ._storage_backend import RedisStorageBackend

logger = getLogger(__name__)


class RedisKeyValueStoreBackend(KeyValueStoreBackend, RedisBackendMixin):
    """Redis implementation of the key-value store backend.

    This backend persists key-value data to Redis using hash data structures for efficient storage and retrieval.
    Keys are mapped to values with automatic content type detection and size tracking for metadata management.

    The key-value store data is stored in Redis using the following key pattern:
    - `key_value_stores:{name}:items` - Redis hash containing key-value pairs (values stored as binary data).
    - `key_value_stores:{name}:metadata_items` - Redis hash containing metadata for each key.
    - `key_value_stores:{name}:metadata` - Redis JSON object containing store metadata.

    Values are serialized based on their type: JSON objects are stored as UTF-8 encoded JSON strings,
    text values as UTF-8 encoded strings, and binary data as-is. The implementation automatically handles
    content type detection and maintains metadata about each record including size and MIME type information.

    All operations are atomic through Redis hash operations and pipeline transactions. The backend supports
    concurrent access through Redis's built-in atomic operations for hash fields.

    Values are stored as raw bytes, so the Redis client must not decode responses. A Redis client created with
    `decode_responses=True` is rejected when a value is read.
    """

    _DEFAULT_NAME = 'default'
    """Default Key-Value Store name key prefix when none provided."""

    _MAIN_KEY = 'key_value_stores'
    """Main Redis key prefix for Key-Value Store."""

    _STORAGE_TYPE = 'Key-value store'
    """Human-readable storage type for error messages."""

    _ITERATE_ENTRIES_BATCH_MAX_KEYS = 100
    """Maximum number of records fetched in a single batch in `iterate_entries`."""

    _ITERATE_ENTRIES_BATCH_MAX_BYTES = 8 * 1024 * 1024
    """Maximum total size of the records fetched in a single batch in `iterate_entries`.

    A single record larger than this is still fetched, but alone in its batch.
    """

    def __init__(self, storage_name: str, storage_id: str, storage_backend: RedisStorageBackend) -> None:
        """Initialize a new instance.

        Preferably use the `RedisKeyValueStoreBackend.open` class method to create a new instance.
        """
        super().__init__(storage_name=storage_name, storage_id=storage_id, storage_backend=storage_backend)

    @property
    def _items_key(self) -> str:
        """Return the Redis key for the items of KVS."""
        return f'{self._MAIN_KEY}:{self._storage_name}:items'

    @property
    def _metadata_items_key(self) -> str:
        """Return the Redis key for the items metadata of KVS."""
        return f'{self._MAIN_KEY}:{self._storage_name}:metadata_items'

    @classmethod
    async def open(
        cls,
        *,
        id: str | None,
        name: str | None,
        alias: str | None,
        storage_backend: RedisStorageBackend,
    ) -> RedisKeyValueStoreBackend:
        """Open or create a new Redis key-value store backend.

        This method attempts to open an existing key-value store from the Redis database. If a store with the specified
        ID or name exists, it loads the metadata from the database. If no existing store is found, a new one
        is created.

        Args:
            id: The ID of the key-value store. If not provided, a random ID will be generated.
            name: The name of the key-value store for named (global scope) storages.
            alias: The alias of the key-value store for unnamed (run scope) storages.
            storage_backend: The storage backend providing the Redis client.

        Returns:
            An instance for the opened or created storage backend.
        """
        return await cls._open(
            id=id,
            name=name,
            alias=alias,
            storage_backend=storage_backend,
            metadata_model=KeyValueStoreMetadata,
            extra_metadata_fields={},
            instance_kwargs={},
        )

    @retry_on_error(RedisError)
    @override
    async def get_metadata(self) -> KeyValueStoreMetadata:
        return await self._get_metadata(KeyValueStoreMetadata)

    @retry_on_error(RedisError)
    @override
    async def drop(self) -> None:
        await self._drop(extra_keys=[self._items_key, self._metadata_items_key])

    @retry_on_error(RedisError)
    @override
    async def purge(self) -> None:
        await self._purge(
            extra_keys=[self._items_key, self._metadata_items_key],
            metadata_kwargs=MetadataUpdateParams(update_accessed_at=True, update_modified_at=True),
        )

    @retry_on_error(RedisError)
    @override
    async def set_value(self, *, key: str, value: Any, content_type: str | None = None) -> None:
        # Special handling for None values
        if value is None:
            content_type = 'application/x-none'  # Special content type to identify None values
            value_bytes = b''
        else:
            content_type = content_type or infer_mime_type(value)

            # Serialize the value to bytes.
            if 'application/json' in content_type:
                value_bytes = json.dumps(value, default=str, ensure_ascii=False).encode('utf-8')
            elif isinstance(value, str):
                value_bytes = value.encode('utf-8')
            elif isinstance(value, (bytes, bytearray)):
                value_bytes = value
            else:
                # Fallback: attempt to convert to string and encode.
                value_bytes = str(value).encode('utf-8')

        size = len(value_bytes)
        item_metadata = KeyValueStoreRecordMetadata(
            key=key,
            content_type=content_type,
            size=size,
        )
        async with self._get_pipeline() as pipe:
            await await_redis_response(pipe.hset(self._items_key, key, value_bytes))

            await await_redis_response(
                pipe.hset(
                    self._metadata_items_key,
                    key,
                    item_metadata.model_dump_json(by_alias=True),
                )
            )
            await self._update_metadata(pipe, **MetadataUpdateParams(update_accessed_at=True, update_modified_at=True))

    @retry_on_error(RedisError)
    @override
    async def get_value(self, *, key: str) -> KeyValueStoreRecord | None:
        async with self._get_pipeline(with_execute=False) as pipe:
            await await_redis_response(pipe.hget(self._metadata_items_key, key))
            await await_redis_response(pipe.hget(self._items_key, key))
            await self._update_metadata(pipe, **MetadataUpdateParams(update_accessed_at=True))
            serialized_metadata_item, value, *_ = await pipe.execute()

        if not isinstance(serialized_metadata_item, (str, bytes, bytearray)):
            logger.warning('Metadata for key "%s" is missing or invalid.', key)
            return None

        metadata_item = KeyValueStoreRecordMetadata.model_validate_json(serialized_metadata_item)
        value_bytes = expect_bytes(value)

        return self._build_record(metadata_item, value_bytes)

    @staticmethod
    def _build_record(
        metadata_item: KeyValueStoreRecordMetadata, value_bytes: bytes | None
    ) -> KeyValueStoreRecord | None:
        """Deserialize a stored value based on its content type into a record.

        Returns None, after logging a warning, when the value is missing or cannot be decoded as the content type
        claims.
        """
        key = metadata_item.key

        if value_bytes is None:
            logger.warning('Value for key "%s" is missing.', key)
            return None

        # Handle None values
        if metadata_item.content_type == 'application/x-none':
            value = None
        # Handle JSON values
        elif 'application/json' in metadata_item.content_type:
            try:
                value = json.loads(value_bytes.decode('utf-8'))
            except (json.JSONDecodeError, UnicodeDecodeError):
                logger.warning('Failed to decode JSON value for key "%s"', key)
                return None
        # Handle text values
        elif metadata_item.content_type.startswith('text/'):
            try:
                value = value_bytes.decode('utf-8')
            except UnicodeDecodeError:
                logger.warning('Failed to decode text value for key "%s"', key)
                return None
        # Handle binary values
        else:
            value = value_bytes

        return KeyValueStoreRecord(value=value, **metadata_item.model_dump())

    @retry_on_error(RedisError)
    @override
    async def delete_value(self, *, key: str) -> None:
        async with self._get_pipeline() as pipe:
            await await_redis_response(pipe.hdel(self._items_key, key))
            await await_redis_response(pipe.hdel(self._metadata_items_key, key))
            await self._update_metadata(pipe, **MetadataUpdateParams(update_accessed_at=True, update_modified_at=True))

    @override
    async def iterate_keys(
        self,
        *,
        exclusive_start_key: str | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[KeyValueStoreRecordMetadata]:
        items_data = await await_redis_response(self.redis.hgetall(self._metadata_items_key))

        if not items_data:
            return  # No items to iterate over

        if not isinstance(items_data, dict):
            raise TypeError('The items data was received in an incorrect format.')

        # Get all keys, sorted alphabetically
        keys = sorted(items_data.keys())

        # Apply exclusive_start_key filter if provided
        if exclusive_start_key is not None:
            keys = [k for k in keys if (k.decode() if isinstance(k, bytes) else k) > exclusive_start_key]

        # Apply limit if provided
        if limit is not None:
            keys = keys[:limit]

        # Yield metadata for each key
        for key in keys:
            record = items_data[key]
            if not isinstance(record, (str, bytes)):
                raise TypeError(f'Expected str or bytes, got {type(record)}')
            yield KeyValueStoreRecordMetadata.model_validate_json(record)

        async with self._get_pipeline() as pipe:
            await self._update_metadata(
                pipe,
                **MetadataUpdateParams(update_accessed_at=True),
            )

    @override
    async def iterate_entries(
        self,
        *,
        exclusive_start_key: str | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[KeyValueStoreRecord]:
        """Iterate over all the existing records in the key-value store, including their values.

        The records are fetched in batches with one MULTI transaction per batch, instead of one transaction per record
        as the default implementation does. The batches are bounded by the record sizes known from the metadata, so
        a store with large values does not load too many of them at once.
        """
        metadata_items = [
            item async for item in self.iterate_keys(exclusive_start_key=exclusive_start_key, limit=limit)
        ]

        for batch in batch_records_by_size(
            metadata_items,
            max_records=self._ITERATE_ENTRIES_BATCH_MAX_KEYS,
            max_bytes=self._ITERATE_ENTRIES_BATCH_MAX_BYTES,
        ):
            for record in await self._fetch_records(batch):
                yield record

    @retry_on_error(RedisError)
    async def _fetch_records(self, batch: list[KeyValueStoreRecordMetadata]) -> list[KeyValueStoreRecord]:
        """Fetch the metadata and values of the given records in one MULTI transaction and return the records."""
        keys = [item.key for item in batch]

        async with self._get_pipeline(with_execute=False) as pipe:
            await await_redis_response(pipe.hmget(self._metadata_items_key, keys))
            await await_redis_response(pipe.hmget(self._items_key, keys))
            serialized_metadata_items, values = await pipe.execute()

        records = []
        for serialized_metadata_item, value in zip(serialized_metadata_items, values, strict=True):
            # A missing entry means the record was deleted after it was listed, so it is skipped silently.
            if serialized_metadata_item is None or value is None:
                continue

            metadata_item = KeyValueStoreRecordMetadata.model_validate_json(serialized_metadata_item)
            record = self._build_record(metadata_item, expect_bytes(value))
            if record is not None:
                records.append(record)

        return records

    @override
    async def get_public_url(self, *, key: str) -> str:
        raise NotImplementedError('Public URLs are not supported for memory key-value stores.')

    @retry_on_error(RedisError)
    @override
    async def record_exists(self, *, key: str) -> bool:
        async with self._get_pipeline(with_execute=False) as pipe:
            await await_redis_response(pipe.hexists(self._items_key, key))
            await self._update_metadata(
                pipe,
                **MetadataUpdateParams(update_accessed_at=True),
            )
            results = await pipe.execute()

        return bool(results[0])
