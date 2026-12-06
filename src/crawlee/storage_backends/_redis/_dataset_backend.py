from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from logging import getLogger
from typing import TYPE_CHECKING, Any, NotRequired

from redis.exceptions import RedisError
from typing_extensions import override

from crawlee._types import JsonSerializable
from crawlee._utils.log import LoggerOnce
from crawlee._utils.retry import retry_on_error
from crawlee.storage_backends._base import DatasetBackend
from crawlee.storage_backends._utils import warn_unsupported_list_options
from crawlee.storage_backends.models import DatasetItemsListPage, DatasetMetadata

from ._backend_mixin import MetadataUpdateParams, RedisBackendMixin
from ._utils import await_redis_response

if TYPE_CHECKING:
    from collections.abc import Sequence

    from redis.asyncio.client import Pipeline
    from redis.commands.core import AsyncScript

    from ._storage_backend import RedisStorageBackend

logger = getLogger(__name__)


class _DatasetMetadataUpdateParams(MetadataUpdateParams):
    """Parameters for updating dataset metadata."""

    new_item_count: NotRequired[int]


class RedisDatasetBackend(DatasetBackend, RedisBackendMixin):
    """Redis implementation of the dataset backend.

    This backend persists dataset items to a Redis hash, keyed by the number of each item in push order, so that a page
    is read by the numbers it covers.

    The dataset data is stored in Redis using the following key pattern:
    - `datasets:{name}:items` - Redis hash with the JSON of each item, keyed by its number, starting from 1.
    - `datasets:{name}:metadata` - Redis JSON object containing dataset metadata.

    Items are pushed in chunks, each numbered and counted in one Lua script. A page is read together with the item
    count in one Lua script.
    """

    _DEFAULT_NAME = 'default'
    """Default Dataset name key prefix when none provided."""

    _MAIN_KEY = 'datasets'
    """Main Redis key prefix for Dataset."""

    _STORAGE_TYPE = 'Dataset'
    """Human-readable storage type for error messages."""

    _PUSH_CHUNK_SIZE = 1000
    """Maximum number of items to pass to one call of the push script, so that no single call blocks Redis for long. The
    script also unpacks two values per item, and Lua in Redis fails to unpack about 8000 values."""

    def __init__(self, storage_name: str, storage_id: str, storage_backend: RedisStorageBackend) -> None:
        """Initialize a new instance.

        Preferably use the `RedisDatasetBackend.open` class method to create a new instance.

        Args:
            storage_name: Internal storage name used for Redis keys.
            storage_id: Unique identifier for the dataset.
            storage_backend: The storage backend providing the Redis client.
        """
        super().__init__(storage_name=storage_name, storage_id=storage_id, storage_backend=storage_backend)

        self._logger_once = LoggerOnce(logger)
        """Logs the warning about each set of unsupported list options once for this dataset."""

        self._push_items_script: AsyncScript | None = None
        self._get_items_script: AsyncScript | None = None

    @property
    def _items_key(self) -> str:
        """Return the Redis key for the items of this dataset."""
        return f'{self._MAIN_KEY}:{self._storage_name}:items'

    @classmethod
    async def open(
        cls,
        *,
        id: str | None,
        name: str | None,
        alias: str | None,
        storage_backend: RedisStorageBackend,
    ) -> RedisDatasetBackend:
        """Open or create a new Redis dataset backend.

        This method attempts to open an existing dataset from the Redis database. If a dataset with the specified
        ID or name exists, it loads the metadata from the database. If no existing store is found, a new one
        is created.

        Args:
            id: The ID of the dataset. If not provided, a random ID will be generated.
            name: The name of the dataset for named (global scope) storages.
            alias: The alias of the dataset for unnamed (run scope) storages.
            storage_backend: The storage backend providing the Redis client.

        Returns:
            An instance for the opened or created storage backend.
        """
        return await cls._open(
            id=id,
            name=name,
            alias=alias,
            storage_backend=storage_backend,
            metadata_model=DatasetMetadata,
            extra_metadata_fields={'item_count': 0},
            instance_kwargs={},
        )

    @retry_on_error(RedisError)
    @override
    async def get_metadata(self) -> DatasetMetadata:
        return await self._get_metadata(DatasetMetadata)

    @retry_on_error(RedisError)
    @override
    async def drop(self) -> None:
        await self._drop(extra_keys=[self._items_key])

    @retry_on_error(RedisError)
    @override
    async def purge(self) -> None:
        await self._purge(
            extra_keys=[self._items_key],
            metadata_kwargs=_DatasetMetadataUpdateParams(
                new_item_count=0, update_accessed_at=True, update_modified_at=True
            ),
        )

    @override
    async def push_data(self, items: Sequence[Mapping[str, JsonSerializable]]) -> None:
        now = datetime.now(UTC)
        # The push changes the item count, so both timestamps are written.
        self._timestamp_throttle.to_write(now, modified=True, with_other_changes=True)
        timestamp = json.dumps(now.isoformat())
        serialized_items = [json.dumps(item, ensure_ascii=False) for item in items]

        for start in range(0, len(serialized_items), self._PUSH_CHUNK_SIZE):
            await self._push_chunk(timestamp, serialized_items[start : start + self._PUSH_CHUNK_SIZE])

    @retry_on_error(RedisError)
    async def _push_chunk(self, timestamp: str, serialized_items: list[str]) -> None:
        await self._call_script(
            self._push_items_script,
            keys=[self._items_key, self.metadata_key],
            args=[timestamp, *serialized_items],
        )

    @retry_on_error(RedisError)
    @override
    async def get_data(
        self,
        *,
        offset: int = 0,
        limit: int | None = None,
        clean: bool = False,
        desc: bool = False,
        fields: list[str] | None = None,
        omit: list[str] | None = None,
        unwind: list[str] | None = None,
        skip_empty: bool = False,
        skip_hidden: bool = False,
        flatten: list[str] | None = None,
        view: str | None = None,
    ) -> DatasetItemsListPage:
        warn_unsupported_list_options(
            self._logger_once,
            self,
            clean=clean,
            fields=fields,
            omit=omit,
            unwind=unwind,
            skip_hidden=skip_hidden,
            flatten=flatten,
            view=view,
        )

        now = datetime.now(UTC)
        write_accessed_at, _ = self._timestamp_throttle.to_write(now, modified=False)
        accessed_at = json.dumps(now.isoformat()) if write_accessed_at else ''

        result = await self._call_script(
            self._get_items_script,
            keys=[self._items_key, self.metadata_key],
            args=[offset, -1 if limit is None else limit, int(desc), accessed_at],
        )

        # The dataset was dropped.
        if result is None:
            return DatasetItemsListPage(count=0, offset=offset, limit=limit or 0, total=0, desc=desc, items=[])

        total, *values = result

        # The items are parsed in one call, which is faster than a call per item. A client created with
        # `decode_responses=True` returns them as text.
        if values and isinstance(values[0], str):
            page_items = json.loads('[' + ','.join(values) + ']')
        else:
            page_items = json.loads(b'[' + b','.join(values) + b']')

        items = list[Mapping[str, JsonSerializable]]()
        for position, item in enumerate(page_items):
            if isinstance(item, dict):
                items.append(item)
            else:
                number = total - offset - position if desc else offset + position + 1
                logger.warning('Dataset item %s in %s is not a dict, skipping', number, self._items_key)

        return DatasetItemsListPage(
            count=len(values),
            offset=offset,
            limit=limit if limit is not None else max(total - offset, 0),
            total=total,
            desc=desc,
            items=items,
        )

    async def _call_script(self, script: AsyncScript | None, *, keys: list[str], args: list[Any]) -> Any:
        """Call a Lua script that writes the metadata timestamps."""
        if script is None:
            raise RuntimeError('Scripts not loaded. Call _ensure_scripts_loaded() before using the backend.')

        try:
            return await script(keys=keys, args=args, client=self.redis)
        except BaseException:
            # The timestamps of a failed or cancelled call may never reach Redis, so the next write, such as a retry,
            # writes them at once.
            self._timestamp_throttle.reset()
            raise

    @override
    async def _load_scripts(self) -> None:
        self._push_items_script = await self._create_script('dataset_push_items.lua')
        self._get_items_script = await self._create_script('dataset_get_items.lua')

    @override
    async def _specific_update_metadata(
        self,
        pipeline: Pipeline,
        *,
        new_item_count: int | None = None,
        **_kwargs: Any,
    ) -> None:
        """Update the dataset metadata in the database.

        Args:
            pipeline: The Redis pipeline to use for the update.
            new_item_count: If provided, update the item count to this value.
        """
        if new_item_count is not None:
            await await_redis_response(
                pipeline.json().set(self.metadata_key, '$.item_count', new_item_count, nx=False, xx=True)
            )
