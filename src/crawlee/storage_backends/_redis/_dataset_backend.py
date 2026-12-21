from __future__ import annotations

from collections.abc import Mapping
from logging import getLogger
from typing import TYPE_CHECKING, Any, NotRequired, cast

from typing_extensions import override

from crawlee._types import JsonSerializable
from crawlee._utils.log import LoggerOnce
from crawlee._utils.retry import retry_on_error
from crawlee.storage_backends._base import DatasetBackend
from crawlee.storage_backends._utils import warn_unsupported_list_options
from crawlee.storage_backends.models import DatasetItemsListPage, DatasetMetadata

from ._backend_mixin import TRANSIENT_ERRORS, MetadataUpdateParams, RedisBackendMixin
from ._utils import await_redis_response

if TYPE_CHECKING:
    from collections.abc import Sequence

    from redis.asyncio.client import Pipeline
    from redis.commands.json._util import JsonType

    from ._storage_backend import RedisStorageBackend

logger = getLogger(__name__)


class _DatasetMetadataUpdateParams(MetadataUpdateParams):
    """Parameters for updating dataset metadata."""

    new_item_count: NotRequired[int]
    delta_item_count: NotRequired[int]


class RedisDatasetBackend(DatasetBackend, RedisBackendMixin):
    """Redis implementation of the dataset backend.

    This backend persists dataset items to Redis as a RedisJSON array, in the order they were pushed.

    The dataset data is stored in Redis using the following key pattern:
    - `datasets:{name}:items` - Redis JSON array containing all dataset items.
    - `datasets:{name}:metadata` - Redis JSON object containing dataset metadata.

    A push appends the items and updates the metadata in one transaction. A page is read together with the item count
    in one transaction.
    """

    _DEFAULT_NAME = 'default'
    """Default Dataset name key prefix when none provided."""

    _MAIN_KEY = 'datasets'
    """Main Redis key prefix for Dataset."""

    _STORAGE_TYPE = 'Dataset'
    """Human-readable storage type for error messages."""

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

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def get_metadata(self) -> DatasetMetadata:
        return await self._get_metadata(DatasetMetadata)

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def drop(self) -> None:
        await self._drop(extra_keys=[self._items_key])

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def purge(self) -> None:
        await self._purge(
            extra_keys=[self._items_key],
            metadata_kwargs=_DatasetMetadataUpdateParams(
                new_item_count=0, update_accessed_at=True, update_modified_at=True
            ),
        )

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def push_data(self, items: Sequence[Mapping[str, JsonSerializable]]) -> None:
        async with self._get_pipeline() as pipe:
            # redis' `JsonType` types arrays as `list`, although `arrappend` only encodes them.
            redis_items = cast('list[JsonType]', items)
            pipe.json().arrappend(self._items_key, '$', *redis_items)
            await self._update_metadata(
                pipe,
                **_DatasetMetadataUpdateParams(
                    update_accessed_at=True, update_modified_at=True, delta_item_count=len(items)
                ),
            )

    @retry_on_error(*TRANSIENT_ERRORS)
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

        json_path = _get_page_json_path(offset=offset, limit=limit, desc=desc)

        async with self._get_pipeline(with_execute=False) as pipe:
            await await_redis_response(pipe.json().get(self.metadata_key, '$.item_count'))
            if json_path is not None:
                await await_redis_response(pipe.json().get(self._items_key, json_path))
            await self._update_metadata(pipe, **_DatasetMetadataUpdateParams(update_accessed_at=True))
            results = await pipe.execute()

        item_counts = results[0]
        values = results[1] if json_path is not None else []

        # The dataset was dropped.
        if not item_counts or values is None:
            return DatasetItemsListPage(count=0, offset=offset, limit=limit or 0, total=0, desc=desc, items=[])

        total = int(item_counts[0])

        # The slice holds the values in push order, and the items are numbered from 1 in that order.
        first_number = offset + 1
        if desc:
            first_number = 1 if limit is None else max(total - offset - limit, 0) + 1

        items = list[Mapping[str, JsonSerializable]]()
        for number, value in enumerate(values, start=first_number):
            if isinstance(value, dict):
                items.append(value)
            else:
                logger.warning('Dataset item %s in %s is not a dict, skipping', number, self._items_key)

        if desc:
            items.reverse()

        return DatasetItemsListPage(
            count=len(values),
            offset=offset,
            limit=limit if limit is not None else max(total - offset, 0),
            total=total,
            desc=desc,
            items=items,
        )

    @override
    async def _create_storage(self, pipeline: Pipeline) -> None:
        """Create the main dataset keys in Redis."""
        # Create an empty JSON array for items
        await await_redis_response(pipeline.json().set(self._items_key, '$', []))

    @override
    async def _specific_update_metadata(
        self,
        pipeline: Pipeline,
        *,
        new_item_count: int | None = None,
        delta_item_count: int | None = None,
        **_kwargs: Any,
    ) -> None:
        """Update the dataset metadata in the database.

        Args:
            pipeline: The Redis pipeline to use for the update.
            new_item_count: If provided, update the item count to this value.
            delta_item_count: If provided, increment the item count by this value.
        """
        if new_item_count is not None:
            await await_redis_response(
                pipeline.json().set(self.metadata_key, '$.item_count', new_item_count, nx=False, xx=True)
            )
        elif delta_item_count is not None:
            await await_redis_response(pipeline.json().numincrby(self.metadata_key, '$.item_count', delta_item_count))


def _get_page_json_path(*, offset: int, limit: int | None, desc: bool) -> str | None:
    """Return the JSONPath of the array slice that holds a page, in array order, or `None` for a page without items.

    With `desc`, the slice is counted from the end of the array with negative indexes, so that it doesn't depend on the
    item count. A negative index of zero would mean the start of the array, so the open end is left empty instead.
    """
    if limit == 0:
        return None

    if not desc:
        stop = '' if limit is None else offset + limit
        return f'$[{offset}:{stop}]'

    start = 0 if limit is None else -(offset + limit)
    stop = '' if offset == 0 else -offset
    return f'$[{start}:{stop}]'
