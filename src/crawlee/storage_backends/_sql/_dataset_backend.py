from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from logging import getLogger
from typing import TYPE_CHECKING, Any, Self, cast

from sqlalchemy import CursorResult, delete, insert, select
from sqlalchemy import func as sql_func
from sqlalchemy.exc import SQLAlchemyError
from typing_extensions import override

from crawlee._types import JsonSerializable
from crawlee._utils.log import LoggerOnce
from crawlee._utils.retry import retry_on_error
from crawlee.storage_backends._base import DatasetBackend
from crawlee.storage_backends._utils import warn_unsupported_list_options
from crawlee.storage_backends.models import DatasetItemsListPage, DatasetMetadata

from ._backend_mixin import MetadataUpdateParams, SqlBackendMixin
from ._db_models import DatasetItemDb, DatasetMetadataBufferDb, DatasetMetadataDb

if TYPE_CHECKING:
    from collections.abc import Sequence
    from typing import NotRequired

    from sqlalchemy.ext.asyncio import AsyncSession

    from ._storage_backend import SqlStorageBackend


logger = getLogger(__name__)


class _DatasetMetadataUpdateParams(MetadataUpdateParams):
    """Parameters for updating dataset metadata."""

    delta_item_count: NotRequired[int]


@dataclass(frozen=True)
class _PageEnd:
    """Where a page read from the dataset ended."""

    desc: bool
    """Whether the page was read in descending order."""

    offset: int
    """Offset of the page that follows."""

    item_id: int
    """ID of the last item of the page."""

    total: int
    """Number of items in the dataset when the page was read."""

    first_item_id: int | None
    """ID of the first item of the dataset when the page was read."""


class SqlDatasetBackend(DatasetBackend, SqlBackendMixin[DatasetMetadataDb, DatasetMetadataBufferDb, DatasetItemDb]):
    """SQL implementation of the dataset backend.

    This backend persists dataset items to a SQL database using two tables for storage
    and retrieval. Items are stored as JSON with automatic ordering preservation.

    The dataset data is stored in SQL database tables following the pattern:
    - `datasets` table: Contains dataset metadata (id, name, timestamps, item_count)
    - `dataset_records` table: Contains individual items with JSON data and auto-increment ordering
    - `dataset_metadata_buffer` table: Buffers metadata updates for performance optimization

    Items are stored as a JSON object in SQLite and as JSONB in PostgreSQL. These objects must be JSON-serializable.
    The `item_id` auto-increment primary key ensures insertion order is preserved. A page skips `offset` entries of the
    `(dataset_id, item_id)` index, and a read of the page after the previous one continues after its last item while
    the number of items and the first item stay the same.
    All operations are wrapped in database transactions with CASCADE deletion support.
    """

    _DEFAULT_NAME = 'default'
    """Default dataset name used when no name is provided."""

    _METADATA_TABLE = DatasetMetadataDb
    """SQLAlchemy model for dataset metadata."""

    _ITEM_TABLE = DatasetItemDb
    """SQLAlchemy model for dataset items."""

    _STORAGE_TYPE = 'Dataset'
    """Human-readable storage type for error messages."""

    _BUFFER_TABLE = DatasetMetadataBufferDb
    """SQLAlchemy model for metadata buffer."""

    def __init__(
        self,
        *,
        id: str,
        storage_backend: SqlStorageBackend,
    ) -> None:
        """Initialize a new instance.

        Preferably use the `SqlDatasetBackend.open` class method to create a new instance.
        """
        super().__init__(id=id, storage_backend=storage_backend)

        self._logger_once = LoggerOnce(logger)
        """Logs the warning about each set of unsupported list options once for this dataset."""

        self._last_page_end: _PageEnd | None = None
        """Where the last page read ended, so that a read of the next page doesn't skip `offset` items again."""

    @classmethod
    async def open(
        cls,
        *,
        id: str | None,
        name: str | None,
        alias: str | None,
        storage_backend: SqlStorageBackend,
    ) -> Self:
        """Open an existing dataset or create a new one.

        Args:
            id: The ID of the dataset to open. If provided, searches for existing dataset by ID.
            name: The name of the dataset for named (global scope) storages.
            alias: The alias of the dataset for unnamed (run scope) storages.
            storage_backend: The SQL storage backend instance.

        Returns:
            An instance for the opened or created storage backend.

        Raises:
            ValueError: If a dataset with the specified ID is not found.
        """
        return await cls._safely_open(
            id=id,
            name=name,
            alias=alias,
            storage_backend=storage_backend,
            metadata_model=DatasetMetadata,
            extra_metadata_fields={'item_count': 0},
        )

    @retry_on_error(SQLAlchemyError)
    @override
    async def get_metadata(self) -> DatasetMetadata:
        # The database is a single place of truth
        return await self._get_metadata(DatasetMetadata)

    @retry_on_error(SQLAlchemyError)
    @override
    async def drop(self) -> None:
        """Delete this dataset and all its items from the database.

        This operation is irreversible. Uses CASCADE deletion to remove all related items.
        """
        await self._drop()

    @retry_on_error(SQLAlchemyError)
    @override
    async def purge(self) -> None:
        """Remove all items from this dataset while keeping the dataset.

        Deletes this dataset's records from the `dataset_records` table and subtracts their number from the item count.
        """
        async with self.get_session(with_simple_commit=True) as session:
            result = await session.execute(delete(self._ITEM_TABLE).where(self._ITEM_TABLE.dataset_id == self._id))
            result = cast('CursorResult', result) if not isinstance(result, CursorResult) else result
            # A push commits its items together with the buffer record that counts them, so the count stays right also
            # with pushes whose buffer records aren't applied yet.
            await self._add_buffer_record(session, update_modified_at=True, delta_item_count=-result.rowcount)

    @retry_on_error(SQLAlchemyError)
    @override
    async def push_data(self, items: Sequence[Mapping[str, JsonSerializable]]) -> None:
        db_items = [{'dataset_id': self._id, 'data': item} for item in items]

        async with self.get_session(with_simple_commit=True) as session:
            # Rows passed as parameters run as an executemany, so a large push stays under the database's limit on bind
            # parameters per statement.
            await session.execute(insert(self._ITEM_TABLE), db_items)

            await self._add_buffer_record(session, update_modified_at=True, delta_item_count=len(items))

    @retry_on_error(SQLAlchemyError)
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

        await self._process_buffers()

        # `item_count` lacks the pushes whose buffered update hasn't been applied yet, so their deltas are added.
        pending_delta_stmt = (
            select(sql_func.coalesce(sql_func.sum(self._BUFFER_TABLE.delta_item_count), 0))
            .where(self._BUFFER_TABLE.storage_id == self._id)
            .scalar_subquery()
        )
        first_item_id_stmt = (
            select(sql_func.min(self._ITEM_TABLE.item_id))
            .where(self._ITEM_TABLE.dataset_id == self._id)
            .scalar_subquery()
        )
        total_stmt = select(self._METADATA_TABLE.item_count + pending_delta_stmt, first_item_id_stmt).where(
            self._METADATA_TABLE.id == self._id
        )

        async with self.get_session(with_simple_commit=True) as session:
            total_result = await session.execute(total_stmt)
            total_row = total_result.one_or_none()

            # The dataset was dropped.
            if total_row is None:
                return DatasetItemsListPage(count=0, offset=offset, limit=limit or 0, total=0, desc=desc, items=[])

            total, first_item_id = total_row
            item_id_column = self._ITEM_TABLE.item_id
            order_by = item_id_column.desc() if desc else item_id_column.asc()
            page_end = self._last_page_end

            # A push shifts the positions in descending order, and so does an earlier item committed late in ascending
            # order. A purge and a push of as many items, by this or another client, change the first item ID, since an
            # ID isn't given again. So the page continues only while the number of items and the first item ID stay the
            # same.
            if (
                page_end is not None
                and page_end.desc == desc
                and page_end.offset == offset
                and page_end.total == total
                and page_end.first_item_id == first_item_id
            ):
                after_page_end = item_id_column < page_end.item_id if desc else item_id_column > page_end.item_id
                items_stmt = (
                    select(item_id_column, self._ITEM_TABLE.data)
                    .where(self._ITEM_TABLE.dataset_id == self._id, after_page_end)
                    .order_by(order_by)
                    .limit(limit)
                )
            else:
                # The offset skips entries of the index, and only the items of the page are read from the table.
                page_item_ids = (
                    select(item_id_column)
                    .where(self._ITEM_TABLE.dataset_id == self._id)
                    .order_by(order_by)
                    .offset(offset)
                    .limit(limit)
                    .subquery()
                )
                items_stmt = (
                    select(item_id_column, self._ITEM_TABLE.data)
                    .join(page_item_ids, item_id_column == page_item_ids.c.item_id)
                    .order_by(order_by)
                )

            items_result = await session.execute(items_stmt)
            rows = items_result.all()

            await self._add_buffer_record(session)

        if rows:
            self._last_page_end = _PageEnd(
                desc=desc,
                offset=offset + len(rows),
                item_id=rows[-1].item_id,
                total=total,
                first_item_id=first_item_id,
            )

        items = list[Mapping[str, JsonSerializable]]()
        for row in rows:
            if isinstance(row.data, dict):
                items.append(row.data)
            else:
                logger.warning('Dataset item %s in %s is not a dict, skipping', row.item_id, self._id)

        return DatasetItemsListPage(
            items=items,
            count=len(rows),
            desc=desc,
            limit=limit if limit is not None else max(total - offset, 0),
            offset=offset,
            total=total,
        )

    @override
    def _specific_update_metadata(
        self,
        delta_item_count: int | None = None,
        **_kwargs: dict[str, Any],
    ) -> dict[str, Any]:
        """Directly update the dataset metadata in the database.

        Args:
            session: The SQLAlchemy AsyncSession to use for the update.
            delta_item_count: If provided, add this value to the current item count.
        """
        values_to_set: dict[str, Any] = {}

        if delta_item_count:
            # Use database-level for atomic updates
            values_to_set['item_count'] = self._METADATA_TABLE.item_count + delta_item_count

        return values_to_set

    @override
    def _prepare_buffer_data(self, delta_item_count: int | None = None, **_kwargs: Any) -> dict[str, Any]:
        """Prepare dataset specific buffer data.

        Args:
            delta_item_count: If provided, add this value to the current item count.
        """
        buffer_data = {}
        if delta_item_count is not None:
            buffer_data['delta_item_count'] = delta_item_count

        return buffer_data

    @override
    async def _apply_buffer_updates(self, session: AsyncSession) -> tuple[int, int | None]:
        aggregation_stmt = select(
            sql_func.count().label('record_count'),
            sql_func.max(self._BUFFER_TABLE.id).label('max_id'),
            sql_func.max(self._BUFFER_TABLE.accessed_at).label('max_accessed_at'),
            sql_func.max(self._BUFFER_TABLE.modified_at).label('max_modified_at'),
            sql_func.sum(self._BUFFER_TABLE.delta_item_count).label('delta_item_count'),
        ).where(self._BUFFER_TABLE.storage_id == self._id)

        result = await session.execute(aggregation_stmt)
        row = result.one()

        await self._update_metadata(
            session,
            **_DatasetMetadataUpdateParams(
                accessed_at=row.max_accessed_at,
                modified_at=row.max_modified_at,
                delta_item_count=row.delta_item_count,
            ),
        )
        return row.record_count, row.max_id
