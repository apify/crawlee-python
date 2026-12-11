from __future__ import annotations

from abc import ABC, abstractmethod
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from logging import getLogger
from typing import TYPE_CHECKING, Any, ClassVar, Generic, TypedDict, TypeVar, cast, overload

from sqlalchemy import CursorResult, delete, select, text, update
from sqlalchemy import func as sql_func
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as lite_insert
from sqlalchemy.exc import OperationalError, SQLAlchemyError

from crawlee._utils.crypto import crypto_random_object_id
from crawlee.storage_backends._utils import TimestampThrottle

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from typing import NotRequired, Self

    from sqlalchemy import Insert
    from sqlalchemy.ext.asyncio import AsyncSession
    from sqlalchemy.orm import DeclarativeBase

    from crawlee.storage_backends.models import DatasetMetadata, KeyValueStoreMetadata, RequestQueueMetadata

    from ._db_models import (
        DatasetItemDb,
        DatasetMetadataBufferDb,
        DatasetMetadataDb,
        KeyValueStoreMetadataBufferDb,
        KeyValueStoreMetadataDb,
        KeyValueStoreRecordDb,
        RequestDb,
        RequestQueueMetadataBufferDb,
        RequestQueueMetadataDb,
    )
    from ._storage_backend import SqlStorageBackend


logger = getLogger(__name__)

TMetadataTable = TypeVar('TMetadataTable', bound='DatasetMetadataDb | KeyValueStoreMetadataDb | RequestQueueMetadataDb')
TBufferTable = TypeVar(
    'TBufferTable', bound='DatasetMetadataBufferDb | KeyValueStoreMetadataBufferDb | RequestQueueMetadataBufferDb'
)
TItemTable = TypeVar('TItemTable', bound='DatasetItemDb | KeyValueStoreRecordDb | RequestDb')


class MetadataUpdateParams(TypedDict, total=False):
    """Parameters for updating metadata."""

    accessed_at: NotRequired[datetime]
    modified_at: NotRequired[datetime]


class SqlBackendMixin(ABC, Generic[TMetadataTable, TBufferTable, TItemTable]):
    """Mixin class for SQL storage backends.

    This mixin provides common SQL operations and basic methods for SQL storage backends.
    """

    _DEFAULT_NAME: ClassVar[str]
    """Default name when none provided."""

    _METADATA_TABLE: type[TMetadataTable]
    """SQLAlchemy model for metadata."""

    _BUFFER_TABLE: type[TBufferTable]
    """SQLAlchemy model for metadata buffer."""

    _ITEM_TABLE: type[TItemTable]
    """SQLAlchemy model for items."""

    _STORAGE_TYPE: ClassVar[str]
    """Human-readable storage type for error messages."""

    _BLOCK_BUFFER_TIME = timedelta(seconds=1)
    """Time interval that blocks buffer reading to update metadata."""

    def __init__(self, *, id: str, storage_backend: SqlStorageBackend) -> None:
        self._id = id
        self._storage_backend = storage_backend

        self._timestamp_throttle = TimestampThrottle()
        """Spares the buffer records of timestamps alone that aren't due yet."""

    @classmethod
    async def _open(
        cls,
        *,
        id: str | None,
        name: str | None,
        internal_name: str,
        storage_backend: SqlStorageBackend,
        metadata_model: type[DatasetMetadata | KeyValueStoreMetadata | RequestQueueMetadata],
        session: AsyncSession,
        extra_metadata_fields: dict[str, Any],
    ) -> Self:
        """Open existing storage or create new one.

        Internal method used by _safely_open.

        Args:
            id: Storage ID to open (takes precedence over name).
            name: The name of the storage.
            internal_name: The database name for the storage based on name or alias.
            storage_backend: SQL storage backend instance.
            metadata_model: Pydantic model for metadata validation.
            session: Active database session.
            extra_metadata_fields: Storage-specific metadata fields.
        """
        orm_metadata: TMetadataTable | None = None
        if id:
            orm_metadata = await session.get(cls._METADATA_TABLE, id)
            if not orm_metadata:
                raise ValueError(f'{cls._STORAGE_TYPE} with ID "{id}" not found.')
        else:
            stmt = select(cls._METADATA_TABLE).where(cls._METADATA_TABLE.internal_name == internal_name)
            result = await session.execute(stmt)
            orm_metadata = result.scalar_one_or_none()

        if orm_metadata:
            backend = cls(id=orm_metadata.id, storage_backend=storage_backend)
            await backend._add_buffer_record(session)
            # Ensure any pending buffer updates are processed
            await backend._process_buffers()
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
            backend = cls(id=metadata.id, storage_backend=storage_backend)
            session.add(cls._METADATA_TABLE(**metadata.model_dump(), internal_name=internal_name))

        return backend

    @classmethod
    async def _safely_open(
        cls,
        *,
        id: str | None,
        name: str | None,
        alias: str | None = None,
        storage_backend: SqlStorageBackend,
        metadata_model: type[DatasetMetadata | KeyValueStoreMetadata | RequestQueueMetadata],
        extra_metadata_fields: dict[str, Any],
    ) -> Self:
        """Safely open storage with transaction handling.

        Args:
            id: Storage ID to open (takes precedence over name).
            name: The name of the storage for named (global scope) storages.
            alias: The alias of the storage for unnamed (run scope) storages.
            storage_backend: SQL storage backend instance.
            metadata_model: Pydantic model for metadata validation.
            extra_metadata_fields: Storage-specific metadata fields.
        """
        # Validate input parameters.
        specified_params = sum(1 for param in [id, name, alias] if param is not None)
        if specified_params > 1:
            raise ValueError('Only one of "id", "name", or "alias" can be specified, not multiple.')

        internal_name = name or alias or cls._DEFAULT_NAME

        async with storage_backend.create_session() as session:
            try:
                backend = await cls._open(
                    id=id,
                    name=name,
                    internal_name=internal_name,
                    storage_backend=storage_backend,
                    metadata_model=metadata_model,
                    session=session,
                    extra_metadata_fields=extra_metadata_fields,
                )
                await session.commit()
            except SQLAlchemyError:
                await session.rollback()

                stmt = select(cls._METADATA_TABLE).where(cls._METADATA_TABLE.internal_name == internal_name)
                result = await session.execute(stmt)
                orm_metadata = result.scalar_one_or_none()

                if not orm_metadata:
                    raise ValueError(f'{cls._STORAGE_TYPE} with Name "{internal_name}" not found.') from None

                backend = cls(id=orm_metadata.id, storage_backend=storage_backend)

        return backend

    @asynccontextmanager
    async def get_session(self, *, with_simple_commit: bool = False) -> AsyncGenerator[AsyncSession]:
        """Create a new SQLAlchemy session for this storage."""
        try:
            async with self._storage_backend.create_session() as session:
                # For operations where a final commit is mandatory and does not require specific processing conditions
                if with_simple_commit:
                    try:
                        yield session
                        await session.commit()
                    except SQLAlchemyError as e:
                        logger.warning('Error occurred during session transaction: %s', e)
                        await session.rollback()
                        raise
                else:
                    yield session
        except BaseException:
            # The timestamps of a failed or cancelled transaction never reach the database, so the next write, such as
            # a retry, writes them at once.
            self._timestamp_throttle.reset()
            raise

    def _build_insert_stmt_with_ignore(
        self, table_model: type[DeclarativeBase], insert_values: dict[str, Any] | list[dict[str, Any]]
    ) -> Insert:
        """Build an insert statement with ignore for the SQL dialect.

        Args:
            table_model: SQLAlchemy table model.
            insert_values: Single dict or list of dicts to insert.
        """
        if isinstance(insert_values, dict):
            insert_values = [insert_values]

        dialect = self._storage_backend.get_dialect_name()

        if dialect == 'postgresql':
            return pg_insert(table_model).values(insert_values).on_conflict_do_nothing()

        if dialect == 'sqlite':
            return lite_insert(table_model).values(insert_values).on_conflict_do_nothing()

        if dialect in {'mysql', 'mariadb'}:
            return mysql_insert(table_model).values(insert_values).prefix_with('IGNORE')

        raise NotImplementedError(f'Insert with ignore not supported for dialect: {dialect}')

    def _build_upsert_stmt(
        self,
        table_model: type[DeclarativeBase],
        insert_values: dict[str, Any] | list[dict[str, Any]],
        update_columns: list[str],
        conflict_cols: list[str] | None = None,
    ) -> Insert:
        """Build an upsert statement for the SQL dialect.

        Args:
            table_model: SQLAlchemy table model.
            insert_values: Single dict or list of dicts to upsert.
            update_columns: Column names to update on conflict.
            conflict_cols: Column names that define uniqueness (for PostgreSQL/SQLite).

        """
        if isinstance(insert_values, dict):
            insert_values = [insert_values]

        dialect = self._storage_backend.get_dialect_name()

        if dialect == 'postgresql':
            pg_stmt = pg_insert(table_model).values(insert_values)
            set_ = {col: getattr(pg_stmt.excluded, col) for col in update_columns}
            return pg_stmt.on_conflict_do_update(index_elements=conflict_cols, set_=set_)

        if dialect == 'sqlite':
            lite_stmt = lite_insert(table_model).values(insert_values)
            set_ = {col: getattr(lite_stmt.excluded, col) for col in update_columns}
            return lite_stmt.on_conflict_do_update(index_elements=conflict_cols, set_=set_)

        if dialect in {'mysql', 'mariadb'}:
            mysql_stmt = mysql_insert(table_model).values(insert_values)
            set_ = {col: getattr(mysql_stmt.inserted, col) for col in update_columns}
            return mysql_stmt.on_duplicate_key_update(**set_)

        raise NotImplementedError(f'Upsert not supported for dialect: {dialect}')

    async def _purge(self, metadata_kwargs: MetadataUpdateParams) -> None:
        """Drop all items in storage and update metadata.

        Args:
            metadata_kwargs: Arguments to pass to _update_metadata.
        """
        # Process buffers to ensure metadata is up to date before purging
        await self._process_buffers()

        stmt_records = delete(self._ITEM_TABLE).where(self._ITEM_TABLE.storage_id == self._id)
        async with self.get_session(with_simple_commit=True) as session:
            await session.execute(stmt_records)
            await self._update_metadata(session, **metadata_kwargs)

    async def _drop(self) -> None:
        """Delete this storage and all its data.

        This operation is irreversible. Uses CASCADE deletion to remove all related items.
        """
        stmt = delete(self._METADATA_TABLE).where(self._METADATA_TABLE.id == self._id)
        # Delete the buffer records with a separate query, since tables don't link via foreign key.
        buffer_stmt = delete(self._BUFFER_TABLE).where(self._BUFFER_TABLE.storage_id == self._id)

        async with self.get_session(with_simple_commit=True) as session:
            if self._storage_backend.get_dialect_name() == 'sqlite':
                # foreign_keys=ON is set at the connection level. Required for cascade deletion.
                await session.execute(text('PRAGMA foreign_keys=ON'))
            await session.execute(stmt)
            await session.execute(buffer_stmt)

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
        # Process any pending buffer updates first
        await self._process_buffers()

        async with self.get_session() as session:
            orm_metadata = await session.get(self._METADATA_TABLE, self._id)
            if not orm_metadata:
                raise ValueError(f'{self._STORAGE_TYPE} with ID "{self._id}" not found.')

            return metadata_model.model_validate(orm_metadata)

    @abstractmethod
    def _specific_update_metadata(self, **kwargs: Any) -> dict[str, Any]:
        """Prepare storage-specific metadata updates.

        Must be implemented by concrete classes.

        Args:
            **kwargs: Storage-specific update parameters.
        """

    @abstractmethod
    def _prepare_buffer_data(self, **kwargs: Any) -> dict[str, Any]:
        """Prepare storage-specific buffer data. Must be implemented by concrete classes."""

    @abstractmethod
    async def _apply_buffer_updates(self, session: AsyncSession, max_buffer_id: int) -> None:
        """Apply aggregated buffer updates to metadata. Must be implemented by concrete classes.

        Args:
            session: Active database session.
            max_buffer_id: Maximum buffer record ID to process.
        """

    async def _update_metadata(
        self,
        session: AsyncSession,
        *,
        accessed_at: datetime | None = None,
        modified_at: datetime | None = None,
        **kwargs: Any,
    ) -> None:
        """Directly update storage metadata combining common and specific fields.

        Args:
            session: Active database session.
            accessed_at: Datetime to set as accessed_at timestamp.
            modified_at: Datetime to set as modified_at timestamp.
            **kwargs: Additional arguments for _specific_update_metadata.
        """
        values_to_set: dict[str, Any] = {}

        if accessed_at is not None:
            values_to_set['accessed_at'] = accessed_at

        if modified_at is not None:
            values_to_set['modified_at'] = modified_at

        values_to_set.update(self._specific_update_metadata(**kwargs))

        if values_to_set:
            if (stmt := values_to_set.pop('custom_stmt', None)) is None:
                stmt = update(self._METADATA_TABLE).where(self._METADATA_TABLE.id == self._id)

            stmt = stmt.values(**values_to_set)
            await session.execute(stmt)

    async def _add_buffer_record(
        self,
        session: AsyncSession,
        *,
        update_modified_at: bool = False,
        **kwargs: Any,
    ) -> None:
        """Add a record to the buffer table and update metadata.

        A record that would carry only timestamps that aren't due yet isn't added.

        Args:
            session: Active database session.
            update_modified_at: Whether to update modified_at timestamp when it's due.
            **kwargs: Additional arguments for _prepare_buffer_data.
        """
        now = datetime.now(UTC)
        buffer_data = self._prepare_buffer_data(**kwargs)

        update_accessed_at, update_modified_at = self._timestamp_throttle.to_write(
            now, modified=update_modified_at, with_other_changes=bool(buffer_data)
        )
        if not update_accessed_at:
            return

        values_to_set = {
            'storage_id': self._id,
            'accessed_at': now,  # All entries in the buffer require updating `accessed_at`
            'modified_at': now if update_modified_at else None,
        }
        values_to_set.update(buffer_data)

        session.add(self._BUFFER_TABLE(**values_to_set))

    async def _try_acquire_buffer_lock(self, session: AsyncSession) -> bool:
        """Try to acquire buffer processing lock for a short period.

        Args:
            session: Active database session.

        Returns:
            True if lock was acquired, False if already locked by another process.
        """
        capture_error_code = 1020  # MariaDB error code for "Record has changed since last read"
        now = datetime.now(UTC)
        lock_until = now + self._BLOCK_BUFFER_TIME
        dialect = self._storage_backend.get_dialect_name()

        if dialect in {'postgresql', 'mysql', 'mariadb'}:
            select_stmt = (
                select(self._METADATA_TABLE)
                .where(
                    self._METADATA_TABLE.id == self._id,
                    (self._METADATA_TABLE.buffer_locked_until.is_(None))
                    | (self._METADATA_TABLE.buffer_locked_until < now),
                    select(self._BUFFER_TABLE.id).where(self._BUFFER_TABLE.storage_id == self._id).exists(),
                )
                .with_for_update(skip_locked=True)
            )

            try:
                result = await session.execute(select_stmt)
            except OperationalError as e:
                # MariaDB raises error 1020 ("Record has changed since last read") instead of
                # silently skipping locked rows like MySQL/PostgreSQL. Treat it as lock not acquired.
                error_code = getattr(e.orig, 'args', [None])[0]
                if error_code == capture_error_code:
                    return False
                raise

            metadata_row = result.scalar_one_or_none()

            if metadata_row is None:
                # Either conditions not met OR row is locked by another process
                return False

        # Acquire lock only if not currently locked or lock has expired
        update_stmt = (
            update(self._METADATA_TABLE)
            .where(
                self._METADATA_TABLE.id == self._id,
                (self._METADATA_TABLE.buffer_locked_until.is_(None)) | (self._METADATA_TABLE.buffer_locked_until < now),
                select(self._BUFFER_TABLE.id).where(self._BUFFER_TABLE.storage_id == self._id).exists(),
            )
            .values(buffer_locked_until=lock_until)
        )

        result = await session.execute(update_stmt)
        result = cast('CursorResult', result) if not isinstance(result, CursorResult) else result

        if result.rowcount > 0:
            await session.flush()
            return True

        return False

    async def _release_buffer_lock(self, session: AsyncSession) -> None:
        """Release buffer processing lock by setting buffer_locked_until to NULL.

        Args:
            session: Active database session.
        """
        stmt = update(self._METADATA_TABLE).where(self._METADATA_TABLE.id == self._id).values(buffer_locked_until=None)

        await session.execute(stmt)

    async def _has_pending_buffer_updates(self, session: AsyncSession) -> bool:
        """Check if there are pending buffer updates not yet applied to metadata.

        Returns False only when buffer_locked_until is NULL (metadata is consistent).

        Returns:
            True if metadata might be inconsistent due to pending buffer updates.
        """
        result = await session.execute(
            select(self._METADATA_TABLE.buffer_locked_until).where(self._METADATA_TABLE.id == self._id)
        )

        locked_until = result.scalar()

        # Any non-NULL value means there are pending updates
        return locked_until is not None

    async def _process_buffers(self) -> None:
        """Process pending buffer updates and apply them to metadata."""
        async with self.get_session(with_simple_commit=True) as session:
            # Try to acquire buffer processing lock
            if not await self._try_acquire_buffer_lock(session):
                # Another process is currently processing buffers or lock acquisition failed
                return

            # Get the maximum buffer ID at this moment
            # This creates a consistent snapshot - records added during processing won't be included
            max_buffer_id_stmt = select(sql_func.max(self._BUFFER_TABLE.id)).where(
                self._BUFFER_TABLE.storage_id == self._id
            )

            result = await session.execute(max_buffer_id_stmt)
            max_buffer_id = result.scalar()

            if max_buffer_id is None:
                # No buffer records to process. Release the lock and exit.
                await self._release_buffer_lock(session)
                return

            # Apply aggregated buffer updates to metadata using only records <= max_buffer_id
            # This method is implemented by concrete storage classes
            await self._apply_buffer_updates(session, max_buffer_id=max_buffer_id)

            # Clean up only the processed buffer records (those <= max_buffer_id)
            delete_stmt = delete(self._BUFFER_TABLE).where(
                self._BUFFER_TABLE.storage_id == self._id, self._BUFFER_TABLE.id <= max_buffer_id
            )

            await session.execute(delete_stmt)

            # Release the lock after successful processing
            await self._release_buffer_lock(session)
