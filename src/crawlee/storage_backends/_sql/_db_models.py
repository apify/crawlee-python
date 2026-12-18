from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import JSON, BigInteger, Boolean, ForeignKey, Index, Integer, LargeBinary, String, Text, text
from sqlalchemy.dialects.mysql import DATETIME, LONGBLOB, LONGTEXT, VARCHAR
from sqlalchemy.dialects.mysql.base import MySQLDialect
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship, synonym
from sqlalchemy.types import DateTime, TypeDecorator
from typing_extensions import override

from crawlee._utils.ids import MAX_KEY_LENGTH

if TYPE_CHECKING:
    from sqlalchemy.engine import Dialect
    from sqlalchemy.types import TypeEngine


class AwareDateTime(TypeDecorator):
    """Custom SQLAlchemy type for timezone-aware datetime handling.

    Ensures all datetime values are timezone-aware by adding UTC timezone to
    naive datetime values from databases that don't store timezone information.
    """

    impl = DateTime(timezone=True)
    cache_ok = True

    @override
    def load_dialect_impl(self, dialect: Dialect) -> TypeEngine[datetime]:
        """Keep microseconds on MySQL and MariaDB, whose `DATETIME` keeps whole seconds by default."""
        if dialect.name in {'mysql', 'mariadb'}:
            return dialect.type_descriptor(DATETIME(fsp=6))
        return super().load_dialect_impl(dialect)

    @override
    def process_result_value(self, value: datetime | None, dialect: Dialect) -> datetime | None:
        """Add UTC timezone to naive datetime values."""
        if value is not None and value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value


class JsonField(TypeDecorator):
    """Uses JSONB for PostgreSQL and JSON for other databases."""

    impl = JSON
    cache_ok = True

    def load_dialect_impl(self, dialect: Dialect) -> TypeEngine[JSON | JSONB]:
        """Load the appropriate dialect implementation for the JSON type."""
        if dialect.name == 'postgresql':
            return dialect.type_descriptor(JSONB())
        return dialect.type_descriptor(JSON())


class CodePointString(TypeDecorator):
    """String type that compares and orders by code point, the same as Python, on every database.

    MySQL and MariaDB ignore the case by default, and PostgreSQL follows the collation of the database.
    """

    impl = String
    cache_ok = True

    @override
    def load_dialect_impl(self, dialect: Dialect) -> TypeEngine[str]:
        """Load the string type with the binary collation of the database."""
        if dialect.name == 'postgresql':
            return dialect.type_descriptor(String(self.length, collation='C'))
        if isinstance(dialect, MySQLDialect):
            # `utf8mb4_bin` ignores trailing spaces, and the servers name the collation that counts them differently.
            collation = 'utf8mb4_nopad_bin' if dialect.is_mariadb else 'utf8mb4_0900_bin'
            return dialect.type_descriptor(VARCHAR(self.length, charset='utf8mb4', collation=collation))
        return super().load_dialect_impl(dialect)


_GROWING_ID = BigInteger().with_variant(Integer, 'sqlite')
"""A 64-bit type for IDs that only grow. SQLite auto-increments only an `INTEGER` primary key, which is 64-bit there."""


class Base(DeclarativeBase):
    """Base class for all database models for correct type annotations."""


class StorageMetadataDb:
    """Base database model for storage metadata."""

    internal_name: Mapped[str] = mapped_column(CodePointString(255), nullable=False, index=True, unique=True)
    """Internal unique name for a storage instance based on a name or alias."""

    name: Mapped[str | None] = mapped_column(CodePointString(255), nullable=True, unique=True)
    """Human-readable name. None becomes 'default' in database to enforce uniqueness."""

    accessed_at: Mapped[datetime] = mapped_column(AwareDateTime, nullable=False)
    """Last access datetime for usage tracking."""

    created_at: Mapped[datetime] = mapped_column(AwareDateTime, nullable=False)
    """Creation datetime."""

    modified_at: Mapped[datetime] = mapped_column(AwareDateTime, nullable=False)
    """Last modification datetime."""


class DatasetMetadataDb(StorageMetadataDb, Base):
    """Metadata table for datasets."""

    __tablename__ = 'datasets'

    dataset_id: Mapped[str] = mapped_column(String(20), nullable=False, primary_key=True)
    """Unique identifier for the dataset."""

    item_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    """Number of items in the dataset."""

    # Relationship to dataset items with cascade deletion
    items: Mapped[list[DatasetItemDb]] = relationship(
        back_populates='dataset', cascade='all, delete-orphan', lazy='raise', passive_deletes=True
    )

    id = synonym('dataset_id')
    """Alias for dataset_id to match Pydantic expectations."""


class RequestQueueMetadataDb(StorageMetadataDb, Base):
    """Metadata table for request queues."""

    __tablename__ = 'request_queues'

    request_queue_id: Mapped[str] = mapped_column(String(20), nullable=False, primary_key=True)
    """Unique identifier for the request queue."""

    handled_request_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    """Number of requests processed."""

    pending_request_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    """Number of requests waiting to be processed."""

    total_request_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    """Total number of requests ever added to this queue."""

    # Relationship to queue requests with cascade deletion
    requests: Mapped[list[RequestDb]] = relationship(
        back_populates='queue', cascade='all, delete-orphan', lazy='raise', passive_deletes=True
    )
    # Relationship to queue state
    state: Mapped[RequestQueueStateDb] = relationship(
        back_populates='queue', cascade='all, delete-orphan', lazy='raise', passive_deletes=True
    )

    id = synonym('request_queue_id')
    """Alias for request_queue_id to match Pydantic expectations."""


class KeyValueStoreMetadataDb(StorageMetadataDb, Base):
    """Metadata table for key-value stores."""

    __tablename__ = 'key_value_stores'

    key_value_store_id: Mapped[str] = mapped_column(String(20), nullable=False, primary_key=True)
    """Unique identifier for the key-value store."""

    # Relationship to store records with cascade deletion
    records: Mapped[list[KeyValueStoreRecordDb]] = relationship(
        back_populates='kvs', cascade='all, delete-orphan', lazy='raise', passive_deletes=True
    )

    id = synonym('key_value_store_id')
    """Alias for key_value_store_id to match Pydantic expectations."""


class KeyValueStoreRecordDb(Base):
    """Records table for key-value stores."""

    __tablename__ = 'key_value_store_records'

    key_value_store_id: Mapped[str] = mapped_column(
        String(20),
        ForeignKey('key_value_stores.key_value_store_id', ondelete='CASCADE'),
        primary_key=True,
        index=True,
        nullable=False,
    )
    """Foreign key to metadata key-value store record."""

    key: Mapped[str] = mapped_column(CodePointString(MAX_KEY_LENGTH), primary_key=True)
    """The key part of the key-value pair."""

    value: Mapped[bytes] = mapped_column(LargeBinary().with_variant(LONGBLOB(), 'mysql', 'mariadb'), nullable=False)
    """Value stored as binary data to support any content type."""

    content_type: Mapped[str] = mapped_column(String(255), nullable=False)
    """MIME type for proper value deserialization."""

    size: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    """Size of stored value in bytes."""

    # Relationship back to parent store
    kvs: Mapped[KeyValueStoreMetadataDb] = relationship(back_populates='records')

    storage_id = synonym('key_value_store_id')
    """Alias for key_value_store_id to match SqlBackendMixin expectations."""


class DatasetItemDb(Base):
    """Items table for datasets."""

    __tablename__ = 'dataset_records'
    __table_args__ = (Index('idx_dataset_item_order', 'dataset_id', 'item_id'), {'sqlite_autoincrement': True})

    item_id: Mapped[int] = mapped_column(_GROWING_ID, primary_key=True)
    """Auto-increment primary key preserving insertion order. An ID isn't given to a new item again."""

    dataset_id: Mapped[str] = mapped_column(
        String(20),
        ForeignKey('datasets.dataset_id', ondelete='CASCADE'),
    )
    """Foreign key to metadata dataset record."""

    data: Mapped[dict[str, Any]] = mapped_column(JsonField, nullable=False)
    """JSON serializable item data."""

    # Relationship back to parent dataset
    dataset: Mapped[DatasetMetadataDb] = relationship(back_populates='items')

    storage_id = synonym('dataset_id')
    """Alias for dataset_id to match SqlBackendMixin expectations."""


class RequestDb(Base):
    """Requests table for request queues."""

    __tablename__ = 'request_queue_records'
    __table_args__ = (
        Index(
            'idx_fetch_available',
            'request_queue_id',
            'is_handled',
            'sequence_number',
            postgresql_where=text('is_handled = false'),
        ),
        Index(
            'idx_count_aggregate',
            'request_queue_id',
            'is_handled',
        ),
    )

    request_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    """Unique identifier for the request representing the unique_key."""

    request_queue_id: Mapped[str] = mapped_column(
        String(20), ForeignKey('request_queues.request_queue_id', ondelete='CASCADE'), primary_key=True
    )
    """Foreign key to metadata request queue record."""

    data: Mapped[str] = mapped_column(Text().with_variant(LONGTEXT(), 'mysql', 'mariadb'), nullable=False)
    """JSON-serialized Request object."""

    sequence_number: Mapped[int] = mapped_column(Integer, nullable=False)
    """Ordering sequence: negative for forefront, positive for regular."""

    is_handled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    """Processing status flag."""

    time_blocked_until: Mapped[datetime | None] = mapped_column(AwareDateTime, nullable=True)
    """Timestamp until which this request is considered blocked for processing by other clients."""

    client_key: Mapped[str | None] = mapped_column(String(32), nullable=True)
    """Identifier of the client that has currently locked this request for processing."""

    # Relationship back to metadata table
    queue: Mapped[RequestQueueMetadataDb] = relationship(back_populates='requests')

    storage_id = synonym('request_queue_id')
    """Alias for request_queue_id to match SqlBackendMixin expectations."""


class RequestQueueStateDb(Base):
    """State table for request queues."""

    __tablename__ = 'request_queue_state'

    request_queue_id: Mapped[str] = mapped_column(
        String(20), ForeignKey('request_queues.request_queue_id', ondelete='CASCADE'), primary_key=True
    )
    """Foreign key to metadata request queue record."""

    sequence_counter: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    """Counter for regular request ordering (positive)."""

    forefront_sequence_counter: Mapped[int] = mapped_column(Integer, nullable=False, default=-1)
    """Counter for forefront request ordering (negative)."""

    # Relationship back to metadata table
    queue: Mapped[RequestQueueMetadataDb] = relationship(back_populates='state')


class VersionDb(Base):
    """Table for storing the database schema version."""

    __tablename__ = 'version'

    version: Mapped[str] = mapped_column(String(10), nullable=False, primary_key=True)


class MetadataBufferDb:
    """Base model for metadata update buffer tables."""

    id: Mapped[int] = mapped_column(_GROWING_ID, primary_key=True, autoincrement=True)
    """Auto-increment primary key for ordering."""

    # Timestamp fields - use max value when aggregating
    accessed_at: Mapped[datetime] = mapped_column(AwareDateTime, nullable=False)
    """New accessed_at timestamp, if being updated."""

    modified_at: Mapped[datetime | None] = mapped_column(AwareDateTime, nullable=True)
    """New modified_at timestamp, if being updated."""


class KeyValueStoreMetadataBufferDb(MetadataBufferDb, Base):
    """Buffer table for deferred key-value store metadata updates to reduce concurrent access issues."""

    __tablename__ = 'key_value_store_metadata_buffer'

    # Don't use foreign key constraint to avoid DB locks on high concurrency.
    key_value_store_id: Mapped[str] = mapped_column(String(20), nullable=False, index=True)
    """ID of the key-value store being updated."""

    storage_id = synonym('key_value_store_id')
    """Alias for key_value_store_id to match SqlBackendMixin expectations."""


class DatasetMetadataBufferDb(MetadataBufferDb, Base):
    """Buffer table for deferred dataset metadata updates to reduce concurrent access issues."""

    __tablename__ = 'dataset_metadata_buffer'

    # Don't use foreign key constraint to avoid DB locks on high concurrency.
    dataset_id: Mapped[str] = mapped_column(String(20), nullable=False, index=True)
    """ID of the dataset being updated."""

    # Counter deltas - use SUM when aggregating.
    delta_item_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    """Delta for dataset item_count."""

    storage_id = synonym('dataset_id')
    """Alias for dataset_id to match SqlBackendMixin expectations."""


class RequestQueueMetadataBufferDb(MetadataBufferDb, Base):
    """Buffer table for deferred request queue metadata updates to reduce concurrent access issues."""

    __tablename__ = 'request_queue_metadata_buffer'

    # Don't use foreign key constraint to avoid DB locks on high concurrency.
    request_queue_id: Mapped[str] = mapped_column(String(20), nullable=False, index=True)
    """ID of the request queue being updated."""

    # Counter deltas - use SUM when aggregating.
    delta_handled_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    """Delta for handled_request_count."""

    delta_pending_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    """Delta for pending_request_count."""

    delta_total_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    """Delta for total_request_count."""

    need_recalc: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    """Flag indicating that counters need recalculation from actual data."""

    storage_id = synonym('request_queue_id')
    """Alias for request_queue_id to match SqlBackendMixin expectations."""
