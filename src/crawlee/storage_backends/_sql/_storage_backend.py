from __future__ import annotations

import asyncio
import warnings
from contextlib import asynccontextmanager, suppress
from datetime import timedelta
from logging import getLogger
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar
from weakref import WeakSet

from sqlalchemy import event, func
from sqlalchemy.exc import IntegrityError, NotSupportedError, OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.sql import insert, select
from typing_extensions import override

from crawlee._utils.docs import docs_group
from crawlee.configuration import Configuration
from crawlee.storage_backends._base import StorageBackend

from ._dataset_backend import SqlDatasetBackend
from ._db_models import Base, VersionDb
from ._key_value_store_backend import SqlKeyValueStoreBackend
from ._request_queue_backend import SqlRequestQueueBackend

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Hashable
    from types import TracebackType

    from sqlalchemy.engine.interfaces import DBAPIConnection
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession
    from sqlalchemy.pool import ConnectionPoolEntry


logger = getLogger(__name__)


@docs_group('Storage backends')
class SqlStorageBackend(StorageBackend):
    """SQL implementation of the storage backend.

    This storage backend provides access to datasets, key-value stores, and request queues that persist data
    to a SQL database using SQLAlchemy 2+. Each storage type uses two tables: one for metadata and one for
    records.

    The backend accepts either a database connection string or a pre-configured AsyncEngine. If neither is
    provided, it creates a default SQLite database 'crawlee.db' in the storage directory.

    Database schema is automatically created during initialization. SQLite databases receive performance
    optimizations including WAL mode and increased cache size.

    Warning:
        This is an experimental feature. The behavior and interface may change in future versions.
    """

    closes_storages = True

    _DEFAULT_DB_NAME = 'crawlee.db'
    """Default database name if not specified in connection string."""

    _SUPPORTED_DIALECTS: ClassVar[set[str]] = {'sqlite', 'postgresql', 'mysql', 'mariadb'}

    _CREATE_TABLES_LOCK_PREFIX = 'crawlee_create_tables:'
    """Name of the lock that a client holds while it creates the tables, followed by a hash of the database name on
    MySQL and MariaDB.
    """

    _CREATE_TABLES_LOCK_TIMEOUT = timedelta(minutes=1)
    """How long a client on MySQL or MariaDB waits for another one to create the tables."""

    def __init__(
        self,
        *,
        connection_string: str | None = None,
        engine: AsyncEngine | None = None,
    ) -> None:
        """Initialize the SQL storage backend.

        Args:
            connection_string: Database connection string (e.g., "sqlite+aiosqlite:///crawlee.db").
                If not provided, defaults to SQLite database in the storage directory.
            engine: Pre-configured AsyncEngine instance. The backend doesn't dispose it.
        """
        if engine is not None and connection_string is not None:
            raise ValueError('Either connection_string or engine must be provided, not both.')

        self._connection_string = connection_string
        self._engine = engine
        self._owns_engine = engine is None
        self._initialized = False
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None
        self.session_maker: async_sessionmaker[AsyncSession] | None = None

        self._listeners_registered = False
        self._dialect_name: str | None = None
        self._rq_backends: WeakSet[SqlRequestQueueBackend] = WeakSet()

        # Call the notification only once
        warnings.warn(
            'The SqlStorageBackend is experimental and may change or be removed in future releases.',
            category=UserWarning,
            stacklevel=2,
        )

    async def __aenter__(self) -> SqlStorageBackend:
        """Async context manager entry."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        """Async context manager exit."""
        await self.close()

    @property
    def engine(self) -> AsyncEngine:
        """Get the SQLAlchemy AsyncEngine instance.

        Raises:
            RuntimeError: If the storage backend is closed.
        """
        self._raise_if_closed()

        if self._engine is None:
            raise ValueError('Engine is not initialized. Call initialize() before accessing the engine.')
        return self._engine

    def get_dialect_name(self) -> str | None:
        """Get the database dialect name."""
        return self._dialect_name

    async def initialize(self, configuration: Configuration) -> None:
        """Initialize the database schema.

        This method creates all necessary tables if they don't exist.
        Should be called before using the storage backend.

        Raises:
            RuntimeError: If the storage backend is closed.
        """
        self._raise_if_closed()

        if not self._initialized:
            engine = self._get_or_create_engine(configuration)

            self._dialect_name = engine.dialect.name

            async with self._lock_table_creation(engine) as conn:
                if self._dialect_name not in self._SUPPORTED_DIALECTS:
                    raise ValueError(
                        f'Unsupported database dialect: {self._dialect_name}. Supported: '
                        f'{", ".join(self._SUPPORTED_DIALECTS)}. Consider using a different database.',
                    )

                # Create tables if they don't exist.
                # Rollback the transaction when an exception occurs.
                # This is likely an attempt to create a database from several parallel processes.
                try:
                    await conn.run_sync(Base.metadata.create_all, checkfirst=True)

                    from crawlee import __version__  # Noqa: PLC0415

                    db_version = (await conn.execute(select(VersionDb))).scalar_one_or_none()

                    # Raise an error if the new version creates breaking changes in the database schema.
                    if db_version and db_version != __version__:
                        warnings.warn(
                            f'Database version {db_version} does not match library version {__version__}. '
                            'This may lead to unexpected behavior. Drop the db if you want to make sure that '
                            'everything will work fine.',
                            category=UserWarning,
                            stacklevel=2,
                        )
                    elif not db_version:
                        await conn.execute(insert(VersionDb).values(version=__version__))

                except (IntegrityError, OperationalError):
                    await conn.rollback()

            self._initialized = True

    @asynccontextmanager
    async def _lock_table_creation(self, engine: AsyncEngine) -> AsyncGenerator[AsyncConnection]:
        """Begin the transaction that creates the tables, holding a lock on PostgreSQL, MySQL and MariaDB until it ends.

        Without the lock, another client can create a table after this client checked for it. On PostgreSQL the
        `CREATE TABLE` then fails, and on MySQL and MariaDB, where every `CREATE TABLE` commits on its own, the client
        could go on before all the tables exist. A client on MySQL or MariaDB that doesn't get the lock in time, or
        whose server refuses it, creates the tables without it.
        """
        if self._dialect_name == 'postgresql':
            # PostgreSQL keeps advisory locks per database.
            lock_key = func.hashtext(self._CREATE_TABLES_LOCK_PREFIX)

            async with engine.begin() as conn:
                await conn.execute(select(func.pg_advisory_xact_lock(lock_key)))
                yield conn
            return

        if self._dialect_name not in {'mysql', 'mariadb'}:
            async with engine.begin() as conn:
                yield conn
            return

        # A hash of the database name keeps the lock per database and its name within the 64 characters MySQL allows.
        lock_name = func.concat(self._CREATE_TABLES_LOCK_PREFIX, func.md5(func.database()))
        timeout = int(self._CREATE_TABLES_LOCK_TIMEOUT.total_seconds())

        async with engine.connect() as conn:
            try:
                async with conn.begin():
                    # Galera clusters of some MariaDB versions refuse `GET_LOCK`.
                    with suppress(NotSupportedError):
                        await conn.execute(select(func.get_lock(lock_name, timeout)))
                    yield conn
            finally:
                # The lock belongs to the database session, so the connection is closed instead of going back to the
                # pool with the lock held.
                await conn.invalidate()

    @override
    async def close(self) -> None:
        """Close the database connection pool, unless the engine was passed in.

        Key-value stores opened with the storage backend save their autosaved values first. Then requests that the RQ
        backends prefetched but did not hand out are unlocked, so that other clients can fetch them right away. Further
        calls wait for the first one, and cancelling a call doesn't stop the closing. The storage backend and the
        storages can't be used afterwards.
        """
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close())
            await asyncio.shield(self._close_task)
        elif not self._close_task.done():
            # Only the first call raises the errors of the closing.
            await asyncio.wait([self._close_task])

    async def _close(self) -> None:
        # Taken before the close callbacks, which remove the storages from the cache and with them the last references
        # to backends that nothing else uses.
        rq_backends = list(self._rq_backends)

        try:
            await super().close()

            for rq_backend in rq_backends:
                await rq_backend._release_pending_fetch_cache()  # noqa: SLF001
        finally:
            self._closed = True
            self.session_maker = None

            if self._engine is not None and self._owns_engine:
                if self._listeners_registered:
                    event.remove(self._engine.sync_engine, 'connect', self._on_connect)
                    self._listeners_registered = False

                await self._engine.dispose()
            self._engine = None

    def create_session(self) -> AsyncSession:
        """Create a new database session.

        Returns:
            A new AsyncSession instance.

        Raises:
            RuntimeError: If the storage backend is closed.
        """
        self._raise_if_closed()

        if self.session_maker is None:
            self.session_maker = async_sessionmaker(self._engine, expire_on_commit=False, autoflush=False)
        return self.session_maker()

    @override
    def get_storage_backend_cache_key(self, configuration: Configuration) -> Hashable:
        # Storages stop working when their backend closes, so a different backend instance must not get them.
        return super().get_storage_backend_cache_key(configuration), id(self)

    @override
    async def create_dataset_backend(
        self,
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
        configuration: Configuration | None = None,
    ) -> SqlDatasetBackend:
        self._raise_if_closing()
        configuration = configuration or Configuration.get_global_configuration()
        await self.initialize(configuration)

        backend = await SqlDatasetBackend.open(
            id=id,
            name=name,
            alias=alias,
            storage_backend=self,
        )

        await self._purge_if_needed(backend, configuration)
        return backend

    @override
    async def create_kvs_backend(
        self,
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
        configuration: Configuration | None = None,
    ) -> SqlKeyValueStoreBackend:
        self._raise_if_closing()
        configuration = configuration or Configuration.get_global_configuration()
        await self.initialize(configuration)

        backend = await SqlKeyValueStoreBackend.open(
            id=id,
            name=name,
            alias=alias,
            storage_backend=self,
        )

        await self._purge_if_needed(backend, configuration)
        return backend

    @override
    async def create_rq_backend(
        self,
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
        configuration: Configuration | None = None,
    ) -> SqlRequestQueueBackend:
        self._raise_if_closing()
        configuration = configuration or Configuration.get_global_configuration()
        await self.initialize(configuration)

        backend = await SqlRequestQueueBackend.open(
            id=id,
            name=name,
            alias=alias,
            storage_backend=self,
        )
        self._rq_backends.add(backend)

        await self._purge_if_needed(backend, configuration)
        return backend

    def _raise_if_closed(self) -> None:
        # Without this check, `initialize()` would create a new engine that nobody disposes.
        if self._closed:
            raise RuntimeError(f'The {self.__class__.__name__} is closed.')

    def _get_or_create_engine(self, configuration: Configuration) -> AsyncEngine:
        """Get or create the database engine based on configuration."""
        if self._engine is not None:
            return self._engine

        if self._connection_string is not None:
            connection_string = self._connection_string
        else:
            # Create SQLite database in the storage directory
            storage_dir = Path(configuration.storage_dir)
            if not storage_dir.exists():
                storage_dir.mkdir(parents=True, exist_ok=True)

            db_path = storage_dir / self._DEFAULT_DB_NAME

            # Create connection string with path to default database
            connection_string = f'sqlite+aiosqlite:///{db_path}'

        if not any(connection_string.startswith(dialect) for dialect in self._SUPPORTED_DIALECTS):
            raise ValueError(
                f'Unsupported database. Supported: {", ".join(self._SUPPORTED_DIALECTS)}. Consider using a different '
                'database.'
            )

        kwargs: dict[str, Any] = {}
        if connection_string.startswith(('mysql', 'mariadb')):
            connect_args: dict[str, Any] = {'connect_timeout': 30}
            # MySQL/MariaDB require READ COMMITTED isolation level for correct behavior in concurrent environments
            # without deadlocks.
            kwargs['isolation_level'] = 'READ COMMITTED'
        else:
            connect_args = {'timeout': 30}

        self._engine = create_async_engine(
            connection_string,
            future=True,
            pool_size=5,
            max_overflow=10,
            pool_timeout=60,
            pool_recycle=600,
            pool_pre_ping=True,
            echo=False,
            connect_args=connect_args,
            **kwargs,
        )

        event.listen(self._engine.sync_engine, 'connect', self._on_connect)
        self._listeners_registered = True

        return self._engine

    def _on_connect(self, dbapi_conn: DBAPIConnection, _connection_record: ConnectionPoolEntry) -> None:
        """Event listener for new database connections to set pragmas."""
        if self._dialect_name == 'sqlite':
            cursor = dbapi_conn.cursor()
            cursor.execute('PRAGMA journal_mode=WAL')  # Better concurrency
            cursor.execute('PRAGMA synchronous=NORMAL')  # Balanced safety/speed
            cursor.execute('PRAGMA cache_size=100000')  # 100MB cache
            cursor.execute('PRAGMA temp_store=MEMORY')  # Memory temp storage
            cursor.execute('PRAGMA mmap_size=268435456')  # 256MB memory mapping
            cursor.execute('PRAGMA foreign_keys=ON')  # Enforce constraints
            cursor.execute('PRAGMA busy_timeout=30000')  # 30s busy timeout
            cursor.close()
