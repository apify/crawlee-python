from __future__ import annotations

import asyncio
import sys
from contextlib import nullcontext
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
from sqlalchemy import text
from sqlalchemy.exc import NotSupportedError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from crawlee import __version__
from crawlee.configuration import Configuration
from crawlee.storage_backends import SqlStorageBackend
from crawlee.storages import Dataset
from tests._utils import poll_until_condition

if TYPE_CHECKING:
    from pathlib import Path


async def test_sqlite_wal_mode_with_default_connection(tmp_path: Path) -> None:
    """Test that WAL mode is applied for the default SQLite connection."""
    configuration = Configuration(storage_dir=str(tmp_path))

    async with SqlStorageBackend() as storage_backend:
        await storage_backend.initialize(configuration)

        async with storage_backend.engine.begin() as conn:
            result = await conn.execute(text('PRAGMA journal_mode'))
            assert result.scalar() == 'wal'


async def test_sqlite_wal_mode_with_connection_string(tmp_path: Path) -> None:
    """Test that WAL mode is applied when using a custom SQLite connection string."""
    db_path = tmp_path / 'test.db'
    configuration = Configuration(storage_dir=str(tmp_path))

    async with SqlStorageBackend(connection_string=f'sqlite+aiosqlite:///{db_path}') as storage_backend:
        await storage_backend.initialize(configuration)

        async with storage_backend.engine.begin() as conn:
            result = await conn.execute(text('PRAGMA journal_mode'))
            assert result.scalar() == 'wal'


async def test_sqlite_wal_mode_not_applied_with_custom_engine(tmp_path: Path) -> None:
    """Test that WAL mode is not applied when using a user-provided engine."""
    db_path = tmp_path / 'test.db'
    configuration = Configuration(storage_dir=str(tmp_path))
    engine = create_async_engine(f'sqlite+aiosqlite:///{db_path}', future=True)

    async with SqlStorageBackend(engine=engine) as storage_backend:
        await storage_backend.initialize(configuration)

        async with engine.begin() as conn:
            result = await conn.execute(text('PRAGMA journal_mode'))
            assert result.scalar() != 'wal'

    await engine.dispose()


async def test_closed_backend_raises(tmp_path: Path) -> None:
    """A closed backend refuses to open storages and to serve the ones opened before."""
    configuration = Configuration(storage_dir=str(tmp_path))

    async with SqlStorageBackend() as storage_backend:
        kvs_backend = await storage_backend.create_kvs_backend(configuration=configuration)

    with pytest.raises(RuntimeError, match=r'SqlStorageBackend is closed'):
        await kvs_backend.set_value(key='key', value=b'value', content_type='text/plain')

    with pytest.raises(RuntimeError, match=r'SqlStorageBackend is closed'):
        await storage_backend.create_kvs_backend(configuration=configuration)

    with pytest.raises(RuntimeError, match=r'SqlStorageBackend is closed'):
        _ = storage_backend.engine


async def test_backend_closed_before_first_use_refuses_initialization(tmp_path: Path) -> None:
    """A backend closed before its first use doesn't create an engine afterwards."""
    async with SqlStorageBackend() as storage_backend:
        pass

    with pytest.raises(RuntimeError, match=r'SqlStorageBackend is closed'):
        await storage_backend.initialize(Configuration(storage_dir=str(tmp_path)))


async def test_close_keeps_passed_engine(tmp_path: Path) -> None:
    """An engine passed in belongs to the caller, so the backend doesn't dispose it."""
    engine = create_async_engine(f'sqlite+aiosqlite:///{tmp_path / "test.db"}')

    with patch.object(AsyncEngine, 'dispose', AsyncMock()) as dispose:
        async with SqlStorageBackend(engine=engine):
            pass

    dispose.assert_not_awaited()
    await engine.dispose()


async def test_close_disposes_own_engine(tmp_path: Path) -> None:
    """An engine created from the connection string is disposed with the backend, and only once."""
    storage_backend = SqlStorageBackend(connection_string=f'sqlite+aiosqlite:///{tmp_path / "test.db"}')
    await storage_backend.initialize(Configuration(storage_dir=str(tmp_path)))
    engine = storage_backend.engine

    with patch.object(AsyncEngine, 'dispose', AsyncMock()) as dispose:
        await storage_backend.close()
        await storage_backend.close()

    dispose.assert_awaited_once()
    await engine.dispose()


async def test_cancelled_close_disposes_own_engine(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A closing cancelled in a close callback still disposes the engine created from the connection string."""
    storage_backend = SqlStorageBackend(connection_string=f'sqlite+aiosqlite:///{tmp_path / "test.db"}')
    await storage_backend.initialize(Configuration(storage_dir=str(tmp_path)))
    engine = storage_backend.engine
    callback = AsyncMock(side_effect=asyncio.Event().wait)
    storage_backend.on_close(callback)
    dispose = AsyncMock()

    with monkeypatch.context() as patched:
        patched.setattr(AsyncEngine, 'dispose', dispose)
        close_call = asyncio.create_task(storage_backend.close())
        assert await poll_until_condition(lambda: callback.called)

        # The end of the event loop cancels the closing itself, not only the call that waits for it.
        assert storage_backend._close_task is not None
        storage_backend._close_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await close_call

    dispose.assert_awaited_once()
    await engine.dispose()


async def test_concurrent_close_waits_for_first(tmp_path: Path) -> None:
    """A `close()` made while the first one runs waits for it, and cancelling the first one doesn't stop the closing."""
    storage_backend = SqlStorageBackend(connection_string=f'sqlite+aiosqlite:///{tmp_path / "test.db"}')
    await storage_backend.initialize(Configuration(storage_dir=str(tmp_path)))
    engine = storage_backend.engine
    release_callback = asyncio.Event()
    callback = AsyncMock(side_effect=release_callback.wait)
    storage_backend.on_close(callback)

    with patch.object(AsyncEngine, 'dispose', AsyncMock()) as dispose:
        first_close = asyncio.create_task(storage_backend.close())
        assert await poll_until_condition(lambda: callback.called)
        second_close = asyncio.create_task(storage_backend.close())
        first_close.cancel()

        with pytest.raises(asyncio.CancelledError):
            await first_close

        assert not second_close.done()
        dispose.assert_not_awaited()

        release_callback.set()
        await second_close

    dispose.assert_awaited_once()
    await engine.dispose()


async def test_new_backend_skips_storages_of_open_one(tmp_path: Path) -> None:
    """A new backend opens its own storage instead of the cached one of a backend that's still open."""
    configuration = Configuration(storage_dir=str(tmp_path), purge_on_start=False)

    async with SqlStorageBackend() as open_backend, SqlStorageBackend() as storage_backend:
        open_dataset = await Dataset.open(name='results', storage_backend=open_backend, configuration=configuration)
        dataset = await Dataset.open(name='results', storage_backend=storage_backend, configuration=configuration)

    assert dataset is not open_dataset


async def test_new_backend_purges_default_dataset(tmp_path: Path) -> None:
    """A new backend with `purge_on_start` enabled purges the default dataset an earlier backend wrote."""
    configuration = Configuration(storage_dir=str(tmp_path), purge_on_start=True)

    async with SqlStorageBackend() as storage_backend:
        dataset = await Dataset.open(storage_backend=storage_backend, configuration=configuration)
        await dataset.push_data({'key': 'value'})

    async with SqlStorageBackend() as storage_backend:
        dataset = await Dataset.open(storage_backend=storage_backend, configuration=configuration)
        data = await dataset.get_data()

    assert data.items == []


@pytest.mark.parametrize(
    'dir_name',
    [
        pytest.param('mysql', id='mysql-in-path'),
        pytest.param('mariadb', id='mariadb-in-path'),
    ],
)
async def test_sqlite_path_with_mysql_dialect_name_connects(tmp_path: Path, dir_name: str) -> None:
    """Test that a SQLite database whose path contains a MySQL or MariaDB dialect name connects."""
    configuration = Configuration(storage_dir=str(tmp_path / dir_name))

    async with SqlStorageBackend() as storage_backend:
        await storage_backend.initialize(configuration)


@pytest.mark.parametrize(
    ('connection_string', 'expected_connect_args', 'expected_isolation_level'),
    [
        pytest.param('mysql+aiomysql://user@host/db', {'connect_timeout': 30}, 'READ COMMITTED', id='mysql'),
        pytest.param('mariadb+aiomysql://user@host/db', {'connect_timeout': 30}, 'READ COMMITTED', id='mariadb'),
        pytest.param('postgresql+asyncpg://user@mysql-host/db', {'timeout': 30}, None, id='postgresql-mysql-in-host'),
    ],
)
async def test_mysql_connection_settings_follow_dialect(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    connection_string: str,
    expected_connect_args: dict[str, int],
    expected_isolation_level: str | None,
) -> None:
    """Test that only MySQL and MariaDB connection strings get the MySQL connection settings."""
    engine_factory = Mock(wraps=create_async_engine)
    monkeypatch.setattr('crawlee.storage_backends._sql._storage_backend.create_async_engine', engine_factory)
    storage_backend = SqlStorageBackend(connection_string=connection_string)

    engine = storage_backend._get_or_create_engine(Configuration(storage_dir=str(tmp_path)))
    await engine.dispose()

    engine_kwargs = engine_factory.call_args.kwargs
    assert engine_kwargs['connect_args'] == expected_connect_args
    assert engine_kwargs.get('isolation_level') == expected_isolation_level


@pytest.mark.parametrize(
    ('lock_result', 'creation_error', 'expected_steps', 'expected_error'),
    [
        pytest.param(
            Mock(),
            None,
            ['execute', 'create_all', 'execute', 'end_transaction', 'close_connection'],
            None,
            id='created',
        ),
        pytest.param(
            Mock(),
            SQLAlchemyError('connection lost'),
            ['execute', 'create_all', 'end_transaction', 'close_connection'],
            SQLAlchemyError,
            id='creation-fails',
        ),
        pytest.param(
            NotSupportedError('SELECT GET_LOCK', {}, Exception('GET_LOCK in cluster')),
            None,
            ['execute', 'create_all', 'execute', 'end_transaction', 'close_connection'],
            None,
            id='lock-refused',
        ),
        pytest.param(
            asyncio.CancelledError(),
            None,
            ['execute', 'end_transaction', 'close_connection'],
            asyncio.CancelledError,
            id='cancelled-while-waiting-for-lock',
        ),
    ],
)
async def test_mysql_tables_created_under_lock(
    tmp_path: Path,
    lock_result: object,
    creation_error: Exception | None,
    expected_steps: list[str],
    expected_error: type[BaseException] | None,
) -> None:
    """On MySQL the tables are created on the connection that takes the lock, which is closed even on an error."""
    conn = AsyncMock()
    conn.begin = MagicMock()
    # The first statement takes the lock, the second reads the database version.
    conn.execute.side_effect = [lock_result, Mock(scalar_one_or_none=Mock(return_value=__version__))]
    conn.run_sync.side_effect = creation_error
    engine = MagicMock()
    engine.dialect.name = 'mysql'
    engine.connect.return_value.__aenter__.return_value = conn
    steps = Mock()
    steps.attach_mock(conn.execute, 'execute')
    steps.attach_mock(conn.run_sync, 'create_all')
    steps.attach_mock(conn.begin.return_value.__aexit__, 'end_transaction')
    steps.attach_mock(conn.invalidate, 'close_connection')

    storage_backend = SqlStorageBackend(engine=engine)
    with pytest.raises(expected_error) if expected_error else nullcontext():
        await storage_backend.initialize(Configuration(storage_dir=str(tmp_path)))

    step_names = [name for name, _, _ in steps.method_calls]
    assert step_names == expected_steps
    assert 'get_lock' in str(conn.execute.await_args_list[0].args[0])


async def test_postgresql_tables_created_under_lock(tmp_path: Path) -> None:
    """On PostgreSQL the tables are created in the transaction that takes the lock."""
    conn = AsyncMock()
    # The first statement takes the lock, the second reads the database version.
    conn.execute.side_effect = [Mock(), Mock(scalar_one_or_none=Mock(return_value=__version__))]
    engine = MagicMock()
    engine.dialect.name = 'postgresql'
    engine.begin.return_value.__aenter__.return_value = conn
    steps = Mock()
    steps.attach_mock(conn.execute, 'execute')
    steps.attach_mock(conn.run_sync, 'create_all')
    steps.attach_mock(engine.begin.return_value.__aexit__, 'end_transaction')

    storage_backend = SqlStorageBackend(engine=engine)
    await storage_backend.initialize(Configuration(storage_dir=str(tmp_path)))

    step_names = [name for name, _, _ in steps.method_calls]
    assert step_names == ['execute', 'create_all', 'execute', 'end_transaction']
    assert 'pg_advisory_xact_lock' in str(conn.execute.await_args_list[0].args[0])


def test_import_error_handled() -> None:
    blocked = {
        mod_name: None for mod_name in sys.modules if mod_name == 'sqlalchemy' or mod_name.startswith('sqlalchemy.')
    }
    with patch.dict('sys.modules', blocked):
        for mod_name in list(sys.modules):
            if mod_name.startswith('crawlee.storage_backends._sql'):
                sys.modules.pop(mod_name, None)
        with pytest.raises(ImportError):
            from crawlee.storage_backends._sql import SqlStorageBackend  # noqa: F401 PLC0415
