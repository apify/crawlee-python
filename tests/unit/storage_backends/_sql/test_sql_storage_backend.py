from __future__ import annotations

import sys
from typing import TYPE_CHECKING
from unittest.mock import Mock, patch

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from crawlee.configuration import Configuration
from crawlee.storage_backends import SqlStorageBackend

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
