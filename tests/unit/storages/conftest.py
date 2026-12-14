from __future__ import annotations

from datetime import UTC, datetime
from importlib.util import find_spec
from typing import TYPE_CHECKING
from unittest.mock import Mock

import pytest

from crawlee import service_locator
from crawlee.storage_backends import (
    FileSystemStorageBackend,
    MemoryStorageBackend,
    RedisStorageBackend,
    SqlStorageBackend,
    StorageBackend,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from fakeredis import FakeAsyncRedis


_METADATA_TIMESTAMP_MODULES = [
    'crawlee.storage_backends._memory._dataset_backend',
    'crawlee.storage_backends._memory._key_value_store_backend',
    'crawlee.storage_backends._memory._request_queue_backend',
    'crawlee.storage_backends._file_system._dataset_backend',
    'crawlee.storage_backends._file_system._key_value_store_backend',
    'crawlee.storage_backends._file_system._request_queue_backend',
    'crawlee.storage_backends._sql._backend_mixin',
    'crawlee.storage_backends._sql._dataset_backend',
    'crawlee.storage_backends._sql._key_value_store_backend',
    'crawlee.storage_backends._sql._request_queue_backend',
    'crawlee.storage_backends._redis._backend_mixin',
    'crawlee.storage_backends._redis._request_queue_backend',
]


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Skip the Redis request queue cases when `lupa` is missing, since the Redis RQ backend runs Lua scripts."""
    if find_spec('lupa') is not None:
        return
    for item in items:
        callspec = getattr(item, 'callspec', None)
        if item.path.name == 'test_request_queue.py' and callspec and callspec.params.get('storage_backend') == 'redis':
            item.add_marker(pytest.mark.skip(reason='`lupa` is not installed'))


@pytest.fixture(
    params=[
        pytest.param('memory', id='memory'),
        pytest.param('file_system', id='file-system'),
        pytest.param('sql', id='sql'),
        pytest.param('redis', id='redis'),
    ]
)
async def storage_backend(
    request: pytest.FixtureRequest,
    redis_client: FakeAsyncRedis,
) -> AsyncGenerator[StorageBackend, None]:
    """Parameterized fixture to test with different storage backends."""
    storage_backend: StorageBackend

    storage_type = request.param

    if storage_type == 'memory':
        storage_backend = MemoryStorageBackend()
    elif storage_type == 'sql':
        storage_backend = SqlStorageBackend()
    elif storage_type == 'redis':
        storage_backend = RedisStorageBackend(redis=redis_client)
    else:
        storage_backend = FileSystemStorageBackend()
    service_locator.set_storage_backend(storage_backend)
    yield storage_backend

    if isinstance(storage_backend, SqlStorageBackend):
        await storage_backend.close()


@pytest.fixture
async def next_run_storage_backend(
    storage_backend: StorageBackend,
    redis_client: FakeAsyncRedis,
) -> AsyncGenerator[StorageBackend, None]:
    """Another storage backend of the same kind over the same data, as the next run opens it."""
    next_run_backend: StorageBackend
    if isinstance(storage_backend, RedisStorageBackend):
        next_run_backend = RedisStorageBackend(redis=redis_client)
    else:
        next_run_backend = type(storage_backend)()
    yield next_run_backend

    if isinstance(next_run_backend, SqlStorageBackend):
        await next_run_backend.close()


@pytest.fixture
def metadata_clock(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """A clock, starting now, that the built-in storage backends take their metadata timestamps from."""
    clock = Mock()
    clock.now.return_value = datetime.now(UTC)
    for module in _METADATA_TIMESTAMP_MODULES:
        monkeypatch.setattr(f'{module}.datetime', clock)
    return clock
