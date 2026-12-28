from __future__ import annotations

import asyncio
import logging
import shutil
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest

from crawlee.configuration import Configuration
from crawlee.storage_backends import (
    FileSystemStorageBackend,
    MemoryStorageBackend,
    RedisStorageBackend,
    SqlStorageBackend,
)
from crawlee.storage_backends._file_system import FileSystemKeyValueStoreBackend
from crawlee.storage_backends._memory import MemoryKeyValueStoreBackend
from tests._utils import poll_until_condition

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from fakeredis import FakeAsyncRedis


async def test_close_awaits_each_callback_once(caplog: pytest.LogCaptureFixture) -> None:
    """`close` awaits each callback registered with `on_close` once, and one that fails is logged."""
    storage_backend = MemoryStorageBackend()
    failing_callback = AsyncMock(side_effect=RuntimeError('callback failed'))
    callback = AsyncMock()
    storage_backend.on_close(failing_callback)
    storage_backend.on_close(callback)

    with caplog.at_level(logging.ERROR):
        await storage_backend.close()
        await storage_backend.close()

    failing_callback.assert_awaited_once()
    callback.assert_awaited_once()
    assert caplog.messages == ['A close callback of the storage backend failed.']


async def test_blocked_callback_keeps_others_running(caplog: pytest.LogCaptureFixture) -> None:
    """A callback that blocks `close` until a cancel doesn't keep a later one from running and logging its error."""
    storage_backend = MemoryStorageBackend()
    failing_callback = AsyncMock(side_effect=RuntimeError('callback failed'))
    storage_backend.on_close(AsyncMock(side_effect=asyncio.Event().wait))
    storage_backend.on_close(failing_callback)

    with caplog.at_level(logging.ERROR), pytest.raises(TimeoutError):
        await asyncio.wait_for(storage_backend.close(), timeout=0.1)

    failing_callback.assert_awaited_once()
    assert caplog.messages == ['A close callback of the storage backend failed.']


async def test_cancelled_close_waits_for_callbacks() -> None:
    """A cancelled `close` returns only once a callback that cleans up longer than the others has stopped."""
    storage_backend = MemoryStorageBackend()
    cleaned_up = asyncio.Event()

    async def clean_up_on_cancel() -> None:
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0.01)
            cleaned_up.set()

    storage_backend.on_close(AsyncMock(side_effect=asyncio.Event().wait))
    storage_backend.on_close(clean_up_on_cancel)

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(storage_backend.close(), timeout=0.1)

    assert cleaned_up.is_set()


_CLOSING_BACKENDS = [
    pytest.param(lambda _: SqlStorageBackend(), id='sql'),
    pytest.param(lambda redis_client: RedisStorageBackend(redis=redis_client), id='redis'),
]


@pytest.mark.parametrize(
    'create_method',
    [
        pytest.param('create_dataset_backend', id='dataset'),
        pytest.param('create_kvs_backend', id='kvs'),
        pytest.param('create_rq_backend', id='rq'),
    ],
)
@pytest.mark.parametrize(
    'create_backend', [pytest.param(lambda _: MemoryStorageBackend(), id='memory'), *_CLOSING_BACKENDS]
)
async def test_closing_backend_refuses_storages(
    create_backend: Callable[[FakeAsyncRedis], MemoryStorageBackend | SqlStorageBackend | RedisStorageBackend],
    create_method: str,
    redis_client: FakeAsyncRedis,
) -> None:
    """From the start of `close`, the `create_*_backend` methods and `on_close` raise."""
    storage_backend = create_backend(redis_client)
    release_callback = asyncio.Event()
    callback = AsyncMock(side_effect=release_callback.wait)
    storage_backend.on_close(callback)
    close_task = asyncio.create_task(storage_backend.close())
    assert await poll_until_condition(lambda: callback.called)

    with pytest.raises(RuntimeError, match=r'StorageBackend is closed'):
        await getattr(storage_backend, create_method)()

    with pytest.raises(RuntimeError, match=r'StorageBackend is closed'):
        storage_backend.on_close(AsyncMock())

    release_callback.set()
    await close_task


@pytest.mark.parametrize('create_backend', _CLOSING_BACKENDS)
def test_close_in_new_event_loop_returns(
    create_backend: Callable[[FakeAsyncRedis], SqlStorageBackend | RedisStorageBackend],
    redis_client: FakeAsyncRedis,
) -> None:
    """A `close` in a new event loop returns when the first one finished in an event loop that's closed."""
    storage_backend = create_backend(redis_client)
    asyncio.run(storage_backend.close())
    asyncio.run(storage_backend.close())


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(RuntimeError('purge failed'), id='error'),
        pytest.param(asyncio.CancelledError(), id='cancelled'),
    ],
)
async def test_failed_purge_retried_on_next_open(error: BaseException, monkeypatch: pytest.MonkeyPatch) -> None:
    """A purge on open that fails or is cancelled runs again the next time the storage backend opens the storage."""
    purge = AsyncMock(side_effect=[error, None])
    monkeypatch.setattr(MemoryKeyValueStoreBackend, 'purge', purge)
    storage_backend = MemoryStorageBackend()
    configuration = Configuration(purge_on_start=True)

    with pytest.raises(type(error)):
        await storage_backend.create_kvs_backend(id='kvs-id', configuration=configuration)

    await storage_backend.create_kvs_backend(id='kvs-id', configuration=configuration)

    assert purge.await_count == 2


async def test_concurrent_opens_purge_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Two concurrent opens of one storage purge it once, and the second one returns only after the purge."""
    release_purge = asyncio.Event()
    purge = AsyncMock(side_effect=release_purge.wait)
    monkeypatch.setattr(MemoryKeyValueStoreBackend, 'purge', purge)
    storage_backend = MemoryStorageBackend()
    configuration = Configuration(purge_on_start=True)

    first_open = asyncio.create_task(storage_backend.create_kvs_backend(id='kvs-id', configuration=configuration))
    second_open = asyncio.create_task(storage_backend.create_kvs_backend(id='kvs-id', configuration=configuration))
    assert await poll_until_condition(lambda: purge.await_count == 1)
    assert not second_open.done()

    release_purge.set()
    await asyncio.gather(first_open, second_open)

    purge.assert_awaited_once()


async def test_storage_types_purged_separately(monkeypatch: pytest.MonkeyPatch) -> None:
    """A key-value store opened after a dataset with the same ID is purged too."""
    purge = AsyncMock(return_value=None)
    monkeypatch.setattr(MemoryKeyValueStoreBackend, 'purge', purge)
    storage_backend = MemoryStorageBackend()
    configuration = Configuration(purge_on_start=True)

    await storage_backend.create_dataset_backend(id='storage-id', configuration=configuration)
    await storage_backend.create_kvs_backend(id='storage-id', configuration=configuration)

    purge.assert_awaited_once()


async def test_storage_dirs_purged_separately(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A key-value store copied to another storage directory is purged there too."""
    purge = AsyncMock(return_value=None)
    monkeypatch.setattr(FileSystemKeyValueStoreBackend, 'purge', purge)
    storage_backend = FileSystemStorageBackend()
    configuration_a = Configuration(purge_on_start=True, storage_dir=str(tmp_path / 'a'))
    configuration_b = Configuration(purge_on_start=True, storage_dir=str(tmp_path / 'b'))

    await storage_backend.create_kvs_backend(configuration=configuration_a)
    shutil.copytree(tmp_path / 'a', tmp_path / 'b')
    await storage_backend.create_kvs_backend(configuration=configuration_b)

    assert purge.await_count == 2
