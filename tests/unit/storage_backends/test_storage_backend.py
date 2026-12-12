from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest

from crawlee.storage_backends import MemoryStorageBackend, RedisStorageBackend, SqlStorageBackend
from tests._utils import poll_until_condition

if TYPE_CHECKING:
    from collections.abc import Callable

    from fakeredis import FakeAsyncRedis


async def test_close_awaits_each_callback_once(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """`close` awaits each callback registered with `on_close` once, and one that fails is logged."""
    storage_backend = MemoryStorageBackend()
    monkeypatch.setattr(storage_backend, 'closes_storages', True)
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
@pytest.mark.parametrize('create_backend', _CLOSING_BACKENDS)
async def test_closing_backend_refuses_storages(
    create_backend: Callable[[FakeAsyncRedis], SqlStorageBackend | RedisStorageBackend],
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
