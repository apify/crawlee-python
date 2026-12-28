import asyncio
import gc
import logging
from pathlib import Path
from typing import TYPE_CHECKING, cast
from unittest.mock import AsyncMock, Mock, patch
from weakref import ref

import pytest

from crawlee import service_locator
from crawlee.configuration import Configuration
from crawlee.events import Event, EventManager
from crawlee.storage_backends import FileSystemStorageBackend, MemoryStorageBackend, SqlStorageBackend
from crawlee.storages import Dataset, KeyValueStore, RequestQueue
from crawlee.storages._base import Storage

if TYPE_CHECKING:
    from crawlee.storage_backends._file_system import FileSystemRequestQueueBackend


@pytest.fixture(autouse=True)
def clean_storage_instance_manager() -> None:
    """Helper function to clean the storage instance manager before each test."""
    service_locator.storage_instance_manager.clear_cache()


@pytest.fixture(
    params=[
        pytest.param(KeyValueStore, id='key-value-store'),
        pytest.param(Dataset, id='dataset'),
        pytest.param(RequestQueue, id='request-queue'),
    ]
)
def storage_type(request: pytest.FixtureRequest) -> type[Storage]:
    return cast('type[Storage]', request.param)


@pytest.mark.parametrize(
    'other_backend_type',
    [
        pytest.param(FileSystemStorageBackend, id='other-backend-type'),
        pytest.param(MemoryStorageBackend, id='other-memory-instance'),
    ],
)
async def test_unique_storage_by_storage_backend(
    tmp_path: Path,
    storage_type: type[Storage],
    other_backend_type: type[MemoryStorageBackend | FileSystemStorageBackend],
) -> None:
    """Another storage backend opens a separate storage under the same arguments as a `MemoryStorageBackend`."""
    config = Configuration(purge_on_start=True, storage_dir=str(tmp_path))

    storage_1 = await storage_type.open(storage_backend=MemoryStorageBackend(), configuration=config)
    storage_2 = await storage_type.open(storage_backend=other_backend_type(), configuration=config)
    assert storage_1 is not storage_2


async def test_unique_storage_by_storage_type(tmp_path: Path) -> None:
    config = Configuration(purge_on_start=True, storage_dir=str(tmp_path))
    storage_backend = MemoryStorageBackend()

    kvs = await KeyValueStore.open(storage_backend=storage_backend, configuration=config)
    dataset = await Dataset.open(storage_backend=storage_backend, configuration=config)
    assert kvs is not dataset


async def test_unique_storage_by_name(storage_type: type[Storage]) -> None:
    """Test that StorageInstanceManager support different storage backends at the same time."""
    storage_backend = MemoryStorageBackend()

    storage_1 = await storage_type.open(storage_backend=storage_backend, name='kvs1')
    storage_2 = await storage_type.open(storage_backend=storage_backend, name='kvs2')
    assert storage_1 is not storage_2


async def test_unique_storage_by_unique_cache_key_different_path(tmp_path: Path, storage_type: type[Storage]) -> None:
    """Test that StorageInstanceManager support unique cache key. Difference in storage_dir."""
    path_1 = tmp_path / 'dir1'
    path_2 = tmp_path / 'dir2'
    path_1.mkdir()
    path_2.mkdir()

    config_1 = Configuration(storage_dir=str(path_1))

    config_2 = Configuration(storage_dir=str(path_2))

    storage_backend = FileSystemStorageBackend()

    storage_1 = await storage_type.open(storage_backend=storage_backend, configuration=config_1)
    storage_2 = await storage_type.open(storage_backend=storage_backend, configuration=config_2)
    assert storage_1 is not storage_2


async def test_unique_storage_by_unique_cache_key_same_path(tmp_path: Path, storage_type: type[Storage]) -> None:
    """Test that StorageInstanceManager support unique cache key. Different configs with same storage_dir create same
    storage."""
    config_1 = Configuration(storage_dir=str(tmp_path))

    config_2 = Configuration(storage_dir=str(tmp_path))

    storage_backend = FileSystemStorageBackend()

    storage_1 = await storage_type.open(storage_backend=storage_backend, configuration=config_1)
    storage_2 = await storage_type.open(storage_backend=storage_backend, configuration=config_2)
    assert storage_1 is storage_2


async def test_identical_storage_default_config(storage_type: type[Storage]) -> None:
    """Test that StorageInstanceManager correctly caches storage based on the storage backend."""
    storage_backend = MemoryStorageBackend()

    storage_1 = await storage_type.open(storage_backend=storage_backend)
    storage_2 = await storage_type.open(storage_backend=storage_backend)
    assert storage_1 is storage_2


async def test_identical_storage_default_storage(storage_type: type[Storage]) -> None:
    """Test that StorageInstanceManager correctly caches storage based on the storage backend."""
    storage_1 = await storage_type.open()
    storage_2 = await storage_type.open()
    assert storage_1 is storage_2


async def test_identical_storage_clear_cache(storage_type: type[Storage]) -> None:
    storage_1 = await storage_type.open()
    service_locator.storage_instance_manager.clear_cache()
    storage_2 = await storage_type.open()
    assert storage_1 is not storage_2


async def test_identical_storage_remove_from_cache(storage_type: type[Storage]) -> None:
    storage_1 = await storage_type.open()
    service_locator.storage_instance_manager.remove_from_cache(storage_1)
    storage_2 = await storage_type.open()
    assert storage_1 is not storage_2


async def test_preexisting_unnamed_storage_open_by_id(storage_type: type[Storage]) -> None:
    """Test that persisted pre-existing unnamed storage can be opened by ID."""
    storage_backend = FileSystemStorageBackend()
    storage_1 = await storage_type.open(alias='custom_name', storage_backend=storage_backend)

    # Make service_locator unaware of this storage
    service_locator.storage_instance_manager.clear_cache()

    storage_1_again = await storage_type.open(id=storage_1.id, storage_backend=storage_backend)

    assert storage_1.id == storage_1_again.id


async def test_open_by_id_then_alias_same_instance(
    storage_type: type[Storage], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A storage opened by ID and then by its alias is one instance, which later alias opens take from the cache."""
    storage_backend = FileSystemStorageBackend()
    storage = await storage_type.open(storage_backend=storage_backend)

    # Make service_locator unaware of this storage
    service_locator.storage_instance_manager.clear_cache()

    storage_by_id = await storage_type.open(id=storage.id, storage_backend=storage_backend)
    storage_by_alias = await storage_type.open(storage_backend=storage_backend)

    assert storage_by_alias is storage_by_id

    opener = AsyncMock()
    for opener_name in ('create_dataset_backend', 'create_kvs_backend', 'create_rq_backend'):
        monkeypatch.setattr(storage_backend, opener_name, opener)

    assert await storage_type.open(storage_backend=storage_backend) is storage_by_id
    opener.assert_not_awaited()


async def test_concurrent_open_datasets() -> None:
    """Test that concurrent open datasets with the same name return the same instance."""
    barrier = asyncio.Barrier(2)

    async def push_data(data: dict) -> None:
        await barrier.wait()
        dataset = await Dataset.open(name='concurrent-storage')
        await dataset.push_data(data)

    await asyncio.gather(
        push_data({'test_1': '1'}),
        push_data({'test_2': '2'}),
    )

    dataset = await Dataset.open(name='concurrent-storage')

    items = await dataset.get_data()
    assert len(items.items) == 2

    await dataset.drop()


async def test_concurrent_open_datasets_with_same_name_and_alias() -> None:
    """Test that concurrent open requests for the same storage return the same instance."""
    valid_kwargs: dict[str, str | None] = {}

    exception_calls = AsyncMock()

    barrier = asyncio.Barrier(2)

    async def open_dataset(name: str | None, alias: str | None) -> None:
        await barrier.wait()
        try:
            await Dataset.open(name=name, alias=alias)
            valid_kwargs['name'] = name
            valid_kwargs['alias'] = alias
        except ValueError:
            await exception_calls()

    await asyncio.gather(
        open_dataset(name=None, alias='concurrent-storage'),
        open_dataset(name='concurrent-storage', alias=None),
    )

    # Ensure that a ValueError was raised due to name/alias conflict
    exception_calls.assert_called_once()

    dataset = await Dataset.open(name=valid_kwargs.get('name'), alias=valid_kwargs.get('alias'))

    await dataset.drop()


@pytest.mark.parametrize('name', [pytest.param('my-storage', id='named'), pytest.param(None, id='default')])
@pytest.mark.parametrize('drop_first', [pytest.param(True, id='drop-first'), pytest.param(False, id='drop-second')])
async def test_drop_only_evicts_own_cache_entry(
    tmp_path: Path, storage_type: type[Storage], name: str | None, *, drop_first: bool
) -> None:
    """Dropping a storage evicts only its own cache entry; siblings with the same name but a different backend stay."""
    config = Configuration(purge_on_start=True, storage_dir=str(tmp_path))
    mem_backend = MemoryStorageBackend()
    fs_backend = FileSystemStorageBackend()

    # Two different backend types produce different cache keys under the same name.
    storage_mem = await storage_type.open(name=name, storage_backend=mem_backend, configuration=config)
    storage_fs = await storage_type.open(name=name, storage_backend=fs_backend, configuration=config)
    assert storage_mem is not storage_fs

    if drop_first:
        await storage_mem.drop()
        assert await storage_type.open(name=name, storage_backend=fs_backend, configuration=config) is storage_fs
        assert await storage_type.open(name=name, storage_backend=mem_backend, configuration=config) is not storage_mem
    else:
        await storage_fs.drop()
        assert await storage_type.open(name=name, storage_backend=mem_backend, configuration=config) is storage_mem
        assert await storage_type.open(name=name, storage_backend=fs_backend, configuration=config) is not storage_fs


@pytest.mark.parametrize(
    'backend_type',
    [
        pytest.param(MemoryStorageBackend, id='memory'),
        pytest.param(SqlStorageBackend, id='sql'),
    ],
)
async def test_close_evicts_backend_storages(
    storage_type: type[Storage], backend_type: type[MemoryStorageBackend | SqlStorageBackend]
) -> None:
    """Closing a storage backend removes its storages from the cache, so opening one through it again fails."""
    storage_backend = backend_type()
    await storage_type.open(storage_backend=storage_backend)
    await storage_backend.close()

    with pytest.raises(RuntimeError, match=rf'{backend_type.__name__} is closed'):
        await storage_type.open(storage_backend=storage_backend)


async def test_close_keeps_shared_storages(tmp_path: Path, storage_type: type[Storage]) -> None:
    """Closing a file-system storage backend keeps its storages cached, since its other instances share them."""
    config = Configuration(purge_on_start=False, storage_dir=str(tmp_path))
    closed_backend = FileSystemStorageBackend()
    storage = await storage_type.open(name='shared', storage_backend=closed_backend, configuration=config)
    await closed_backend.close()

    other_backend = FileSystemStorageBackend()
    assert await storage_type.open(name='shared', storage_backend=other_backend, configuration=config) is storage


async def test_failed_close_registration_skips_cache(storage_type: type[Storage]) -> None:
    """A storage whose close callback can't be registered, as on a closing storage backend, isn't cached."""
    storage_backend = MemoryStorageBackend()
    on_close = Mock(side_effect=[RuntimeError('closed'), None])

    with patch.object(storage_backend, 'on_close', on_close):
        with pytest.raises(RuntimeError, match=r'closed'):
            await storage_type.open(storage_backend=storage_backend)

        await storage_type.open(storage_backend=storage_backend)

    assert on_close.call_count == 2


async def test_dropped_storage_not_kept_alive(storage_type: type[Storage], caplog: pytest.LogCaptureFixture) -> None:
    """A dropped storage isn't kept alive by its storage backend, and closing the storage backend later logs nothing."""
    storage_backend = SqlStorageBackend()
    storage = await storage_type.open(storage_backend=storage_backend)
    storage_ref = ref(storage)
    await storage.drop()

    del storage
    gc.collect()

    assert storage_ref() is None

    with caplog.at_level(logging.ERROR):
        await storage_backend.close()

    assert caplog.messages == []


async def test_open_fs_rq_by_id_then_alias_keeps_single_persist_state_listener(tmp_path: Path) -> None:
    """Discarding a lazily initialized file-system RQ backend on alias lookup leaves no extra listener."""
    config = Configuration(purge_on_start=False, storage_dir=str(tmp_path))
    storage_backend = FileSystemStorageBackend()

    async with EventManager() as event_manager:
        service_locator.set_event_manager(event_manager)

        initial_rq = await RequestQueue.open(storage_backend=storage_backend, configuration=config)
        rq_id = initial_rq.id
        # Opening an unused queue must not register a PERSIST_STATE listener yet.
        assert event_manager._listeners_to_wrappers.get(Event.PERSIST_STATE, {}) == {}

        await initial_rq.add_request('https://example.com/initial')
        assert len(event_manager._listeners_to_wrappers.get(Event.PERSIST_STATE, {})) == 1

        initial_backend = cast('FileSystemRequestQueueBackend', initial_rq._backend)
        await initial_backend._state.teardown()
        service_locator.storage_instance_manager.clear_cache()
        assert event_manager._listeners_to_wrappers.get(Event.PERSIST_STATE, {}) == {}

        rq_by_id = await RequestQueue.open(id=rq_id, storage_backend=storage_backend, configuration=config)
        assert event_manager._listeners_to_wrappers.get(Event.PERSIST_STATE, {}) == {}

        rq_by_alias = await RequestQueue.open(storage_backend=storage_backend, configuration=config)
        assert rq_by_alias is rq_by_id
        assert event_manager._listeners_to_wrappers.get(Event.PERSIST_STATE, {}) == {}

        # First real operation initializes state and discovers existing requests once.
        fetched = await rq_by_id.fetch_next_request()
        assert fetched is not None
        assert fetched.url == 'https://example.com/initial'
        assert len(event_manager._listeners_to_wrappers.get(Event.PERSIST_STATE, {})) == 1

        rq_by_id_backend = cast('FileSystemRequestQueueBackend', rq_by_id._backend)
        await rq_by_id_backend._state.teardown()


async def test_failed_close_registration_leaves_no_fs_rq_listener(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A file-system RQ whose close callback fails registration does not register a PERSIST_STATE listener."""
    config = Configuration(purge_on_start=False, storage_dir=str(tmp_path))
    storage_backend = FileSystemStorageBackend()

    async with EventManager() as event_manager:
        service_locator.set_event_manager(event_manager)

        on_close = Mock(side_effect=RuntimeError('closed'))
        monkeypatch.setattr(storage_backend, 'on_close', on_close)
        with pytest.raises(RuntimeError, match=r'closed'):
            await RequestQueue.open(storage_backend=storage_backend, configuration=config)

        assert event_manager._listeners_to_wrappers.get(Event.PERSIST_STATE, {}) == {}


async def test_drop_before_and_after_use_clears_state_without_reregistering_listener(tmp_path: Path) -> None:
    """Dropping a file-system RQ clears persisted state and prevents subsequent calls from re-registering listeners."""
    config = Configuration(purge_on_start=False, storage_dir=str(tmp_path))
    storage_backend = FileSystemStorageBackend()

    async with EventManager() as event_manager:
        service_locator.set_event_manager(event_manager)

        initial_rq = await RequestQueue.open(storage_backend=storage_backend, configuration=config)
        state_key = f'CRAWLEE_REQUEST_QUEUE_STATE_{initial_rq.id}'
        await initial_rq.add_request('https://example.com/stale')
        initial_backend = cast('FileSystemRequestQueueBackend', initial_rq._backend)
        await initial_backend._state.teardown()
        service_locator.storage_instance_manager.clear_cache()

        # Drop before first use: next call must not load stale state or register a listener.
        reopened = await RequestQueue.open(storage_backend=storage_backend, configuration=config)
        await reopened.drop()
        kvs = await KeyValueStore.open(storage_backend=storage_backend, configuration=config)
        assert await kvs.get_value(state_key) is None
        assert await reopened.fetch_next_request() is None
        assert event_manager._listeners_to_wrappers.get(Event.PERSIST_STATE, {}) == {}

        # Drop after use: next call must not re-register a PERSIST_STATE listener.
        service_locator.storage_instance_manager.clear_cache()
        used_rq = await RequestQueue.open(name='used-rq', storage_backend=storage_backend, configuration=config)
        await used_rq.add_request('https://example.com/live')
        assert len(event_manager._listeners_to_wrappers.get(Event.PERSIST_STATE, {})) == 1
        await used_rq.drop()
        assert await used_rq._backend.is_finished() is True
        assert event_manager._listeners_to_wrappers.get(Event.PERSIST_STATE, {}) == {}


async def test_purge_before_use_clears_persisted_state_without_listener(tmp_path: Path) -> None:
    """Explicit purge() on an unused RQ clears persisted state even when purge_on_start=False."""
    config = Configuration(purge_on_start=False, storage_dir=str(tmp_path))
    storage_backend = FileSystemStorageBackend()

    async with EventManager() as event_manager:
        service_locator.set_event_manager(event_manager)

        initial_rq = await RequestQueue.open(storage_backend=storage_backend, configuration=config)
        state_key = f'CRAWLEE_REQUEST_QUEUE_STATE_{initial_rq.id}'
        await initial_rq.add_request('https://example.com/stale-purge')
        initial_backend = cast('FileSystemRequestQueueBackend', initial_rq._backend)
        await initial_backend._state.teardown()
        service_locator.storage_instance_manager.clear_cache()

        reopened = await RequestQueue.open(storage_backend=storage_backend, configuration=config)
        await reopened._backend.purge()
        assert event_manager._listeners_to_wrappers.get(Event.PERSIST_STATE, {}) == {}
        kvs = await KeyValueStore.open(storage_backend=storage_backend, configuration=config)
        assert await kvs.get_value(state_key) is None
        assert await reopened._backend.is_finished() is True
        assert await reopened.fetch_next_request() is None


async def test_drop_clears_cache_even_if_reset_store_raises(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed reset_store() during drop() still clears the in-memory request cache."""
    config = Configuration(purge_on_start=False, storage_dir=str(tmp_path))
    storage_backend = FileSystemStorageBackend()

    async with EventManager() as event_manager:
        service_locator.set_event_manager(event_manager)

        rq = await RequestQueue.open(name='drop-fail-rq', storage_backend=storage_backend, configuration=config)
        await rq.add_request('https://example.com/first')
        await rq.add_request('https://example.com/cached')
        # First fetch populates _request_cache with the remaining request.
        first = await rq.fetch_next_request()
        assert first is not None
        assert first.url == 'https://example.com/first'
        rq_backend = cast('FileSystemRequestQueueBackend', rq._backend)
        assert len(rq_backend._request_cache) > 0
        monkeypatch.setattr(rq_backend._state, 'reset_store', AsyncMock(side_effect=RuntimeError('store down')))

        with pytest.raises(RuntimeError, match='store down'):
            await rq.drop()

        assert await rq.fetch_next_request() is None


async def test_purge_unused_keeps_files_if_reset_store_raises(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """On an unused RQ, purge() clears persisted state before unlinking request files."""
    config = Configuration(purge_on_start=False, storage_dir=str(tmp_path))
    storage_backend = FileSystemStorageBackend()

    async with EventManager() as event_manager:
        service_locator.set_event_manager(event_manager)

        initial_rq = await RequestQueue.open(storage_backend=storage_backend, configuration=config)
        await initial_rq.add_request('https://example.com/keep-me')
        initial_backend = cast('FileSystemRequestQueueBackend', initial_rq._backend)
        await initial_backend._state.teardown()
        service_locator.storage_instance_manager.clear_cache()

        reopened = await RequestQueue.open(storage_backend=storage_backend, configuration=config)
        reopened_backend = cast('FileSystemRequestQueueBackend', reopened._backend)
        before_files = await reopened_backend._get_request_files(reopened_backend.path_to_rq)
        assert len(before_files) == 1
        monkeypatch.setattr(reopened_backend._state, 'reset_store', AsyncMock(side_effect=RuntimeError('store down')))

        with pytest.raises(RuntimeError, match='store down'):
            await reopened._backend.purge()

        after_files = await reopened_backend._get_request_files(reopened_backend.path_to_rq)
        assert after_files == before_files


async def test_purge_on_start_registers_no_listener_and_clears_stale_state(tmp_path: Path) -> None:
    """Opening an unnamed RQ with default purge_on_start=True clears persisted state without registering a listener."""
    storage_backend = FileSystemStorageBackend()

    async with EventManager() as event_manager:
        service_locator.set_event_manager(event_manager)

        initial_config = Configuration(purge_on_start=False, storage_dir=str(tmp_path))
        initial_rq = await RequestQueue.open(storage_backend=storage_backend, configuration=initial_config)
        await initial_rq.add_request('https://example.com/old')
        initial_backend = cast('FileSystemRequestQueueBackend', initial_rq._backend)
        await initial_backend._state.teardown()
        service_locator.storage_instance_manager.clear_cache()

        purged_config = Configuration(purge_on_start=True, storage_dir=str(tmp_path))
        purged_rq = await RequestQueue.open(storage_backend=storage_backend, configuration=purged_config)
        assert event_manager._listeners_to_wrappers.get(Event.PERSIST_STATE, {}) == {}
        assert await purged_rq._backend.is_finished() is True
        purged_backend = cast('FileSystemRequestQueueBackend', purged_rq._backend)
        await purged_backend._state.teardown()
