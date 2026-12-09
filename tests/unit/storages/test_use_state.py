from __future__ import annotations

from crawlee.storage_backends import MemoryStorageBackend
from crawlee.storages import KeyValueStore, use_state


async def test_use_state_returns_same_dictionary_for_same_key() -> None:
    """Calls with the same key return the same dictionary, initialized from the default value."""
    state = await use_state('my-state', {'count': 0})
    state['count'] = 1

    assert await use_state('my-state') is state
    assert state == {'count': 1}


async def test_use_state_uses_global_key_by_default() -> None:
    """Without a key, the state is persisted under the global state key of the default store."""
    state = await use_state()
    state['hello'] = 'world'

    kvs = await KeyValueStore.open()
    await kvs.persist_autosaved_values()

    assert await kvs.get_value('CRAWLEE_GLOBAL_STATE') == {'hello': 'world'}


async def test_use_state_uses_named_key_value_store() -> None:
    """The state is persisted to the key-value store with the given name."""
    state = await use_state('my-state', {'hello': 'world'}, key_value_store_name='my-store')

    kvs = await KeyValueStore.open(name='my-store')
    await kvs.persist_autosaved_values()

    assert await kvs.get_value('my-state') == state
    assert await (await KeyValueStore.open()).get_value('my-state') is None


async def test_use_state_uses_given_storage_backend() -> None:
    """The state is persisted to the key-value store of the given storage backend, not the global one."""
    storage_backend = MemoryStorageBackend()
    state = await use_state('my-state', {'hello': 'world'}, storage_backend=storage_backend)

    kvs = await KeyValueStore.open(storage_backend=storage_backend)
    await kvs.persist_autosaved_values()

    assert await kvs.get_value('my-state') == state
    assert await (await KeyValueStore.open()).get_value('my-state') is None
