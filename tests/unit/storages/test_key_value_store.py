from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from crawlee import service_locator
from crawlee.configuration import Configuration
from crawlee.events import Event, EventPersistStateData
from crawlee.storage_backends import FileSystemStorageBackend, MemoryStorageBackend, SqlStorageBackend, StorageBackend
from crawlee.storage_backends._memory import MemoryKeyValueStoreBackend
from crawlee.storage_backends.models import KeyValueStoreRecord
from crawlee.storages import KeyValueStore
from crawlee.storages._storage_instance_manager import StorageInstanceManager

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator
    from pathlib import Path


@pytest.fixture
async def kvs(
    storage_backend: StorageBackend,
) -> AsyncGenerator[KeyValueStore, None]:
    """Fixture that provides a key-value store instance for each test."""
    kvs = await KeyValueStore.open(
        storage_backend=storage_backend,
    )

    yield kvs
    await kvs.drop()


async def test_open_creates_new_kvs(
    storage_backend: StorageBackend,
) -> None:
    """Test that open() creates a new key-value store with proper metadata."""
    kvs = await KeyValueStore.open(
        name='new-kvs',
        storage_backend=storage_backend,
    )

    # Verify key-value store properties
    assert kvs.id is not None
    assert kvs.name == 'new-kvs'

    await kvs.drop()


async def test_open_existing_kvs(
    kvs: KeyValueStore,
    storage_backend: StorageBackend,
) -> None:
    """Test that open() loads an existing key-value store correctly."""
    # Open the same key-value store again
    reopened_kvs = await KeyValueStore.open(
        name=kvs.name,
        storage_backend=storage_backend,
    )

    # Verify key-value store properties
    assert kvs.id == reopened_kvs.id
    assert kvs.name == reopened_kvs.name

    # Verify they are the same object (from cache)
    assert id(kvs) == id(reopened_kvs)


async def test_open_with_id_and_name(
    storage_backend: StorageBackend,
) -> None:
    """Test that open() raises an error when both id and name are provided."""
    with pytest.raises(
        ValueError,
        match=r'Only one of "id", "name", "alias" can be specified, but following arguments '
        r'were specified: "id", "name".',
    ):
        await KeyValueStore.open(
            id='some-id',
            name='some-name',
            storage_backend=storage_backend,
        )


async def test_open_by_id(
    storage_backend: StorageBackend,
) -> None:
    """Test opening a key-value store by its ID."""
    # First create a key-value store by name
    kvs1 = await KeyValueStore.open(
        name='kvs-by-id-test',
        storage_backend=storage_backend,
    )

    # Add some data to identify it
    await kvs1.set_value('test_key', {'test': 'opening_by_id', 'timestamp': 12345})

    # Open the key-value store by ID
    kvs2 = await KeyValueStore.open(
        id=kvs1.id,
        storage_backend=storage_backend,
    )

    # Verify it's the same key-value store
    assert kvs2.id == kvs1.id
    assert kvs2.name == 'kvs-by-id-test'

    # Verify the data is still there
    value = await kvs2.get_value('test_key')
    assert value is not None
    assert value['test'] == 'opening_by_id'
    assert value['timestamp'] == 12345

    # Clean up
    await kvs2.drop()


async def test_set_get_value(kvs: KeyValueStore) -> None:
    """Test setting and getting a value from the key-value store."""
    # Set a value
    test_key = 'test-key'
    test_value = {'data': 'value', 'number': 42}
    await kvs.set_value(test_key, test_value)

    # Get the value
    result = await kvs.get_value(test_key)
    assert result == test_value


async def test_set_get_none(kvs: KeyValueStore) -> None:
    """Test setting and getting None as a value."""
    test_key = 'none-key'
    await kvs.set_value(test_key, None)
    result = await kvs.get_value(test_key)
    assert result is None


async def test_get_value_nonexistent(kvs: KeyValueStore) -> None:
    """Test getting a nonexistent value returns None."""
    result = await kvs.get_value('nonexistent-key')
    assert result is None


async def test_get_value_with_default(kvs: KeyValueStore) -> None:
    """Test getting a nonexistent value with a default value."""
    default_value = {'default': True}
    result = await kvs.get_value('nonexistent-key', default_value=default_value)
    assert result == default_value


async def test_set_value_with_content_type(kvs: KeyValueStore) -> None:
    """Test setting a value with a specific content type."""
    test_key = 'test-json'
    test_value = {'data': 'value', 'items': [1, 2, 3]}
    await kvs.set_value(test_key, test_value, content_type='application/json')

    # Verify the value is retrievable
    result = await kvs.get_value(test_key)
    assert result == test_value


async def test_delete_value(kvs: KeyValueStore) -> None:
    """Test deleting a value from the key-value store."""
    # Set a value first
    test_key = 'delete-me'
    test_value = 'value to delete'
    await kvs.set_value(test_key, test_value)

    # Verify value exists
    assert await kvs.get_value(test_key) == test_value

    # Delete the value
    await kvs.delete_value(test_key)

    # Verify value is gone
    assert await kvs.get_value(test_key) is None


async def test_list_keys_empty_kvs(kvs: KeyValueStore) -> None:
    """Test listing keys from an empty key-value store."""
    keys = await kvs.list_keys()
    assert len(keys) == 0


async def test_list_keys(kvs: KeyValueStore) -> None:
    """Test listing keys from a key-value store with items."""
    # Add some items
    await kvs.set_value('key1', 'value1')
    await kvs.set_value('key2', 'value2')
    await kvs.set_value('key3', 'value3')

    # List keys
    keys = await kvs.list_keys()

    # Verify keys
    assert len(keys) == 3
    key_names = [k.key for k in keys]
    assert 'key1' in key_names
    assert 'key2' in key_names
    assert 'key3' in key_names


async def test_list_keys_with_limit(kvs: KeyValueStore) -> None:
    """Test listing keys with a limit parameter."""
    # Add some items
    for i in range(10):
        await kvs.set_value(f'key{i}', f'value{i}')

    # List with limit
    keys = await kvs.list_keys(limit=5)
    assert len(keys) == 5


async def test_list_keys_with_exclusive_start_key(kvs: KeyValueStore) -> None:
    """Test listing keys with an exclusive start key."""
    # Add some items in a known order
    await kvs.set_value('key1', 'value1')
    await kvs.set_value('key2', 'value2')
    await kvs.set_value('key3', 'value3')
    await kvs.set_value('key4', 'value4')
    await kvs.set_value('key5', 'value5')

    # Get all keys first to determine their order
    all_keys = await kvs.list_keys()
    all_key_names = [k.key for k in all_keys]

    if len(all_key_names) >= 3:
        # Start from the second key
        start_key = all_key_names[1]
        keys = await kvs.list_keys(exclusive_start_key=start_key)

        # We should get all keys after the start key
        expected_count = len(all_key_names) - all_key_names.index(start_key) - 1
        assert len(keys) == expected_count

        # First key should be the one after start_key
        first_returned_key = keys[0].key
        assert first_returned_key != start_key
        assert all_key_names.index(first_returned_key) > all_key_names.index(start_key)


@pytest.mark.parametrize(
    'keys',
    [
        pytest.param(['item', 'item-1'], id='prefix'),
        pytest.param(['zebra', '\u00e9clair'], id='unicode'),
        pytest.param(['a.b.json', 'a/b.json'], id='path'),
        pytest.param(['alpha', 'zebra'], id='ascii'),
    ],
)
async def test_list_keys_cursor_pages(kvs: KeyValueStore, keys: list[str]) -> None:
    """Cursor pages visit every logical key once in sorted order."""
    for key in keys:
        await kvs.set_value(key, {'key': key})

    first_page = await kvs.list_keys(limit=1)
    second_page = await kvs.list_keys(exclusive_start_key=first_page[-1].key, limit=1)
    assert [item.key for item in first_page + second_page] == sorted(keys)
    assert await kvs.list_keys(exclusive_start_key=second_page[-1].key, limit=1) == []


async def test_iterate_keys(kvs: KeyValueStore) -> None:
    """Test iterating over keys in the key-value store."""
    # Add some items
    await kvs.set_value('key1', 'value1')
    await kvs.set_value('key2', 'value2')
    await kvs.set_value('key3', 'value3')

    collected_keys = [key async for key in kvs.iterate_keys()]

    # Verify iteration result
    assert len(collected_keys) == 3
    key_names = [k.key for k in collected_keys]
    assert 'key1' in key_names
    assert 'key2' in key_names
    assert 'key3' in key_names


async def test_iterate_keys_with_limit(kvs: KeyValueStore) -> None:
    """Test iterating over keys with a limit parameter."""
    # Add some items
    for i in range(10):
        await kvs.set_value(f'key{i}', f'value{i}')

    collected_keys = [key async for key in kvs.iterate_keys(limit=5)]

    # Verify iteration result
    assert len(collected_keys) == 5


async def test_iterate_values(kvs: KeyValueStore) -> None:
    """Test iterating over values in the key-value store."""
    await kvs.set_value('key1', 'value1')
    await kvs.set_value('key2', {'nested': 2})
    await kvs.set_value('key3', [3])

    collected_values = [value async for value in kvs.iterate_values()]

    assert len(collected_values) == 3
    assert 'value1' in collected_values
    assert {'nested': 2} in collected_values
    assert [3] in collected_values


async def test_iterate_entries(kvs: KeyValueStore) -> None:
    """Test iterating over (key, value) pairs in the key-value store."""
    await kvs.set_value('key1', 'value1')
    await kvs.set_value('key2', {'nested': 2})
    await kvs.set_value('key3', [3])

    collected_entries = dict([entry async for entry in kvs.iterate_entries()])

    assert collected_entries == {'key1': 'value1', 'key2': {'nested': 2}, 'key3': [3]}


async def test_iterate_entries_with_limit_and_exclusive_start_key(kvs: KeyValueStore) -> None:
    """Test that `iterate_entries` passes `limit` and `exclusive_start_key` through to the key listing."""
    for i in range(10):
        await kvs.set_value(f'key{i}', f'value{i}')

    all_keys = [metadata.key for metadata in await kvs.list_keys()]
    start_key = all_keys[2]

    collected_entries = [entry async for entry in kvs.iterate_entries(exclusive_start_key=start_key, limit=3)]

    assert len(collected_entries) == 3
    expected_keys = all_keys[all_keys.index(start_key) + 1 :][:3]
    assert [key for key, _ in collected_entries] == expected_keys
    assert all(value == f'value{key.removeprefix("key")}' for key, value in collected_entries)


async def test_iterate_entries_empty_kvs(kvs: KeyValueStore) -> None:
    """Test that iterating over an empty key-value store yields nothing."""
    collected_entries = [entry async for entry in kvs.iterate_entries()]

    assert collected_entries == []


async def test_iterate_entries_uses_storage_backend_implementation() -> None:
    """Test that `iterate_entries` and `iterate_values` delegate to the storage backend's `iterate_entries`."""

    class OptimizedKeyValueStoreBackend(MemoryKeyValueStoreBackend):
        async def iterate_entries(
            self,
            *,
            exclusive_start_key: str | None = None,
            limit: int | None = None,
        ) -> AsyncIterator[KeyValueStoreRecord]:
            # A single-pass implementation that never touches `get_value`.
            keys = sorted(k for k in self._records if exclusive_start_key is None or k > exclusive_start_key)
            for key in keys[:limit]:
                record = self._records[key]
                yield KeyValueStoreRecord(
                    key=key,
                    value=f'optimized-{record.value}',
                    content_type=record.content_type,
                    size=record.size,
                )

        async def get_value(self, *, key: str) -> KeyValueStoreRecord | None:
            raise AssertionError(
                f'get_value must not be called for {key!r} when the backend implements iterate_entries'
            )

    backend = await OptimizedKeyValueStoreBackend.open(id=None, name=None, alias=None)
    kvs = KeyValueStore(backend, id=(await backend.get_metadata()).id, name=None)
    await kvs.set_value('key1', 'value1')
    await kvs.set_value('key2', 'value2')
    await kvs.set_value('key3', 'value3')

    entries = [entry async for entry in kvs.iterate_entries(exclusive_start_key='key1', limit=1)]
    values = [value async for value in kvs.iterate_values()]

    assert entries == [('key2', 'optimized-value2')]
    assert values == ['optimized-value1', 'optimized-value2', 'optimized-value3']


async def test_async_iteration(kvs: KeyValueStore) -> None:
    """Test that the key-value store can be used directly in an `async for` loop, yielding keys like a dict."""
    await kvs.set_value('key1', 'value1')
    await kvs.set_value('key2', 'value2')

    collected_keys = [key async for key in kvs]

    assert sorted(collected_keys) == ['key1', 'key2']


async def test_drop(
    storage_backend: StorageBackend,
) -> None:
    """Test dropping a key-value store removes it from cache and clears its data."""
    kvs = await KeyValueStore.open(
        name='drop-test',
        storage_backend=storage_backend,
    )

    # Add some data
    await kvs.set_value('test', 'data')

    # Drop the key-value store
    await kvs.drop()

    # Verify key-value store is empty (by creating a new one with the same name)
    new_kvs = await KeyValueStore.open(
        name='drop-test',
        storage_backend=storage_backend,
    )

    # Attempt to get a previously stored value
    result = await new_kvs.get_value('test')
    assert result is None
    await new_kvs.drop()


async def test_reopen_default(
    storage_backend: StorageBackend,
) -> None:
    """Test reopening the default key-value store."""
    # Open the default key-value store
    kvs1 = await KeyValueStore.open(
        storage_backend=storage_backend,
    )

    # Set a value
    await kvs1.set_value('test_key', 'test_value')

    # Open the default key-value store again
    kvs2 = await KeyValueStore.open(
        storage_backend=storage_backend,
    )

    # Verify they are the same store
    assert kvs1.id == kvs2.id
    assert kvs1.name == kvs2.name

    # Verify the value is accessible
    value1 = await kvs1.get_value('test_key')
    value2 = await kvs2.get_value('test_key')
    assert value1 == value2 == 'test_value'

    # Verify they are the same object
    assert id(kvs1) == id(kvs2)


async def test_complex_data_types(kvs: KeyValueStore) -> None:
    """Test storing and retrieving complex data types."""
    # Test nested dictionaries
    nested_dict = {
        'level1': {
            'level2': {
                'level3': 'deep value',
                'numbers': [1, 2, 3],
            },
        },
        'array': [{'a': 1}, {'b': 2}],
    }
    await kvs.set_value('nested', nested_dict)
    result = await kvs.get_value('nested')
    assert result == nested_dict

    # Test lists
    test_list = [1, 'string', True, None, {'key': 'value'}]
    await kvs.set_value('list', test_list)
    result = await kvs.get_value('list')
    assert result == test_list


async def test_string_data(kvs: KeyValueStore) -> None:
    """Test storing and retrieving string data."""
    # Plain string
    await kvs.set_value('string', 'simple string')
    result = await kvs.get_value('string')
    assert result == 'simple string'

    # JSON string
    json_string = json.dumps({'key': 'value'})
    await kvs.set_value('json_string', json_string)
    result = await kvs.get_value('json_string')
    assert result == json_string


async def test_key_with_special_characters(kvs: KeyValueStore) -> None:
    """Test storing and retrieving values with keys containing special characters."""
    # Key with spaces, slashes, and special characters
    special_key = 'key with spaces/and/slashes!@#$%^&*()'
    test_value = 'Special key value'

    # Store the value with the special key
    await kvs.set_value(key=special_key, value=test_value)

    # Retrieve the value and verify it matches
    result = await kvs.get_value(key=special_key)
    assert result is not None
    assert result == test_value

    # Make sure the key is properly listed
    keys = await kvs.list_keys()
    key_names = [k.key for k in keys]
    assert special_key in key_names

    # Test key deletion
    await kvs.delete_value(key=special_key)
    assert await kvs.get_value(key=special_key) is None


async def test_data_persistence_on_reopen() -> None:
    """Test that data persists when reopening a KeyValueStore."""
    kvs1 = await KeyValueStore.open()

    await kvs1.set_value('key_123', 'value_123')

    result1 = await kvs1.get_value('key_123')
    assert result1 == 'value_123'

    kvs2 = await KeyValueStore.open()

    result2 = await kvs2.get_value('key_123')
    assert result2 == 'value_123'
    assert await kvs1.list_keys() == await kvs2.list_keys()

    await kvs2.set_value('key_456', 'value_456')

    result1 = await kvs1.get_value('key_456')
    assert result1 == 'value_456'


async def test_purge(
    storage_backend: StorageBackend,
) -> None:
    """Test purging a key-value store removes all values but keeps the store itself."""
    # First create a key-value store
    kvs = await KeyValueStore.open(
        name='purge-test-kvs',
        storage_backend=storage_backend,
    )

    # Add some values
    await kvs.set_value('key1', 'value1')
    await kvs.set_value('key2', 'value2')
    await kvs.set_value('key3', {'complex': 'value', 'number': 42})

    # Verify values were added
    keys = await kvs.list_keys()
    assert len(keys) == 3

    # Record the store ID
    kvs_id = kvs.id

    # Purge the key-value store
    await kvs.purge()

    # Verify the store still exists but is empty
    assert kvs.id == kvs_id  # Same ID preserved
    assert kvs.name == 'purge-test-kvs'  # Same name preserved

    # Store should be empty now
    keys = await kvs.list_keys()
    assert len(keys) == 0

    # Values should no longer be accessible
    assert await kvs.get_value('key1') is None
    assert await kvs.get_value('key2') is None
    assert await kvs.get_value('key3') is None

    # Verify we can add new values after purging
    await kvs.set_value('new_key', 'new value after purge')

    value = await kvs.get_value('new_key')
    assert value == 'new value after purge'

    # Clean up
    await kvs.drop()


async def test_record_exists_nonexistent(kvs: KeyValueStore) -> None:
    """Test that record_exists returns False for a nonexistent key."""
    result = await kvs.record_exists('nonexistent-key')
    assert result is False


async def test_record_exists_after_set(kvs: KeyValueStore) -> None:
    """Test that record_exists returns True after setting a value."""
    test_key = 'exists-key'
    test_value = {'data': 'test'}

    # Initially should not exist
    assert await kvs.record_exists(test_key) is False

    # Set the value
    await kvs.set_value(test_key, test_value)

    # Now should exist
    assert await kvs.record_exists(test_key) is True


async def test_record_exists_after_delete(kvs: KeyValueStore) -> None:
    """Test that record_exists returns False after deleting a value."""
    test_key = 'exists-then-delete-key'
    test_value = 'will be deleted'

    # Set a value
    await kvs.set_value(test_key, test_value)
    assert await kvs.record_exists(test_key) is True

    # Delete the value
    await kvs.delete_value(test_key)

    # Should no longer exist
    assert await kvs.record_exists(test_key) is False


async def test_record_exists_with_none_value(kvs: KeyValueStore) -> None:
    """Test that record_exists returns True even when value is None."""
    test_key = 'none-value-key'

    # Set None as value
    await kvs.set_value(test_key, None)

    # Should still exist even though value is None
    assert await kvs.record_exists(test_key) is True

    # Verify we can distinguish between None value and nonexistent key
    assert await kvs.get_value(test_key) is None
    assert await kvs.record_exists(test_key) is True
    assert await kvs.record_exists('truly-nonexistent') is False


async def test_record_exists_different_content_types(kvs: KeyValueStore) -> None:
    """Test record_exists with different content types."""
    test_cases = [
        ('json-key', {'data': 'json'}, 'application/json'),
        ('text-key', 'plain text', 'text/plain'),
        ('binary-key', b'binary data', 'application/octet-stream'),
    ]

    for key, value, content_type in test_cases:
        # Set value with specific content type
        await kvs.set_value(key, value, content_type=content_type)

        # Should exist regardless of content type
        assert await kvs.record_exists(key) is True


async def test_record_exists_multiple_keys(kvs: KeyValueStore) -> None:
    """Test record_exists with multiple keys and batch operations."""
    keys_and_values = [
        ('key1', 'value1'),
        ('key2', {'nested': 'object'}),
        ('key3', [1, 2, 3]),
        ('key4', None),
    ]

    # Initially, none should exist
    for key, _ in keys_and_values:
        assert await kvs.record_exists(key) is False

    # Set all values
    for key, value in keys_and_values:
        await kvs.set_value(key, value)

    # All should exist now
    for key, _ in keys_and_values:
        assert await kvs.record_exists(key) is True

    # Test some non-existent keys
    assert await kvs.record_exists('nonexistent1') is False
    assert await kvs.record_exists('nonexistent2') is False


async def test_record_exists_after_purge(kvs: KeyValueStore) -> None:
    """Test that record_exists returns False after purging the store."""
    # Set some values
    await kvs.set_value('key1', 'value1')
    await kvs.set_value('key2', 'value2')

    # Verify they exist
    assert await kvs.record_exists('key1') is True
    assert await kvs.record_exists('key2') is True

    # Purge the store
    await kvs.purge()

    # Should no longer exist
    assert await kvs.record_exists('key1') is False
    assert await kvs.record_exists('key2') is False


async def test_open_with_alias(
    storage_backend: StorageBackend,
) -> None:
    """Test opening key-value stores with alias parameter for NDU functionality."""
    # Create key-value stores with different aliases
    kvs_1 = await KeyValueStore.open(
        alias='test_alias_1',
        storage_backend=storage_backend,
    )
    kvs_2 = await KeyValueStore.open(
        alias='test_alias_2',
        storage_backend=storage_backend,
    )

    # Verify they have different IDs but no names (unnamed)
    assert kvs_1.id != kvs_2.id
    assert kvs_1.name is None
    assert kvs_2.name is None

    # Add different data to each
    await kvs_1.set_value('source', 'alias_1')
    await kvs_2.set_value('source', 'alias_2')

    # Verify data isolation
    value_1 = await kvs_1.get_value('source')
    value_2 = await kvs_2.get_value('source')

    assert value_1 == 'alias_1'
    assert value_2 == 'alias_2'

    # Clean up
    await kvs_1.drop()
    await kvs_2.drop()


async def test_alias_caching(
    storage_backend: StorageBackend,
) -> None:
    """Test that key-value stores with same alias return same instance (cached)."""
    # Open kvs with alias
    kvs_1 = await KeyValueStore.open(
        alias='cache_test',
        storage_backend=storage_backend,
    )

    # Open again with same alias
    kvs_2 = await KeyValueStore.open(
        alias='cache_test',
        storage_backend=storage_backend,
    )

    # Should be same instance
    assert kvs_1 is kvs_2
    assert kvs_1.id == kvs_2.id

    # Clean up
    await kvs_1.drop()


async def test_alias_with_id_error(
    storage_backend: StorageBackend,
) -> None:
    """Test that providing both alias and id raises error."""
    with pytest.raises(
        ValueError,
        match=r'Only one of "id", "name", "alias" can be specified, but following arguments '
        r'were specified: "id", "alias".',
    ):
        await KeyValueStore.open(
            id='some-id',
            alias='some-alias',
            storage_backend=storage_backend,
        )


async def test_alias_with_name_error(
    storage_backend: StorageBackend,
) -> None:
    """Test that providing both alias and name raises error."""
    with pytest.raises(
        ValueError,
        match=r'Only one of "id", "name", "alias" can be specified, but following arguments '
        r'were specified: "name", "alias".',
    ):
        await KeyValueStore.open(
            name='some-name',
            alias='some-alias',
            storage_backend=storage_backend,
        )


async def test_alias_with_special_characters(
    storage_backend: StorageBackend,
) -> None:
    """Test alias functionality with special characters."""
    special_aliases = [
        'alias-with-dashes',
        'alias_with_underscores',
        'alias.with.dots',
        'alias123with456numbers',
        'CamelCaseAlias',
    ]

    stores = []
    for alias in special_aliases:
        kvs = await KeyValueStore.open(
            alias=alias,
            storage_backend=storage_backend,
        )
        stores.append(kvs)

        # Add data with the alias as identifier
        await kvs.set_value('alias_used', alias)
        await kvs.set_value('test', 'special_chars')

    # Verify all work correctly
    for i, kvs in enumerate(stores):
        assert await kvs.get_value('alias_used') == special_aliases[i]
        assert await kvs.get_value('test') == 'special_chars'

    # Clean up
    for kvs in stores:
        await kvs.drop()


async def test_alias_key_operations(
    storage_backend: StorageBackend,
) -> None:
    """Test that key operations work correctly with alias stores."""
    kvs = await KeyValueStore.open(
        alias='key_ops_test',
        storage_backend=storage_backend,
    )

    # Test setting multiple keys
    test_data = {
        'key1': {'data': 'value1', 'number': 1},
        'key2': 'simple string value',
        'key3': [1, 2, 3, 4, 5],
        'key4': None,
    }

    for key, value in test_data.items():
        await kvs.set_value(key, value)

    # Test getting all keys
    keys = await kvs.list_keys()
    key_names = [k.key for k in keys]
    assert len(keys) == 4
    for key in test_data:
        assert key in key_names

    # Test record_exists
    for key in test_data:
        assert await kvs.record_exists(key) is True
    assert await kvs.record_exists('nonexistent') is False

    # Test iteration
    collected_keys = [key async for key in kvs.iterate_keys()]
    assert len(collected_keys) == 4

    # Test deletion
    await kvs.delete_value('key2')
    assert await kvs.record_exists('key2') is False
    assert await kvs.get_value('key2') is None

    # Verify other keys still exist
    remaining_keys = await kvs.list_keys()
    assert len(remaining_keys) == 3

    # Clean up
    await kvs.drop()


async def test_named_vs_alias_conflict_detection(
    storage_backend: StorageBackend,
) -> None:
    """Test that conflicts between named and alias storages are detected."""
    # Test 1: Create named storage first, then try alias with same name
    named_kvs = await KeyValueStore.open(name='conflict-test', storage_backend=storage_backend)
    assert named_kvs.name == 'conflict-test'

    # Try to create alias with same name - should raise error
    with pytest.raises(ValueError, match=r'Cannot create alias storage "conflict-test".*already exists'):
        await KeyValueStore.open(alias='conflict-test', storage_backend=storage_backend)

    # Clean up
    await named_kvs.drop()

    # Test 2: Create alias first, then try named with same name
    alias_kvs = await KeyValueStore.open(alias='conflict-test2', storage_backend=storage_backend)
    assert alias_kvs.name is None  # Alias storages have no name

    # Try to create named with same name - should raise error
    with pytest.raises(ValueError, match=r'Cannot create named storage "conflict-test2".*already exists'):
        await KeyValueStore.open(name='conflict-test2', storage_backend=storage_backend)

    # Clean up
    await alias_kvs.drop()

    # Test 3: Different names should work fine
    named_kvs_ok = await KeyValueStore.open(name='different-name', storage_backend=storage_backend)
    alias_kvs_ok = await KeyValueStore.open(alias='different-alias', storage_backend=storage_backend)

    assert named_kvs_ok.name == 'different-name'
    assert alias_kvs_ok.name is None

    # Clean up
    await named_kvs_ok.drop()
    await alias_kvs_ok.drop()


async def test_alias_parameter(
    storage_backend: StorageBackend,
) -> None:
    """Test key-value store creation and operations with alias parameter."""
    # Create kvs with alias
    alias_kvs = await KeyValueStore.open(
        alias='test_alias',
        storage_backend=storage_backend,
    )

    # Verify alias kvs properties
    assert alias_kvs.id is not None
    assert alias_kvs.name is None  # Alias storages should be unnamed

    # Test data operations
    await alias_kvs.set_value('test_key', {'type': 'alias', 'value': 1})
    value = await alias_kvs.get_value('test_key')
    assert value['type'] == 'alias'

    await alias_kvs.drop()


async def test_alias_vs_named_isolation(
    storage_backend: StorageBackend,
) -> None:
    """Test that alias and named key-value stores with same identifier are isolated."""
    # Create named kvs
    named_kvs = await KeyValueStore.open(
        name='test-identifier',
        storage_backend=storage_backend,
    )

    # Verify named kvs
    assert named_kvs.name == 'test-identifier'
    await named_kvs.set_value('type', 'named')

    # Clean up named kvs first
    await named_kvs.drop()

    # Now create alias kvs with same identifier (should work after cleanup)
    alias_kvs = await KeyValueStore.open(
        alias='test_identifier',
        storage_backend=storage_backend,
    )

    # Should be different instance
    assert alias_kvs.name is None
    await alias_kvs.set_value('type', 'alias')

    # Verify alias data
    alias_value = await alias_kvs.get_value('type')
    assert alias_value == 'alias'

    await alias_kvs.drop()


async def test_default_vs_alias_default_equivalence(
    storage_backend: StorageBackend,
) -> None:
    """Test that default key-value store and alias='default' are equivalent."""
    # Open default kvs
    default_kvs = await KeyValueStore.open(
        storage_backend=storage_backend,
    )

    alias_default_kvs = await KeyValueStore.open(
        alias=StorageInstanceManager._DEFAULT_STORAGE_ALIAS,
        storage_backend=storage_backend,
    )

    # Should be the same
    assert default_kvs.id == alias_default_kvs.id
    assert default_kvs.name is None
    assert alias_default_kvs.name is None

    # Data should be shared
    await default_kvs.set_value('source', 'default')
    value = await alias_default_kvs.get_value('source')
    assert value == 'default'

    await default_kvs.drop()


async def test_multiple_alias_isolation(
    storage_backend: StorageBackend,
) -> None:
    """Test that different aliases create separate key-value stores."""
    kvs_stores = []

    for i in range(3):
        kvs = await KeyValueStore.open(
            alias=f'alias_{i}',
            storage_backend=storage_backend,
        )
        await kvs.set_value('alias', f'alias_{i}')
        await kvs.set_value('index', i)
        kvs_stores.append(kvs)

    # All should be different
    for i in range(3):
        for j in range(i + 1, 3):
            assert kvs_stores[i].id != kvs_stores[j].id

    # Verify data isolation
    for i, kvs in enumerate(kvs_stores):
        alias_value = await kvs.get_value('alias')
        index_value = await kvs.get_value('index')
        assert alias_value == f'alias_{i}'
        # For memory storage, value is preserved as int; for filesystem it's converted to string
        assert index_value == i or index_value == str(i)
        await kvs.drop()


async def test_purge_on_start_enabled(storage_backend: StorageBackend) -> None:
    """Test purge behavior when purge_on_start=True: named storages retain data, unnamed storages are purged."""

    # Skip this test for memory storage since it doesn't persist data between backend instances.
    if isinstance(storage_backend, MemoryStorageBackend):
        raise pytest.skip.Exception('Memory storage does not persist data between backend instances.')

    configuration = Configuration(purge_on_start=True)

    # First, create all storage types with purge enabled and add data.
    default_kvs = await KeyValueStore.open(
        storage_backend=storage_backend,
        configuration=configuration,
    )

    alias_kvs = await KeyValueStore.open(
        alias='purge-test-alias',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    named_kvs = await KeyValueStore.open(
        name='purge-test-named',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    await default_kvs.set_value(key='data', value='should_be_purged')
    await alias_kvs.set_value(key='data', value='should_be_purged')
    await named_kvs.set_value(key='data', value='should_persist')

    # Verify data was added
    default_data = await default_kvs.get_value(key='data')
    alias_data = await alias_kvs.get_value(key='data')
    named_data = await named_kvs.get_value(key='data')

    assert default_data == 'should_be_purged'
    assert alias_data == 'should_be_purged'
    assert named_data == 'should_persist'

    # Verify that default and alias storages are unnamed
    default_metadata = await default_kvs.get_metadata()
    alias_metadata = await alias_kvs.get_metadata()
    named_metadata = await named_kvs.get_metadata()

    assert default_metadata.name is None
    assert alias_metadata.name is None
    assert named_metadata.name == 'purge-test-named'

    # Clear storage cache to simulate "reopening" storages
    service_locator.storage_instance_manager.clear_cache()

    # Now "reopen" all storages
    default_kvs_2 = await KeyValueStore.open(
        storage_backend=storage_backend,
        configuration=configuration,
    )
    alias_kvs_2 = await KeyValueStore.open(
        alias='purge-test-alias',
        storage_backend=storage_backend,
        configuration=configuration,
    )
    named_kvs_2 = await KeyValueStore.open(
        name='purge-test-named',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    # Check the data after purge
    default_data_after = await default_kvs_2.get_value(key='data')
    alias_data_after = await alias_kvs_2.get_value(key='data')
    named_data_after = await named_kvs_2.get_value(key='data')

    # Unnamed storages (alias and default) should be purged (data removed)
    assert default_data_after is None
    assert alias_data_after is None

    # Named storage should retain data (not purged)
    assert named_data_after == 'should_persist'

    # Clean up
    await named_kvs_2.drop()
    await alias_kvs_2.drop()
    await default_kvs_2.drop()


async def test_purge_on_start_disabled(storage_backend: StorageBackend) -> None:
    """Test purge behavior when purge_on_start=False: all storages retain data regardless of type."""

    # Skip this test for memory storage since it doesn't persist data between backend instances.
    if isinstance(storage_backend, MemoryStorageBackend):
        raise pytest.skip.Exception('Memory storage does not persist data between backend instances.')

    configuration = Configuration(purge_on_start=False)

    # First, create all storage types with purge disabled and add data.
    default_kvs = await KeyValueStore.open(
        storage_backend=storage_backend,
        configuration=configuration,
    )

    alias_kvs = await KeyValueStore.open(
        alias='purge-test-alias',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    named_kvs = await KeyValueStore.open(
        name='purge-test-named',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    await default_kvs.set_value('data', 'should_persist')
    await alias_kvs.set_value('data', 'should_persist')
    await named_kvs.set_value('data', 'should_persist')

    # Verify data was added
    default_data = await default_kvs.get_value('data')
    alias_data = await alias_kvs.get_value('data')
    named_data = await named_kvs.get_value('data')

    assert default_data == 'should_persist'
    assert alias_data == 'should_persist'
    assert named_data == 'should_persist'

    # Clear storage cache to simulate "reopening" storages
    service_locator.storage_instance_manager.clear_cache()

    # Now "reopen" all storages
    default_kvs_2 = await KeyValueStore.open(
        storage_backend=storage_backend,
        configuration=configuration,
    )
    alias_kvs_2 = await KeyValueStore.open(
        alias='purge-test-alias',
        storage_backend=storage_backend,
        configuration=configuration,
    )
    named_kvs_2 = await KeyValueStore.open(
        name='purge-test-named',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    # Check the data after reopen
    default_data_after = await default_kvs_2.get_value('data')
    alias_data_after = await alias_kvs_2.get_value('data')
    named_data_after = await named_kvs_2.get_value('data')

    # All storages should retain data when purge is disabled
    assert default_data_after == 'should_persist'
    assert alias_data_after == 'should_persist'
    assert named_data_after == 'should_persist'

    # Clean up
    await named_kvs_2.drop()
    await alias_kvs_2.drop()
    await default_kvs_2.drop()


async def test_name_default_not_allowed(storage_backend: StorageBackend) -> None:
    """Test that storage can't have default alias as name, to prevent collisions with unnamed storage alias."""
    with pytest.raises(
        ValueError,
        match=f'Storage name cannot be "{StorageInstanceManager._DEFAULT_STORAGE_ALIAS}" as '
        f'it is reserved for default alias.',
    ):
        await KeyValueStore.open(name=StorageInstanceManager._DEFAULT_STORAGE_ALIAS, storage_backend=storage_backend)


@pytest.mark.parametrize(
    ('name', 'is_valid'),
    [
        pytest.param('F', True, id='single-char'),
        pytest.param('7', True, id='single-digit'),
        pytest.param('FtghdfseySds', True, id='mixed-case'),
        pytest.param('125673450', True, id='all-digits'),
        pytest.param('Ft2134Sfe0O1hf', True, id='mixed-alphanumeric'),
        pytest.param('name-with-dashes', True, id='dashes'),
        pytest.param('1-value', True, id='number-start'),
        pytest.param('value-1', True, id='number-end'),
        pytest.param('test-1-value', True, id='number-middle'),
        pytest.param('test-------value', True, id='multiple-dashes'),
        pytest.param('test-VALUES-test', True, id='multiple-cases'),
        pytest.param('name_with_underscores', False, id='underscores'),
        pytest.param('name with spaces', False, id='spaces'),
        pytest.param('-test', False, id='dashes-start'),
        pytest.param('test-', False, id='dashes-end'),
        pytest.param('../outside', False, id='parent-ref'),
        pytest.param('with/slash', False, id='slash'),
    ],
)
async def test_validate_name(storage_backend: StorageBackend, name: str, *, is_valid: bool) -> None:
    """Test name validation logic."""
    if is_valid:
        # Should not raise
        dataset = await KeyValueStore.open(name=name, storage_backend=storage_backend)
        assert dataset.name == name
        await dataset.drop()
    else:
        with pytest.raises(ValueError, match=rf'Invalid storage name "{name}".*'):
            await KeyValueStore.open(name=name, storage_backend=storage_backend)


@pytest.mark.parametrize(
    ('alias', 'is_valid'),
    [
        pytest.param('valid-alias', True, id='dashes'),
        pytest.param('alias_with_underscores', True, id='underscores'),
        pytest.param('alias.with.dots', True, id='dots'),
        pytest.param('CamelCaseAlias', True, id='mixed-case'),
        pytest.param('../outside', False, id='parent-ref'),
        pytest.param('..', False, id='bare-parent'),
        pytest.param('.', False, id='bare-current'),
        pytest.param('nested/alias', False, id='slash'),
        pytest.param('back\\slash', False, id='backslash'),
    ],
)
async def test_validate_alias(storage_backend: StorageBackend, alias: str, *, is_valid: bool) -> None:
    """Test alias validation logic, including rejection of values that would resolve outside the storage dir."""
    if is_valid:
        # Should not raise.
        kvs = await KeyValueStore.open(alias=alias, storage_backend=storage_backend)
        await kvs.drop()
    else:
        with pytest.raises(ValueError, match=r'Invalid storage alias'):
            await KeyValueStore.open(alias=alias, storage_backend=storage_backend)


@pytest.mark.parametrize(
    'tested_storage_backend_class',
    [
        pytest.param(MemoryStorageBackend, id='tested-memory-storage-backend'),
        pytest.param(FileSystemStorageBackend, id='tested-file-system-storage-backend'),
        pytest.param(SqlStorageBackend, id='tested-sql-storage-backend'),
    ],
)
@pytest.mark.parametrize(
    'global_storage_backend_class',
    [
        pytest.param(MemoryStorageBackend, id='global-memory-storage-backend'),
        pytest.param(FileSystemStorageBackend, id='global-file-system-storage-backend'),
        pytest.param(SqlStorageBackend, id='global-sql-storage-backend'),
    ],
)
async def test_get_auto_saved_value_various_global_backends(
    tmp_path: Path,
    tested_storage_backend_class: type[StorageBackend],
    global_storage_backend_class: type[StorageBackend],
) -> None:
    """Ensure that persistence is working for all backends regardless of what is set in service locator."""
    tested_storage_backend = tested_storage_backend_class()
    global_storage_backend = global_storage_backend_class()

    service_locator.set_configuration(
        Configuration(
            storage_dir=str(tmp_path),
            purge_on_start=True,
        )
    )
    service_locator.set_storage_backend(global_storage_backend)

    kvs = await KeyValueStore.open(storage_backend=tested_storage_backend)
    values_kvs = {'key': 'some_value'}
    test_key = 'test_key'

    autosaved_value_kvs = await kvs.get_auto_saved_value(test_key)
    assert autosaved_value_kvs == {}
    autosaved_value_kvs.update(values_kvs)
    await kvs.persist_autosaved_values()

    assert await kvs.get_value(test_key) == autosaved_value_kvs


async def test_record_with_noascii_chars(kvs: KeyValueStore) -> None:
    """Test storing and retrieving a record with non-ASCII characters."""
    init_value = {
        'record_1': 'Supermaxi El Jardín',
        'record_2': 'záznam dva',
        'record_3': '記録三',
    }
    key = 'non_ascii_key'

    # Save the record in the key-value store
    await kvs.set_value(key, init_value)

    # Get the record and verify
    value = await kvs.get_value(key)
    assert value is not None
    assert value == init_value


async def test_persist_autosaved_values_with_concurrent_new_key(
    kvs: KeyValueStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test persisting autosaved values while adding a new autosaved key."""
    await kvs.get_auto_saved_value('existing')

    # Park the persist loop mid-iteration by blocking the underlying write, then insert a new key.
    persist_entered = asyncio.Event()
    release_persist = asyncio.Event()
    original_set_value = kvs.set_value

    async def blocking_set_value(*args: Any, **kwargs: Any) -> None:
        persist_entered.set()
        await asyncio.wait_for(release_persist.wait(), timeout=5)
        await original_set_value(*args, **kwargs)

    monkeypatch.setattr(kvs, 'set_value', blocking_set_value)

    persist_task = asyncio.create_task(kvs.persist_autosaved_values())
    await asyncio.wait_for(persist_entered.wait(), timeout=5)

    insert_started = asyncio.Event()

    async def insert_autosaved_value() -> None:
        insert_started.set()
        await kvs.get_auto_saved_value('added-during-persist')

    insert_task = asyncio.create_task(insert_autosaved_value())
    await asyncio.wait_for(insert_started.wait(), timeout=5)
    release_persist.set()

    # Should not raise `RuntimeError: dictionary changed size during iteration`.
    await asyncio.wait_for(asyncio.gather(persist_task, insert_task), timeout=5)


async def test_purge_with_concurrent_new_autosaved_key(
    kvs: KeyValueStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An autosaved key added during a purge stays cached after it."""
    await kvs.get_auto_saved_value('existing')

    # Park the purge in the last save of the existing value by blocking the underlying write, then insert a new key.
    purge_entered = asyncio.Event()
    release_purge = asyncio.Event()
    original_set_value = kvs.set_value

    async def blocking_set_value(*args: Any, **kwargs: Any) -> None:
        purge_entered.set()
        await asyncio.wait_for(release_purge.wait(), timeout=5)
        await original_set_value(*args, **kwargs)

    monkeypatch.setattr(kvs, 'set_value', blocking_set_value)

    purge_task = asyncio.create_task(kvs.purge())
    await asyncio.wait_for(purge_entered.wait(), timeout=5)

    insert_started = asyncio.Event()

    async def insert_autosaved_value() -> Any:
        insert_started.set()
        return await kvs.get_auto_saved_value('added-during-purge')

    insert_task = asyncio.create_task(insert_autosaved_value())
    await asyncio.wait_for(insert_started.wait(), timeout=5)
    release_purge.set()

    _, added_value = await asyncio.wait_for(asyncio.gather(purge_task, insert_task), timeout=5)

    assert await kvs.get_auto_saved_value('added-during-purge') is added_value


async def test_get_auto_saved_value_retries_cancelled_load(kvs: KeyValueStore, monkeypatch: pytest.MonkeyPatch) -> None:
    """After a call cancelled during the load, the next `get_auto_saved_value` returns the stored record."""
    await kvs.set_value('state', {'counter': 42})
    get_value = kvs.get_value
    load_started = asyncio.Event()

    async def hanging_get_value(*_args: Any, **_kwargs: Any) -> None:
        load_started.set()
        await asyncio.sleep(3600)

    monkeypatch.setattr(kvs, 'get_value', AsyncMock(side_effect=hanging_get_value))
    load_task = asyncio.create_task(kvs.get_auto_saved_value('state'))
    await load_started.wait()
    load_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await load_task

    monkeypatch.setattr(kvs, 'get_value', get_value)

    assert await kvs.get_auto_saved_value('state') == {'counter': 42}


async def test_get_auto_saved_value_keeps_invalid_record(kvs: KeyValueStore) -> None:
    """A stored value that isn't a mapping makes `get_auto_saved_value` raise and isn't overwritten."""
    await kvs.set_value('state', [1, 2, 3])

    with pytest.raises(ValidationError):
        await kvs.get_auto_saved_value('state')

    await kvs.persist_autosaved_values()

    assert await kvs.get_value('state') == [1, 2, 3]
    with pytest.raises(ValidationError):
        await kvs.get_auto_saved_value('state')


async def test_set_value_stores_snapshot(kvs: KeyValueStore) -> None:
    """Mutating a value after setting it doesn't change the stored value."""
    value: dict[str, Any] = {'key': 'value', 'nested': {'list': [1, 2]}}
    await kvs.set_value('test-key', value)

    value['key'] = 'changed'
    value['nested']['list'].append(3)

    assert await kvs.get_value('test-key') == {'key': 'value', 'nested': {'list': [1, 2]}}


async def test_mutating_read_value_does_not_change_stored_value(kvs: KeyValueStore) -> None:
    """Mutating a value returned by `get_value` doesn't change the stored value."""
    await kvs.set_value('test-key', {'key': 'value'})

    value = await kvs.get_value('test-key')
    value['key'] = 'changed'

    assert await kvs.get_value('test-key') == {'key': 'value'}


async def _emit_persist_state() -> None:
    event_manager = service_locator.get_event_manager()
    async with event_manager:
        event_manager.emit(event=Event.PERSIST_STATE, event_data=EventPersistStateData(is_migrating=False))
        await event_manager.wait_for_all_listeners_to_complete()


async def test_purge_drops_autosaved_values(kvs: KeyValueStore) -> None:
    """A purge drops the autosaved values, so neither the next save nor the next read brings them back."""
    autosaved_value = await kvs.get_auto_saved_value('state', {'count': 0})
    autosaved_value['count'] = 1

    await kvs.purge()
    await kvs.persist_autosaved_values()
    await _emit_persist_state()

    assert await kvs.get_value('state') is None
    assert await kvs.get_auto_saved_value('state', {'count': 0}) == {'count': 0}


async def test_drop_drops_autosaved_values(storage_backend: StorageBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    """A drop drops the autosaved values, so no later save writes them to the dropped store."""
    kvs = await KeyValueStore.open(name='drop-test', storage_backend=storage_backend)
    autosaved_value = await kvs.get_auto_saved_value('state', {'count': 0})
    await kvs.drop()

    set_value = AsyncMock()
    monkeypatch.setattr(kvs, 'set_value', set_value)
    autosaved_value['count'] = 1
    await kvs.persist_autosaved_values()
    await _emit_persist_state()

    set_value.assert_not_called()


async def test_purge_with_concurrent_get_auto_saved_value(kvs: KeyValueStore, monkeypatch: pytest.MonkeyPatch) -> None:
    """A `get_auto_saved_value` call made during a purge doesn't load the value that is being purged."""
    autosaved_value = await kvs.get_auto_saved_value('state', {'count': 0})
    autosaved_value['count'] = 1

    purge_started = asyncio.Event()
    release_purge = asyncio.Event()
    backend_purge = kvs._backend.purge

    async def blocking_purge() -> None:
        purge_started.set()
        await asyncio.wait_for(release_purge.wait(), timeout=5)
        await backend_purge()

    monkeypatch.setattr(kvs._backend, 'purge', AsyncMock(side_effect=blocking_purge))

    purge_task = asyncio.create_task(kvs.purge())
    await asyncio.wait_for(purge_started.wait(), timeout=5)

    # The read gets time to load the record while the purge is parked.
    read_task = asyncio.create_task(kvs.get_auto_saved_value('state', {'count': 0}))
    await asyncio.wait([read_task], timeout=0.1)
    assert not read_task.done()
    release_purge.set()
    await purge_task

    assert await read_task == {'count': 0}


@pytest.mark.parametrize('operation', [pytest.param('purge', id='purge'), pytest.param('drop', id='drop')])
async def test_failed_purge_or_drop_keeps_autosaved_values(
    kvs: KeyValueStore, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    """A purge or drop that the storage backend rejects leaves the autosaved values saved on `PERSIST_STATE`."""
    autosaved_value = await kvs.get_auto_saved_value('state', {'count': 0})
    purge_or_drop = getattr(kvs, operation)

    with monkeypatch.context() as failing_backend:
        failing_backend.setattr(kvs._backend, operation, AsyncMock(side_effect=NotImplementedError))
        with pytest.raises(NotImplementedError):
            await purge_or_drop()

    autosaved_value['count'] = 1
    await _emit_persist_state()

    assert await kvs.get_value('state') == {'count': 1}
    assert await kvs.get_auto_saved_value('state') is autosaved_value


async def test_failed_drop_keeps_store_cached(
    kvs: KeyValueStore, storage_backend: StorageBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A drop that the storage backend rejects leaves the store cached, so opening it again returns the same store."""
    with monkeypatch.context() as failing_backend:
        failing_backend.setattr(kvs._backend, 'drop', AsyncMock(side_effect=NotImplementedError))
        with pytest.raises(NotImplementedError):
            await kvs.drop()

    assert await KeyValueStore.open(storage_backend=storage_backend) is kvs


async def test_failed_purge_with_invalid_autosaved_record(kvs: KeyValueStore, monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed purge raises the storage backend's error when an autosaved value with an invalid record is cached."""
    await kvs.set_value('state', [1, 2, 3])
    with pytest.raises(ValidationError):
        await kvs.get_auto_saved_value('state')

    monkeypatch.setattr(kvs._backend, 'purge', AsyncMock(side_effect=NotImplementedError))
    with pytest.raises(NotImplementedError):
        await kvs.purge()


@pytest.mark.parametrize('operation', [pytest.param('purge', id='purge'), pytest.param('drop', id='drop')])
async def test_cancelled_purge_or_drop_keeps_autosaved_values(
    kvs: KeyValueStore, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    """A purge or drop cancelled during the last save of an autosaved value leaves it saved on `PERSIST_STATE`."""
    autosaved_value = await kvs.get_auto_saved_value('state', {'count': 0})
    save_started = asyncio.Event()

    async def hanging_set_value(*_args: Any, **_kwargs: Any) -> None:
        save_started.set()
        await asyncio.sleep(3600)

    purge_or_drop = getattr(kvs, operation)

    with monkeypatch.context() as hanging_save:
        hanging_save.setattr(kvs, 'set_value', AsyncMock(side_effect=hanging_set_value))
        task = asyncio.create_task(purge_or_drop())
        await asyncio.wait_for(save_started.wait(), timeout=5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    autosaved_value['count'] = 1
    await _emit_persist_state()

    assert await kvs.get_value('state') == {'count': 1}
