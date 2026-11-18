from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fakeredis import FakeAsyncRedis
from redis.asyncio.client import Pipeline
from redis.exceptions import RedisError

from crawlee.configuration import Configuration
from crawlee.storage_backends import RedisStorageBackend
from crawlee.storage_backends._redis import RedisKeyValueStoreBackend
from crawlee.storage_backends._redis._utils import await_redis_response

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterator


@pytest.fixture
async def kvs_backend(
    redis_client: FakeAsyncRedis,
    suppress_user_warning: None,  # noqa: ARG001
) -> AsyncGenerator[RedisKeyValueStoreBackend, None]:
    """A fixture for a Redis KVS backend."""
    backend = await RedisStorageBackend(redis=redis_client).create_kvs_backend(
        name='test_kvs',
    )
    yield backend
    await backend.drop()


async def test_base_keys_creation(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that Redis KVS backend creates proper keys."""
    metadata = await kvs_backend.get_metadata()
    name = await await_redis_response(kvs_backend.redis.hget('key_value_stores:id_to_name', metadata.id))

    assert name is not None
    assert (name.decode() if isinstance(name, bytes) else name) == 'test_kvs'

    kvs_id = await await_redis_response(kvs_backend.redis.hget('key_value_stores:name_to_id', 'test_kvs'))

    assert kvs_id is not None
    assert (kvs_id.decode() if isinstance(kvs_id, bytes) else kvs_id) == metadata.id

    metadata_data = await await_redis_response(kvs_backend.redis.json().get('key_value_stores:test_kvs:metadata'))

    assert isinstance(metadata_data, dict)
    assert metadata_data['id'] == metadata.id


async def test_value_record_creation_and_content(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that values are properly persisted to records with correct content and metadata."""
    test_key = 'test-key'
    test_value = 'Hello, world!'
    await kvs_backend.set_value(key=test_key, value=test_value)

    # Check if the records were created
    records_key = 'key_value_stores:test_kvs:items'
    records_items_metadata = 'key_value_stores:test_kvs:metadata_items'
    record_exists = await await_redis_response(kvs_backend.redis.hexists(records_key, test_key))
    metadata_exists = await await_redis_response(kvs_backend.redis.hexists(records_items_metadata, test_key))
    assert record_exists is True
    assert metadata_exists is True

    # Check record content
    content = await await_redis_response(kvs_backend.redis.hget(records_key, test_key))
    content = content.decode() if isinstance(content, bytes) else content
    assert content == test_value

    # Check record metadata
    record_metadata = await await_redis_response(kvs_backend.redis.hget(records_items_metadata, test_key))
    assert record_metadata is not None
    assert isinstance(record_metadata, (str, bytes))
    metadata = json.loads(record_metadata)

    # Check record metadata
    assert metadata['key'] == test_key
    assert metadata['contentType'] == 'text/plain; charset=utf-8'
    assert metadata['size'] == len(test_value.encode('utf-8'))

    # Verify retrieval works correctly
    check_value = await kvs_backend.get_value(key=test_key)
    assert check_value is not None
    assert check_value.value == test_value


async def test_binary_data_persistence(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that binary data is stored correctly without corruption."""
    test_key = 'test-binary'
    test_value = b'\x00\x01\x02\x03\x04'
    records_key = 'key_value_stores:test_kvs:items'
    records_items_metadata = 'key_value_stores:test_kvs:metadata_items'
    await kvs_backend.set_value(key=test_key, value=test_value)

    # Verify binary file exists
    record_exists = await await_redis_response(kvs_backend.redis.hexists(records_key, test_key))
    metadata_exists = await await_redis_response(kvs_backend.redis.hexists(records_items_metadata, test_key))
    assert record_exists is True
    assert metadata_exists is True

    # Verify binary content is preserved
    content = await await_redis_response(kvs_backend.redis.hget(records_key, test_key))
    assert content == test_value

    # Verify retrieval works correctly
    record = await kvs_backend.get_value(key=test_key)
    assert record is not None
    assert record.value == test_value
    assert record.content_type == 'application/octet-stream'


async def test_json_serialization_to_record(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that JSON objects are properly serialized to records."""
    test_key = 'test-json'
    test_value = {'name': 'John', 'age': 30, 'items': [1, 2, 3]}
    await kvs_backend.set_value(key=test_key, value=test_value)

    # Check if record content is valid JSON
    records_key = 'key_value_stores:test_kvs:items'
    record = await await_redis_response(kvs_backend.redis.hget(records_key, test_key))
    assert record is not None
    assert isinstance(record, (str, bytes))
    assert json.loads(record) == test_value


async def test_records_deletion_on_value_delete(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that deleting a value removes its records from Redis."""
    test_key = 'test-delete'
    test_value = 'Delete me'
    records_key = 'key_value_stores:test_kvs:items'
    records_items_metadata = 'key_value_stores:test_kvs:metadata_items'

    # Set a value
    await kvs_backend.set_value(key=test_key, value=test_value)

    # Verify records exist
    record_exists = await await_redis_response(kvs_backend.redis.hexists(records_key, test_key))
    metadata_exists = await await_redis_response(kvs_backend.redis.hexists(records_items_metadata, test_key))
    assert record_exists is True
    assert metadata_exists is True

    # Delete the value
    await kvs_backend.delete_value(key=test_key)

    # Verify files were deleted
    record_exists = await await_redis_response(kvs_backend.redis.hexists(records_key, test_key))
    metadata_exists = await await_redis_response(kvs_backend.redis.hexists(records_items_metadata, test_key))
    assert record_exists is False
    assert metadata_exists is False


async def test_drop_removes_keys(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that drop removes the entire store directory from disk."""
    await kvs_backend.set_value(key='test', value='test-value')

    metadata = await kvs_backend.get_metadata()
    name = await await_redis_response(kvs_backend.redis.hget('key_value_stores:id_to_name', metadata.id))
    kvs_id = await await_redis_response(kvs_backend.redis.hget('key_value_stores:name_to_id', 'test_kvs'))
    items = await await_redis_response(kvs_backend.redis.hgetall('key_value_stores:test_kvs:items'))
    metadata_items = await await_redis_response(kvs_backend.redis.hgetall('key_value_stores:test_kvs:metadata_items'))

    assert name is not None
    assert (name.decode() if isinstance(name, bytes) else name) == 'test_kvs'
    assert kvs_id is not None
    assert (kvs_id.decode() if isinstance(kvs_id, bytes) else kvs_id) == metadata.id
    assert items is not None
    assert items != {}
    assert metadata_items is not None
    assert metadata_items != {}

    # Drop the store
    await kvs_backend.drop()

    name = await await_redis_response(kvs_backend.redis.hget('key_value_stores:id_to_name', metadata.id))
    kvs_id = await await_redis_response(kvs_backend.redis.hget('key_value_stores:name_to_id', 'test_kvs'))
    items = await await_redis_response(kvs_backend.redis.hgetall('key_value_stores:test_kvs:items'))
    metadata_items = await await_redis_response(kvs_backend.redis.hgetall('key_value_stores:test_kvs:metadata_items'))
    assert name is None
    assert kvs_id is None
    assert items == {}
    assert metadata_items == {}


async def test_metadata_record_updates(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that read/write operations properly update metadata file timestamps."""
    # Record initial timestamps
    metadata = await kvs_backend.get_metadata()
    initial_created = metadata.created_at
    initial_accessed = metadata.accessed_at
    initial_modified = metadata.modified_at

    # Wait a moment to ensure timestamps can change
    await asyncio.sleep(0.01)

    # Perform a read operation
    await kvs_backend.get_value(key='nonexistent')

    # Verify accessed timestamp was updated
    metadata = await kvs_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at > initial_accessed
    assert metadata.modified_at == initial_modified

    accessed_after_read = metadata.accessed_at

    # Wait a moment to ensure timestamps can change
    await asyncio.sleep(0.01)

    # Perform a write operation
    await kvs_backend.set_value(key='test', value='test-value')

    # Verify modified timestamp was updated
    metadata = await kvs_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.modified_at > initial_modified
    assert metadata.accessed_at > accessed_after_read


async def test_error_handling_on_set_failure(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that set_value properly handles Redis errors and retries."""
    mock_pipe = MagicMock()
    mock_pipe.execute = AsyncMock(side_effect=RedisError('connection lost'))

    mock_pipeline_ctx = MagicMock()
    mock_pipeline_ctx.__aenter__ = AsyncMock(return_value=mock_pipe)
    mock_pipeline_ctx.__aexit__ = AsyncMock(return_value=None)

    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock) as mock_sleep,
        patch.object(kvs_backend.redis, 'pipeline', return_value=mock_pipeline_ctx),
        pytest.raises(RedisError),
    ):
        await kvs_backend.set_value(key='test', value='test-value')

    # Verify that retry logic was attempted
    assert mock_sleep.call_count == 2  # Assuming default max_attempts=3


async def test_set_value_does_not_retry_on_unexpected_exception(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that set_value does not retry on unexpected exceptions."""
    mock_pipe = MagicMock()
    mock_pipe.execute = AsyncMock(side_effect=ValueError('unexpected error'))

    mock_pipeline_ctx = MagicMock()
    mock_pipeline_ctx.__aenter__ = AsyncMock(return_value=mock_pipe)
    mock_pipeline_ctx.__aexit__ = AsyncMock(return_value=None)

    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock) as mock_sleep,
        patch.object(kvs_backend.redis, 'pipeline', return_value=mock_pipeline_ctx),
        pytest.raises(ValueError, match='unexpected error'),
    ):
        await kvs_backend.set_value(key='test', value='test-value')

    # Verify that retry logic was not attempted
    assert mock_sleep.call_count == 0


async def test_get_value_none_record(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that `get_value` returns a record, not `None`, for a stored `None` value."""
    await kvs_backend.set_value(key='key', value=None)

    record = await kvs_backend.get_value(key='key')

    assert record is not None
    assert record.value is None
    assert record.content_type == 'application/x-none'


async def test_get_value_during_rewrite(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that `get_value` returns the metadata and value of one write when another client rewrites the record."""
    await kvs_backend.set_value(key='key', value='text')
    other_backend = await RedisStorageBackend(redis=kvs_backend.redis).create_kvs_backend(name='test_kvs')
    update_metadata = kvs_backend._update_metadata

    async def rewrite_record(*args: Any, **kwargs: Any) -> None:
        await other_backend.set_value(key='key', value=b'\x00\x01', content_type='application/octet-stream')
        await update_metadata(*args, **kwargs)

    # `get_value` updates the access time while it reads the record, so another client rewrites the record there.
    with (
        patch.object(kvs_backend.redis, 'hget', side_effect=AssertionError('the record must be read in one MULTI')),
        patch.object(kvs_backend, '_update_metadata', side_effect=rewrite_record),
    ):
        record = await kvs_backend.get_value(key='key')

    assert record is not None
    assert record.content_type == 'application/octet-stream'
    assert record.value == b'\x00\x01'


@pytest.fixture
def hmget() -> Iterator[MagicMock]:
    """Wrap the Redis pipeline `hmget` in a mock that records the calls while still performing them."""
    with patch.object(Pipeline, 'hmget', autospec=True, side_effect=Pipeline.hmget) as mock:
        yield mock


def hmget_keys(hmget: MagicMock, hash_key: str) -> list[list[str]]:
    return [list(call.args[2]) for call in hmget.call_args_list if call.args[1] == hash_key]


async def test_iterate_entries_reads_values_in_batches(
    kvs_backend: RedisKeyValueStoreBackend, hmget: MagicMock
) -> None:
    """Test that `iterate_entries` fetches values with batched HMGET calls instead of `get_value` per key."""
    await kvs_backend.set_value(key='a-json', value={'nested': [1, 2]})
    await kvs_backend.set_value(key='b-text', value='plain text')
    await kvs_backend.set_value(key='c-bytes', value=b'\x00\x01binary', content_type='application/octet-stream')
    await kvs_backend.set_value(key='d-none', value=None)

    with patch.object(kvs_backend, 'get_value', side_effect=AssertionError('get_value must not be called')):
        records = [record async for record in kvs_backend.iterate_entries()]

    assert [record.key for record in records] == ['a-json', 'b-text', 'c-bytes', 'd-none']
    assert [record.value for record in records] == [{'nested': [1, 2]}, 'plain text', b'\x00\x01binary', None]
    assert records[0].content_type.startswith('application/json')
    assert records[1].content_type.startswith('text/plain')
    assert records[2].content_type == 'application/octet-stream'

    # All values fit in a single batch.
    assert hmget_keys(hmget, kvs_backend._items_key) == [['a-json', 'b-text', 'c-bytes', 'd-none']]


async def test_iterate_entries_batches_are_bounded_by_key_count(
    kvs_backend: RedisKeyValueStoreBackend, hmget: MagicMock
) -> None:
    """Test that `iterate_entries` splits the HMGET calls when a batch reaches the maximum number of keys."""
    for i in range(5):
        await kvs_backend.set_value(key=f'key{i}', value=f'value{i}')

    with patch.object(type(kvs_backend), '_ITERATE_ENTRIES_BATCH_MAX_KEYS', 2):
        records = [record async for record in kvs_backend.iterate_entries()]

    assert [(record.key, record.value) for record in records] == [(f'key{i}', f'value{i}') for i in range(5)]
    assert hmget_keys(hmget, kvs_backend._items_key) == [['key0', 'key1'], ['key2', 'key3'], ['key4']]


async def test_iterate_entries_batches_are_bounded_by_size(
    kvs_backend: RedisKeyValueStoreBackend, hmget: MagicMock
) -> None:
    """Test that `iterate_entries` splits the HMGET calls by the record sizes known from the metadata.

    A record larger than the limit is still fetched, but alone in its batch.
    """
    await kvs_backend.set_value(key='small1', value='ab')
    await kvs_backend.set_value(key='small2', value='cd')
    await kvs_backend.set_value(key='large', value='x' * 100)
    await kvs_backend.set_value(key='small3', value='ef')

    with patch.object(type(kvs_backend), '_ITERATE_ENTRIES_BATCH_MAX_BYTES', 10):
        records = [record async for record in kvs_backend.iterate_entries()]

    assert [record.key for record in records] == ['large', 'small1', 'small2', 'small3']
    assert hmget_keys(hmget, kvs_backend._items_key) == [['large'], ['small1', 'small2', 'small3']]


async def test_iterate_entries_with_exclusive_start_key_and_limit(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that `iterate_entries` applies `exclusive_start_key` and `limit`."""
    for i in range(6):
        await kvs_backend.set_value(key=f'key{i}', value=f'value{i}')

    with patch.object(kvs_backend, 'get_value', side_effect=AssertionError('get_value must not be called')):
        records = [record async for record in kvs_backend.iterate_entries(exclusive_start_key='key1', limit=3)]

    assert [(record.key, record.value) for record in records] == [
        ('key2', 'value2'),
        ('key3', 'value3'),
        ('key4', 'value4'),
    ]


async def test_iterate_entries_skips_value_deleted_after_listing(
    kvs_backend: RedisKeyValueStoreBackend, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that `iterate_entries` silently skips a record whose value is gone by the time its batch is fetched."""
    await kvs_backend.set_value(key='kept', value='a')
    await kvs_backend.set_value(key='removed', value='b')
    await await_redis_response(kvs_backend.redis.hdel(kvs_backend._items_key, 'removed'))

    with caplog.at_level('WARNING'):
        records = [record async for record in kvs_backend.iterate_entries()]

    assert [(record.key, record.value) for record in records] == [('kept', 'a')]
    assert 'missing' not in caplog.text


async def test_iterate_entries_rewritten_after_listing(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that `iterate_entries` returns the current metadata and value of a record rewritten after listing."""
    await kvs_backend.set_value(key='a', value='first')
    await kvs_backend.set_value(key='b', value='text')

    with (
        patch.object(type(kvs_backend), '_ITERATE_ENTRIES_BATCH_MAX_KEYS', 1),
        patch.object(kvs_backend.redis, 'hmget', side_effect=AssertionError('the records must be read in one MULTI')),
    ):
        entries = kvs_backend.iterate_entries()
        # Lists both records and fetches the batch with the first one.
        await anext(entries)
        await kvs_backend.set_value(key='b', value={'rewritten': True})
        records = [record async for record in entries]

    assert [(record.key, record.value) for record in records] == [('b', {'rewritten': True})]
    assert records[0].content_type.startswith('application/json')


async def test_iterate_entries_empty_store(kvs_backend: RedisKeyValueStoreBackend) -> None:
    """Test that `iterate_entries` on an empty store yields nothing."""
    records = [record async for record in kvs_backend.iterate_entries()]

    assert records == []


async def test_decoding_redis_client_is_rejected(suppress_user_warning: None) -> None:  # noqa: ARG001
    """Test that reading values through a Redis client created with `decode_responses=True` raises a clear error."""
    storage_backend = RedisStorageBackend(redis=FakeAsyncRedis(decode_responses=True))
    kvs_backend = await storage_backend.create_kvs_backend(name='decoding_kvs')
    await kvs_backend.set_value(key='key', value='value')

    with pytest.raises(TypeError, match='decode_responses'):
        await kvs_backend.get_value(key='key')

    with pytest.raises(TypeError, match='decode_responses'):
        _ = [record async for record in kvs_backend.iterate_entries()]


async def test_lost_race_uses_existing_id(
    redis_client: FakeAsyncRedis,
    monkeypatch: pytest.MonkeyPatch,
    suppress_user_warning: None,  # noqa: ARG001
) -> None:
    """A client that loses the race to create a store opens it under the ID of the store that won."""
    configuration = Configuration(purge_on_start=False)
    storage_backend = RedisStorageBackend(redis=redis_client)
    winner = await storage_backend.create_kvs_backend(name='raced', configuration=configuration)
    winner_id = (await winner.get_metadata()).id

    original_lookup = RedisKeyValueStoreBackend._get_metadata_by_name

    async def lookup(name: str, redis: FakeAsyncRedis, *, with_wait: bool = False) -> dict | None:
        # The first lookup comes before the other client created the store, so it finds nothing.
        if lookup_mock.await_count == 1:
            return None
        return await original_lookup(name, redis, with_wait=with_wait)

    lookup_mock = AsyncMock(side_effect=lookup)
    monkeypatch.setattr(RedisKeyValueStoreBackend, '_get_metadata_by_name', staticmethod(lookup_mock))
    loser = await storage_backend.create_kvs_backend(name='raced', configuration=configuration)
    await loser.drop()

    assert await await_redis_response(redis_client.hget('key_value_stores:id_to_name', winner_id)) is None


async def test_lost_race_without_metadata_raises(
    redis_client: FakeAsyncRedis,
    monkeypatch: pytest.MonkeyPatch,
    suppress_user_warning: None,  # noqa: ARG001
) -> None:
    """A client that loses the race to create a store raises when the metadata of the store that won never appears."""
    configuration = Configuration(purge_on_start=False)
    storage_backend = RedisStorageBackend(redis=redis_client)
    await storage_backend.create_kvs_backend(name='raced', configuration=configuration)

    monkeypatch.setattr(RedisKeyValueStoreBackend, '_get_metadata_by_name', staticmethod(AsyncMock(return_value=None)))

    with pytest.raises(RuntimeError, match=r'did not appear in time'):
        await storage_backend.create_kvs_backend(name='raced', configuration=configuration)
