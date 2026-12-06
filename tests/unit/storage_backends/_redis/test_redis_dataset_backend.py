from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta
from importlib.util import find_spec
from itertools import chain, repeat
from typing import TYPE_CHECKING, Any
from unittest.mock import DEFAULT, AsyncMock, Mock, patch

import pytest
from fakeredis import FakeAsyncRedis
from redis.exceptions import RedisError, ResponseError

from crawlee.storage_backends import RedisStorageBackend
from crawlee.storage_backends._redis import _backend_mixin, _dataset_backend
from crawlee.storage_backends._redis._utils import await_redis_response

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from crawlee.storage_backends._redis import RedisDatasetBackend


# The Redis dataset backend runs Lua scripts, which `fakeredis` executes only with `lupa` installed.
pytestmark = pytest.mark.skipif(find_spec('lupa') is None, reason='`lupa` is not installed')


@pytest.fixture
async def dataset_backend(
    redis_client: FakeAsyncRedis,
    suppress_user_warning: None,  # noqa: ARG001
) -> AsyncGenerator[RedisDatasetBackend, None]:
    """A fixture for a Redis dataset backend."""
    backend = await RedisStorageBackend(redis=redis_client).create_dataset_backend(
        name='test_dataset',
    )
    yield backend
    await backend.drop()


async def test_base_keys_creation(dataset_backend: RedisDatasetBackend) -> None:
    """Test that Redis dataset backend creates proper keys."""
    metadata = await dataset_backend.get_metadata()
    name = await await_redis_response(dataset_backend.redis.hget('datasets:id_to_name', metadata.id))

    assert name is not None
    assert (name.decode() if isinstance(name, bytes) else name) == 'test_dataset'

    dataset_id = await await_redis_response(dataset_backend.redis.hget('datasets:name_to_id', 'test_dataset'))

    assert dataset_id is not None
    assert (dataset_id.decode() if isinstance(dataset_id, bytes) else dataset_id) == metadata.id

    # The items hash exists only once an item is pushed.
    assert await await_redis_response(dataset_backend.redis.exists('datasets:test_dataset:items')) == 0

    metadata_data = await await_redis_response(dataset_backend.redis.json().get('datasets:test_dataset:metadata'))

    assert isinstance(metadata_data, dict)
    assert metadata_data['id'] == metadata.id


async def test_record_and_content_verification(dataset_backend: RedisDatasetBackend) -> None:
    """Test that data is properly persisted to Redis with correct content."""
    item = {'key': 'value', 'number': 42}
    await dataset_backend.push_data([item])

    # Verify metadata record
    metadata = await dataset_backend.get_metadata()
    assert metadata.item_count == 1
    assert metadata.created_at is not None
    assert metadata.modified_at is not None
    assert metadata.accessed_at is not None

    # Verify records in Redis
    stored_items = await await_redis_response(dataset_backend.redis.hgetall('datasets:test_dataset:items'))
    assert {int(number): json.loads(value) for number, value in stored_items.items()} == {1: item}

    # Test multiple records
    items = [{'id': 1, 'name': 'Item 1'}, {'id': 2, 'name': 'Item 2'}, {'id': 3, 'name': 'Item 3'}]
    await dataset_backend.push_data(items)

    stored_items = await await_redis_response(dataset_backend.redis.hgetall('datasets:test_dataset:items'))
    assert {int(number): json.loads(value) for number, value in stored_items.items()} == {
        1: item,
        2: items[0],
        3: items[1],
        4: items[2],
    }


async def test_drop_removes_records(dataset_backend: RedisDatasetBackend) -> None:
    """Test that dropping a dataset removes all records from Redis."""
    await dataset_backend.push_data([{'test': 'data'}])

    metadata = await dataset_backend.get_metadata()
    name = await await_redis_response(dataset_backend.redis.hget('datasets:id_to_name', metadata.id))
    dataset_id = await await_redis_response(dataset_backend.redis.hget('datasets:name_to_id', 'test_dataset'))
    item_count = await await_redis_response(dataset_backend.redis.hlen('datasets:test_dataset:items'))

    assert name is not None
    assert (name.decode() if isinstance(name, bytes) else name) == 'test_dataset'
    assert dataset_id is not None
    assert (dataset_id.decode() if isinstance(dataset_id, bytes) else dataset_id) == metadata.id
    assert item_count == 1

    # Drop the dataset
    await dataset_backend.drop()

    # Verify removal of all records
    name_after_drop = await await_redis_response(dataset_backend.redis.hget('datasets:id_to_name', metadata.id))
    dataset_id_after_drop = await await_redis_response(
        dataset_backend.redis.hget('datasets:name_to_id', 'test_dataset')
    )
    items_after_drop = await await_redis_response(dataset_backend.redis.exists('datasets:test_dataset:items'))

    assert name_after_drop is None
    assert dataset_id_after_drop is None
    assert items_after_drop == 0


async def test_drop_preserves_sibling_index_entries(
    dataset_backend: RedisDatasetBackend,
    redis_client: FakeAsyncRedis,
) -> None:
    """Test that dropping a dataset does not wipe the shared index entries of other datasets."""
    storage_backend = RedisStorageBackend(redis=redis_client)
    sibling_backend = await storage_backend.create_dataset_backend(name='sibling_dataset')
    sibling_metadata = await sibling_backend.get_metadata()

    await dataset_backend.drop()

    # The sibling's entries in the shared id_to_name and name_to_id hashes must remain intact.
    sibling_name = await await_redis_response(redis_client.hget('datasets:id_to_name', sibling_metadata.id))
    sibling_id = await await_redis_response(redis_client.hget('datasets:name_to_id', 'sibling_dataset'))

    assert sibling_name is not None
    assert (sibling_name.decode() if isinstance(sibling_name, bytes) else sibling_name) == 'sibling_dataset'
    assert sibling_id is not None
    assert (sibling_id.decode() if isinstance(sibling_id, bytes) else sibling_id) == sibling_metadata.id

    # Opening the sibling by ID must still work.
    reopened = await storage_backend.create_dataset_backend(id=sibling_metadata.id)
    assert (await reopened.get_metadata()).id == sibling_metadata.id


async def test_metadata_record_updates(dataset_backend: RedisDatasetBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    """A read stamps `accessed_at` at most every 5 s, and a push stamps both times at once."""
    clock = Mock()
    monkeypatch.setattr(_backend_mixin, 'datetime', clock)
    monkeypatch.setattr(_dataset_backend, 'datetime', clock)

    # Opening the storage stamps an access too, so the clock starts after its interval. `get_metadata()` reads the
    # record before stamping its own access, so it reports the earlier stamps.
    read_time = datetime.now(UTC) + timedelta(seconds=5)
    clock.now.return_value = read_time
    metadata = await dataset_backend.get_metadata()
    initial_created = metadata.created_at
    initial_modified = metadata.modified_at

    clock.now.return_value = read_time + timedelta(seconds=4)
    await dataset_backend.get_data()

    metadata = await dataset_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at == read_time
    assert metadata.modified_at == initial_modified

    next_read_time = read_time + timedelta(seconds=5)
    clock.now.return_value = next_read_time
    await dataset_backend.get_data()

    metadata = await dataset_backend.get_metadata()
    assert metadata.accessed_at == next_read_time

    # The second push comes within the interval of the first, but it updates the item count anyway. The read after
    # them comes within the interval of the pushes.
    clock.now.return_value = next_read_time + timedelta(seconds=4)
    await dataset_backend.push_data([{'new': 'item'}])
    push_time = next_read_time + timedelta(seconds=5)
    clock.now.return_value = push_time
    await dataset_backend.push_data([{'new': 'item'}])
    clock.now.return_value = push_time + timedelta(seconds=4)
    await dataset_backend.get_data()

    metadata = await dataset_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at == push_time
    assert metadata.modified_at == push_time


async def test_retried_read_records_accessed_at(
    dataset_backend: RedisDatasetBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read retried after a failed script call stamps `accessed_at`."""
    clock = Mock()
    monkeypatch.setattr(_backend_mixin, 'datetime', clock)
    monkeypatch.setattr(_dataset_backend, 'datetime', clock)

    # Opening the storage stamps an access too, so the clock starts after its interval.
    read_time = datetime.now(UTC) + timedelta(seconds=5)
    clock.now.return_value = read_time

    script_effects = chain([RedisError('connection lost')], repeat(DEFAULT))
    get_items_script = Mock(side_effect=script_effects, wraps=dataset_backend._get_items_script)
    monkeypatch.setattr(dataset_backend, '_get_items_script', get_items_script)
    with patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock):
        await dataset_backend.get_data()

    metadata = await dataset_backend.get_metadata()
    assert metadata.accessed_at == read_time


async def test_error_handling_on_push_failure(dataset_backend: RedisDatasetBackend) -> None:
    """Test that push_data properly handles Redis errors and retries."""
    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock) as mock_sleep,
        patch.object(dataset_backend, '_push_items_script', AsyncMock(side_effect=RedisError('connection lost'))),
        pytest.raises(RedisError),
    ):
        await dataset_backend.push_data([{'test': 'data'}])

    # Verify that retry logic was attempted
    assert mock_sleep.call_count == 2  # Assuming default max_attempts=3


async def test_push_data_does_not_retry_on_unexpected_exception(dataset_backend: RedisDatasetBackend) -> None:
    """Test that push_data does not retry on unexpected exceptions."""
    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock) as mock_sleep,
        patch.object(dataset_backend, '_push_items_script', AsyncMock(side_effect=ValueError('unexpected error'))),
        pytest.raises(ValueError, match='unexpected error'),
    ):
        await dataset_backend.push_data([{'test': 'data'}])

    # Verify that retry logic was not attempted
    assert mock_sleep.call_count == 0


async def test_push_data_retries_chunk_alone(
    dataset_backend: RedisDatasetBackend,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A push calls the script per chunk and retries a failed chunk alone, so earlier chunks aren't stored again."""
    monkeypatch.setattr(dataset_backend, '_PUSH_CHUNK_SIZE', 2)
    script_effects = chain([DEFAULT, RedisError('connection lost')], repeat(DEFAULT))
    push_script = Mock(side_effect=script_effects, wraps=dataset_backend._push_items_script)
    monkeypatch.setattr(dataset_backend, '_push_items_script', push_script)

    with patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock):
        await dataset_backend.push_data([{'id': i} for i in range(1, 6)])

    # Three chunks and one retry of the second.
    assert push_script.call_count == 4
    page = await dataset_backend.get_data()
    assert page.items == [{'id': i} for i in range(1, 6)]


async def test_push_and_get_over_unpack_limit(dataset_backend: RedisDatasetBackend) -> None:
    """A push and a read of more items than Lua in Redis can unpack in one call store and return them all."""
    # 9000 items need more `HSET` and `HMGET` arguments than Lua in Redis can unpack in one call.
    items = [{'id': i} for i in range(9000)]

    await dataset_backend.push_data(items)

    page = await dataset_backend.get_data()
    assert page.items == items


async def test_items_array_from_v1_raises(dataset_backend: RedisDatasetBackend) -> None:
    """Items that v1 stored as a RedisJSON array raise on a push and a read, and the push keeps the item count."""
    await await_redis_response(dataset_backend.redis.json().set('datasets:test_dataset:items', '$', [{'id': 1}]))
    await await_redis_response(dataset_backend.redis.json().set('datasets:test_dataset:metadata', '$.item_count', 1))

    with patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock):
        with pytest.raises(ResponseError):
            await dataset_backend.push_data([{'id': 2}])

        with pytest.raises(ResponseError):
            await dataset_backend.get_data()

    metadata = await dataset_backend.get_metadata()
    assert metadata.item_count == 1


@pytest.mark.parametrize(
    'stored_item',
    [
        pytest.param('"text"', id='text'),
        pytest.param(None, id='missing'),
    ],
)
@pytest.mark.parametrize(
    ('options', 'expected_items', 'expected_count'),
    [
        pytest.param({}, [{'id': 1}, {'id': 3}, {'id': 4}], 4, id='ascending'),
        pytest.param({'desc': True, 'limit': 3}, [{'id': 4}, {'id': 3}], 3, id='descending'),
    ],
)
async def test_get_data_skips_non_dict_item(
    dataset_backend: RedisDatasetBackend,
    caplog: pytest.LogCaptureFixture,
    *,
    options: dict[str, Any],
    expected_items: list[dict[str, int]],
    expected_count: int,
    stored_item: str | None,
) -> None:
    """A non-dict or missing item is skipped with a warning that names its number, and `count` counts it."""
    await dataset_backend.push_data([{'id': 1}, {'id': 2}, {'id': 3}, {'id': 4}])
    # The second item is replaced with `stored_item`, or deleted when it's `None`.
    if stored_item is None:
        await await_redis_response(dataset_backend.redis.hdel('datasets:test_dataset:items', '2'))
    else:
        await await_redis_response(dataset_backend.redis.hset('datasets:test_dataset:items', '2', stored_item))

    with caplog.at_level(logging.WARNING):
        page = await dataset_backend.get_data(**options)

    assert page.items == expected_items
    assert page.count == expected_count
    assert page.total == 4
    assert 'Dataset item 2 in datasets:test_dataset:items is not a dict, skipping' in caplog.text


async def test_decoding_redis_client_reads_items(suppress_user_warning: None) -> None:  # noqa: ARG001
    """A Redis client created with `decode_responses=True` reads the pushed items back."""
    storage_backend = RedisStorageBackend(redis=FakeAsyncRedis(decode_responses=True))
    dataset_backend = await storage_backend.create_dataset_backend(name='decoding_dataset')
    items = [{'id': 1, 'city': 'Z\u00fcrich'}, {'id': 2, 'city': 'Kyiv'}]
    await dataset_backend.push_data(items)

    page = await dataset_backend.get_data()

    assert page.items == items


async def test_closed_backend_skips_scripts(
    redis_client: FakeAsyncRedis,
    suppress_user_warning: None,  # noqa: ARG001
) -> None:
    """A dataset of a closed backend raises before its scripts push or read any item."""
    async with RedisStorageBackend(redis=redis_client) as storage_backend:
        dataset_backend = await storage_backend.create_dataset_backend(name='closed_dataset')

    with pytest.raises(RuntimeError, match=r'RedisStorageBackend is closed'):
        await dataset_backend.push_data([{'id': 1}])

    with pytest.raises(RuntimeError, match=r'RedisStorageBackend is closed'):
        await dataset_backend.get_data()

    assert await await_redis_response(redis_client.exists('datasets:closed_dataset:items')) == 0
