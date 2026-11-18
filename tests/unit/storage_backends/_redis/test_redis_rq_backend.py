from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from importlib.util import find_spec
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
from redis.exceptions import RedisError

from crawlee import Request
from crawlee.storage_backends import RedisStorageBackend
from crawlee.storage_backends._redis import _backend_mixin
from crawlee.storage_backends._redis._utils import await_redis_response

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from fakeredis import FakeAsyncRedis
    from redis.commands.core import AsyncScript

    from crawlee.storage_backends._redis import RedisRequestQueueBackend


# The Redis RQ backend runs Lua scripts, which `fakeredis` executes only with `lupa` installed.
pytestmark = pytest.mark.skipif(find_spec('lupa') is None, reason='`lupa` is not installed')


def _lose_first_reply(script: AsyncScript | None) -> AsyncMock:
    """Wrap a Lua script so that its first call runs on the server, but raises as if the reply were lost."""
    assert script is not None
    lossy_script = AsyncMock()

    async def run_script(*args: Any, **kwargs: Any) -> Any:
        result = await script(*args, **kwargs)
        if lossy_script.await_count == 1:
            raise RedisError('connection lost')
        return result

    lossy_script.side_effect = run_script
    return lossy_script


MODULE = 'crawlee.storage_backends._redis._request_queue_backend'


async def get_blocked_until(rq_backend: RedisRequestQueueBackend, request: Request) -> int:
    """Read the lock expiry of an in-progress request, in milliseconds."""
    in_progress = await await_redis_response(rq_backend.redis.hget(rq_backend._in_progress_key, request.unique_key))
    assert in_progress is not None
    return json.loads(in_progress)['blocked_until_timestamp']


@pytest.fixture(params=[pytest.param('default', id='default'), pytest.param('bloom', id='bloom')])
async def rq_backend(
    redis_client: FakeAsyncRedis,
    request: pytest.FixtureRequest,
    suppress_user_warning: None,  # noqa: ARG001
) -> AsyncGenerator[RedisRequestQueueBackend, None]:
    """A fixture for a Redis RQ backend."""
    backend = await RedisStorageBackend(redis=redis_client, queue_dedup_strategy=request.param).create_rq_backend(
        name='test_request_queue'
    )
    yield backend
    await backend.drop()


async def test_base_keys_creation(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that Redis RQ backend creates proper keys."""

    metadata = await rq_backend.get_metadata()
    name = await await_redis_response(rq_backend.redis.hget('request_queues:id_to_name', metadata.id))

    assert name is not None
    assert (name.decode() if isinstance(name, bytes) else name) == 'test_request_queue'

    kvs_id = await await_redis_response(rq_backend.redis.hget('request_queues:name_to_id', 'test_request_queue'))

    assert kvs_id is not None
    assert (kvs_id.decode() if isinstance(kvs_id, bytes) else kvs_id) == metadata.id

    if rq_backend._dedup_strategy == 'bloom':
        added_bf = await await_redis_response(
            rq_backend.redis.exists('request_queues:test_request_queue:added_bloom_filter')
        )
        assert added_bf == 1

        handled_bf = await await_redis_response(
            rq_backend.redis.exists('request_queues:test_request_queue:handled_bloom_filter')
        )
        assert handled_bf == 1

    metadata_data = await await_redis_response(
        rq_backend.redis.json().get('request_queues:test_request_queue:metadata')
    )

    assert isinstance(metadata_data, dict)
    assert metadata_data['id'] == metadata.id


async def test_request_records_persistence(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that requests are properly persisted to Redis."""
    requests = [
        Request.from_url('https://example.com/1'),
        Request.from_url('https://example.com/2'),
        Request.from_url('https://example.com/3'),
    ]

    await rq_backend.add_batch_of_requests(requests)

    # Verify request records are created
    request_queue_response = await await_redis_response(
        rq_backend.redis.lmpop(1, 'request_queues:test_request_queue:queue', direction='left', count=10)
    )
    assert request_queue_response is not None
    assert isinstance(request_queue_response, list)
    request_keys = request_queue_response[1]
    assert isinstance(request_keys, list)
    assert len(request_keys) == 3

    # Verify actual request file content
    requests_records_data = await await_redis_response(
        rq_backend.redis.hgetall('request_queues:test_request_queue:data')
    )
    assert isinstance(requests_records_data, dict)

    for key in request_keys:
        request_data = json.loads(requests_records_data[key])
        assert 'url' in request_data
        assert request_data['url'].startswith('https://example.com/')


async def test_drop_removes_records(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that drop removes all request records from Redis."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])

    rq_queue = 'request_queues:test_request_queue:queue'
    rq_data = 'request_queues:test_request_queue:data'
    added_bf = 'request_queues:test_request_queue:added_bloom_filter'
    handled_bf = 'request_queues:test_request_queue:handled_bloom_filter'
    pending_set = 'request_queues:test_request_queue:pending_set'
    handled_set = 'request_queues:test_request_queue:handled_set'
    metadata_key = 'request_queues:test_request_queue:metadata'

    metadata = await rq_backend.get_metadata()
    name = await await_redis_response(rq_backend.redis.hget('request_queues:id_to_name', metadata.id))

    assert name is not None
    assert (name.decode() if isinstance(name, bytes) else name) == 'test_request_queue'

    rq_id = await await_redis_response(rq_backend.redis.hget('request_queues:name_to_id', 'test_request_queue'))
    assert rq_id is not None
    assert rq_id.decode() if isinstance(rq_id, bytes) else rq_id

    rq_queue_exists = await await_redis_response(rq_backend.redis.exists(rq_queue))
    rq_data_exists = await await_redis_response(rq_backend.redis.exists(rq_data))
    metadata_exists = await await_redis_response(rq_backend.redis.exists(metadata_key))
    assert rq_queue_exists == 1
    assert rq_data_exists == 1
    assert metadata_exists == 1

    if rq_backend._dedup_strategy == 'bloom':
        added_bf_exists = await await_redis_response(rq_backend.redis.exists(added_bf))
        handled_bf_exists = await await_redis_response(rq_backend.redis.exists(handled_bf))
        assert added_bf_exists == 1
        assert handled_bf_exists == 1
    elif rq_backend._dedup_strategy == 'default':
        pending_set_exists = await await_redis_response(rq_backend.redis.exists(pending_set))
        handled_set_exists = await await_redis_response(rq_backend.redis.exists(handled_set))
        assert pending_set_exists == 1
        # No requests marked as handled
        assert handled_set_exists == 0

    # Drop the request queue
    await rq_backend.drop()

    # Verify removal of all records
    name_after_drop = await await_redis_response(rq_backend.redis.hget('request_queues:id_to_name', metadata.id))
    rq_id_after_drop = await await_redis_response(
        rq_backend.redis.hget('request_queues:name_to_id', 'test_request_queue')
    )
    rq_queue_exists = await await_redis_response(rq_backend.redis.exists(rq_queue))
    rq_data_exists = await await_redis_response(rq_backend.redis.exists(rq_data))
    metadata_exists = await await_redis_response(rq_backend.redis.exists(metadata_key))
    assert name_after_drop is None
    assert rq_id_after_drop is None
    assert rq_queue_exists == 0
    assert rq_data_exists == 0
    assert metadata_exists == 0

    if rq_backend._dedup_strategy == 'bloom':
        added_bf_exists = await await_redis_response(rq_backend.redis.exists(added_bf))
        handled_bf_exists = await await_redis_response(rq_backend.redis.exists(handled_bf))
        assert added_bf_exists == 0
        assert handled_bf_exists == 0
    elif rq_backend._dedup_strategy == 'default':
        pending_set_exists = await await_redis_response(rq_backend.redis.exists(pending_set))
        handled_set_exists = await await_redis_response(rq_backend.redis.exists(handled_set))
        assert pending_set_exists == 0
        assert handled_set_exists == 0


async def test_metadata_record_updates(rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fetching bumps only `accessed_at`, adding requests bumps `modified_at` too, and `created_at` never changes."""
    metadata = await rq_backend.get_metadata()
    initial_created = metadata.created_at
    initial_modified = metadata.modified_at

    # Stamp the metadata updates from a controlled clock, so the checks don't depend on the wall clock resolution.
    clock = Mock()
    monkeypatch.setattr(_backend_mixin, 'datetime', clock)

    read_time = metadata.accessed_at + timedelta(seconds=1)
    clock.now.return_value = read_time
    await rq_backend.fetch_next_request()

    # `get_metadata()` reads the record before stamping its own access, so it reports the fetch's stamp.
    metadata = await rq_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at == read_time
    assert metadata.modified_at == initial_modified

    write_time = read_time + timedelta(seconds=1)
    clock.now.return_value = write_time
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])

    metadata = await rq_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at == write_time
    assert metadata.modified_at == write_time

    # An add of a request already in the queue stamps both times too.
    duplicate_time = write_time + timedelta(seconds=1)
    clock.now.return_value = duplicate_time
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])

    metadata = await rq_backend.get_metadata()
    assert metadata.accessed_at == duplicate_time
    assert metadata.modified_at == duplicate_time


async def test_get_request(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that get_request works correctly."""
    requests = [
        Request.from_url('https://example.com/1'),
        Request.from_url('https://example.com/2'),
        Request.from_url('https://example.com/3'),
    ]

    added_requests = await rq_backend.add_batch_of_requests(requests)
    assert len(added_requests.processed_requests) == 3

    for req in requests:
        fetched_request = await rq_backend.get_request(req.unique_key)
        assert fetched_request is not None
        assert fetched_request.unique_key == req.unique_key
        assert fetched_request.url == req.url

    # Test fetching a non-existent request
    non_existent = await rq_backend.get_request('non-existent-id')
    assert non_existent is None


async def test_deduplication(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that request deduplication works correctly."""
    requests = [
        Request.from_url('https://example.com/1'),
        Request.from_url('https://example.com/1'),
        Request.from_url('https://example.com/3'),
    ]

    await rq_backend.add_batch_of_requests(requests)

    # Verify only unique requests are added
    metadata = await rq_backend.get_metadata()
    assert metadata.pending_request_count == 2
    assert metadata.total_request_count == 2

    # Fetch requests and verify order
    request1 = await rq_backend.fetch_next_request()
    assert request1 is not None
    assert request1 == requests[0]

    # Fetch the next request, which should skip the duplicate
    request2 = await rq_backend.fetch_next_request()
    assert request2 is not None
    assert request2 == requests[2]

    # Verify no more requests are available
    request3 = await rq_backend.fetch_next_request()
    assert request3 is None


async def test_error_handling_on_get_metadata_failure(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that get_metadata properly handles Redis errors and retries."""
    mock_pipe = MagicMock()
    mock_pipe.execute = AsyncMock(side_effect=RedisError('connection lost'))

    mock_pipeline_ctx = MagicMock()
    mock_pipeline_ctx.__aenter__ = AsyncMock(return_value=mock_pipe)
    mock_pipeline_ctx.__aexit__ = AsyncMock(return_value=None)

    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock) as mock_sleep,
        patch.object(rq_backend.redis, 'pipeline', return_value=mock_pipeline_ctx),
        pytest.raises(RedisError),
    ):
        await rq_backend.get_metadata()

    # Verify that retry logic was attempted
    assert mock_sleep.call_count == 2  # Assuming default max_attempts=3


async def test_get_metadata_does_not_retry_on_unexpected_exception(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that get_metadata does not retry on unexpected exceptions."""
    mock_pipe = MagicMock()
    mock_pipe.execute = AsyncMock(side_effect=ValueError('unexpected error'))

    mock_pipeline_ctx = MagicMock()
    mock_pipeline_ctx.__aenter__ = AsyncMock(return_value=mock_pipe)
    mock_pipeline_ctx.__aexit__ = AsyncMock(return_value=None)

    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock) as mock_sleep,
        patch.object(rq_backend.redis, 'pipeline', return_value=mock_pipeline_ctx),
        pytest.raises(ValueError, match='unexpected error'),
    ):
        await rq_backend.get_metadata()

    # Verify that retry logic was not attempted
    assert mock_sleep.call_count == 0


async def test_mark_request_as_handled_concurrent_no_double_decrement(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that concurrent calls to mark_request_as_handled decrement pending_request_count exactly once."""
    request = Request.from_url('https://example.com/concurrent')
    await rq_backend.add_batch_of_requests([request])

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    results = await asyncio.gather(
        rq_backend.mark_request_as_handled(fetched),
        rq_backend.mark_request_as_handled(fetched),
        rq_backend.mark_request_as_handled(fetched),
        rq_backend.mark_request_as_handled(fetched),
        rq_backend.mark_request_as_handled(fetched),
    )

    successful = [result for result in results if result is not None]
    assert len(successful) == 1

    metadata = await rq_backend.get_metadata()
    assert metadata.pending_request_count == 0
    assert metadata.handled_request_count == 1


async def test_mark_sets_handled_at_on_success(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that `mark_request_as_handled` sets `handled_at` only when it marks the request, and stores it."""
    request = Request.from_url('https://example.com/handled-at')
    await rq_backend.add_batch_of_requests([request])

    assert await rq_backend.mark_request_as_handled(request) is None
    assert request.handled_at is None

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None
    assert await rq_backend.mark_request_as_handled(fetched) is not None
    assert fetched.handled_at is not None

    stored = await rq_backend.get_request(fetched.unique_key)
    assert stored is not None
    assert stored.handled_at == fetched.handled_at


async def test_failed_mark_keeps_in_progress(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that a failed `mark_request_as_handled` leaves the request in progress, so a later call can mark it."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/restore')])

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    failing_script = AsyncMock(side_effect=RedisError('connection lost'))

    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock),
        patch.object(rq_backend, '_mark_request_as_handled_script', failing_script),
        pytest.raises(RedisError),
    ):
        await rq_backend.mark_request_as_handled(fetched)

    in_progress = await await_redis_response(rq_backend.redis.hexists(rq_backend._in_progress_key, fetched.unique_key))
    assert in_progress

    assert await rq_backend.mark_request_as_handled(fetched) is not None


async def test_partial_mark_keeps_in_progress(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that a `mark_request_as_handled` script failing midway leaves the request in progress and uncounted."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/script-error')])

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    # The last dedup key of the wrong type fails the script after the data write and any earlier dedup write.
    if rq_backend._dedup_strategy == 'bloom':
        last_dedup_key = rq_backend._handled_filter_key
    else:
        last_dedup_key = rq_backend._pending_set_key
    await await_redis_response(rq_backend.redis.set(last_dedup_key, 'not a set'))

    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock),
        pytest.raises(RedisError),
    ):
        await rq_backend.mark_request_as_handled(fetched)

    in_progress = await await_redis_response(rq_backend.redis.hexists(rq_backend._in_progress_key, fetched.unique_key))
    assert in_progress

    metadata = await rq_backend.get_metadata()
    assert metadata.pending_request_count == 1
    assert metadata.handled_request_count == 0


async def test_mark_removes_in_progress_last(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that a `mark_request_as_handled` script failing on the counter update leaves the request in progress."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/metadata-error')])

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    # A metadata key of the wrong type fails the script on the counters, after the data and dedup writes.
    await await_redis_response(rq_backend.redis.set(rq_backend.metadata_key, 'not a JSON document'))

    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock),
        pytest.raises(RedisError),
    ):
        await rq_backend.mark_request_as_handled(fetched)

    in_progress = await await_redis_response(rq_backend.redis.hexists(rq_backend._in_progress_key, fetched.unique_key))
    assert in_progress


async def test_mark_writes_data_first(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that a `mark_request_as_handled` script failing on the request data doesn't report it as handled."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/data-error')])

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    # A data hash of the wrong type fails the script on its first write.
    await await_redis_response(rq_backend.redis.set(rq_backend._data_key, 'not a hash'))

    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock),
        pytest.raises(RedisError),
    ):
        await rq_backend.mark_request_as_handled(fetched)

    response = await rq_backend.add_batch_of_requests([fetched])
    assert response.processed_requests[0].was_already_handled is False


async def test_mark_lost_reply_counts_once(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that a `mark_request_as_handled` retry after a lost reply doesn't count the request again."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/lost-reply')])

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    lossy_script = _lose_first_reply(rq_backend._mark_request_as_handled_script)

    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock),
        patch.object(rq_backend, '_mark_request_as_handled_script', lossy_script),
    ):
        assert await rq_backend.mark_request_as_handled(fetched) is None

    metadata = await rq_backend.get_metadata()
    assert metadata.pending_request_count == 0
    assert metadata.handled_request_count == 1


async def test_partial_reclaim_keeps_in_progress(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that a `reclaim_request` script failing midway leaves the request in progress."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/script-error')])

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    # A queue of the wrong type fails the script on the push.
    await await_redis_response(rq_backend.redis.set(rq_backend._queue_key, 'not a list'))

    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock),
        pytest.raises(RedisError),
    ):
        await rq_backend.reclaim_request(fetched)

    in_progress = await await_redis_response(rq_backend.redis.hexists(rq_backend._in_progress_key, fetched.unique_key))
    assert in_progress


async def test_reclaim_lost_reply_queues_once(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that a `reclaim_request` retry after a lost reply doesn't put the request in the queue again."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/lost-reply')])

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    lossy_script = _lose_first_reply(rq_backend._reclaim_request_script)

    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock),
        patch.object(rq_backend, '_reclaim_request_script', lossy_script),
    ):
        assert await rq_backend.reclaim_request(fetched) is None

    queue = await await_redis_response(rq_backend.redis.lrange(rq_backend._queue_key, 0, -1))
    assert queue == [fetched.unique_key.encode()]


async def test_forefront_reclaim_served_once(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that a forefront `reclaim_request` retried after a lost reply serves the request only once."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/forefront')])

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    lossy_script = _lose_first_reply(rq_backend._reclaim_request_script)

    with (
        patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock),
        patch.object(rq_backend, '_reclaim_request_script', lossy_script),
    ):
        assert await rq_backend.reclaim_request(fetched, forefront=True) is not None

    served = await rq_backend.fetch_next_request()
    assert served is not None
    assert served.unique_key == fetched.unique_key
    assert await rq_backend.fetch_next_request() is None


async def test_forefront_reclaim_stays_blocked(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that a forefront `reclaim_request` blocks the request again, so a stale reclaim doesn't queue it."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/forefront-blocked')])

    # A negative block time makes the fetch block the request only until a moment that has already passed.
    with patch.object(rq_backend, '_block_request_time', timedelta(milliseconds=-1)):
        fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    assert await rq_backend.reclaim_request(fetched, forefront=True) is not None
    await rq_backend._reclaim_stale_requests()

    queue_length = await await_redis_response(rq_backend.redis.llen(rq_backend._queue_key))
    assert queue_length == 0


async def test_add_skips_handled_meanwhile(
    rq_backend: RedisRequestQueueBackend,
    redis_client: FakeAsyncRedis,
) -> None:
    """Test that a request another client handles after the dedup check of an add isn't queued again."""
    request = Request.from_url('https://example.com/handled-meanwhile')
    other_backend = await RedisStorageBackend(
        redis=redis_client, queue_dedup_strategy=rq_backend._dedup_strategy
    ).create_rq_backend(name='test_request_queue')

    add_script = rq_backend._add_requests_script
    assert add_script is not None

    async def handle_then_add(*args: Any, **kwargs: Any) -> Any:
        await other_backend.add_batch_of_requests([request])
        fetched = await other_backend.fetch_next_request()
        assert fetched is not None
        await other_backend.mark_request_as_handled(fetched)
        return await add_script(*args, **kwargs)

    with patch.object(rq_backend, '_add_requests_script', AsyncMock(side_effect=handle_then_add)):
        await rq_backend.add_batch_of_requests([request])

    queue_length = await await_redis_response(rq_backend.redis.llen(rq_backend._queue_key))
    assert queue_length == 0

    metadata = await rq_backend.get_metadata()
    assert metadata.pending_request_count == 0


async def test_add_lost_reply_counts_once(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that requests added by an add whose reply was lost are counted once."""
    request = Request.from_url('https://example.com/lost-reply')
    lossy_script = _lose_first_reply(rq_backend._add_requests_script)

    with patch.object(rq_backend, '_add_requests_script', lossy_script), pytest.raises(RedisError):
        await rq_backend.add_batch_of_requests([request])

    # Adding the request again finds it already in the queue.
    await rq_backend.add_batch_of_requests([request])

    metadata = await rq_backend.get_metadata()
    assert metadata.pending_request_count == 1
    assert metadata.total_request_count == 1


async def test_add_batch_over_unpack_limit(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that an add of more new requests than Lua in Redis can unpack in one call adds them all."""
    # 4000 requests make 8000 `hset` arguments, past the Lua `unpack` limit.
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(4000)]

    await rq_backend.add_batch_of_requests(requests)

    queue_length = await await_redis_response(rq_backend.redis.llen(rq_backend._queue_key))
    assert queue_length == 4000

    metadata = await rq_backend.get_metadata()
    assert metadata.pending_request_count == 4000


async def test_forefront_order_across_chunks(
    rq_backend: RedisRequestQueueBackend,
) -> None:
    """Test that a forefront add split into several script calls queues the requests as one call would."""
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(5)]

    with patch.object(rq_backend, '_MAX_BATCH_ADD_SIZE', 2):
        await rq_backend.add_batch_of_requests(requests, forefront=True)

    # One `lpush` of all keys leaves them in reverse order.
    queue = await await_redis_response(rq_backend.redis.lrange(rq_backend._queue_key, 0, -1))
    assert queue == [request.unique_key.encode() for request in reversed(requests)]


@pytest.mark.parametrize(
    'reset_method',
    [
        pytest.param('purge', id='purge'),
        pytest.param('drop', id='drop'),
    ],
)
async def test_reset_clears_fetch_cache(
    rq_backend: RedisRequestQueueBackend,
    reset_method: str,
) -> None:
    """Test that `purge` and `drop` discard requests fetched in a batch but not served yet."""
    await rq_backend.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(2)])

    # The fetch takes both requests and keeps the second one for the next call.
    assert await rq_backend.fetch_next_request() is not None

    await getattr(rq_backend, reset_method)()

    assert await rq_backend.is_empty()


@pytest.mark.parametrize(
    ('processing_times', 'expected_block_time'),
    [
        pytest.param([], timedelta(minutes=3), id='default'),
        pytest.param([timedelta(minutes=1)], timedelta(minutes=3), id='shorter keeps default'),
        pytest.param([timedelta(minutes=10)], timedelta(minutes=10), id='longer raises'),
        pytest.param([timedelta(minutes=10), timedelta(minutes=5)], timedelta(minutes=10), id='never lowered'),
    ],
)
async def test_block_follows_processing_time(
    rq_backend: RedisRequestQueueBackend,
    processing_times: list[timedelta],
    expected_block_time: timedelta,
) -> None:
    """Test that a fetched request is blocked for the longest of the default and the expected processing times."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    for processing_time in processing_times:
        await rq_backend.set_expected_request_processing_time(processing_time)

    fetch_started = datetime.now(UTC)
    request = await rq_backend.fetch_next_request()
    fetch_finished = datetime.now(UTC)
    assert request is not None

    blocked_until = await get_blocked_until(rq_backend, request)
    earliest = int((fetch_started + expected_block_time).timestamp() * 1000)
    latest = int((fetch_finished + expected_block_time).timestamp() * 1000)
    assert earliest <= blocked_until <= latest


async def test_extend_moves_lock_expiry(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that extending a held lock moves its expiry by the given delta."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    request = await rq_backend.fetch_next_request()
    assert request is not None
    blocked_until = await get_blocked_until(rq_backend, request)

    assert await rq_backend.extend_request_processing_time(request, timedelta(minutes=10)) is True
    assert await get_blocked_until(rq_backend, request) == blocked_until + 600_000


async def test_extend_after_handled(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that the lock of a handled request isn't extended."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    request = await rq_backend.fetch_next_request()
    assert request is not None
    await rq_backend.mark_request_as_handled(request)

    assert await rq_backend.extend_request_processing_time(request, timedelta(minutes=10)) is False


async def test_extend_lock_of_another_client(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a lock held by another client isn't extended."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    request = await rq_backend.fetch_next_request()
    assert request is not None
    blocked_until = await get_blocked_until(rq_backend, request)

    monkeypatch.setattr(rq_backend, 'client_key', 'another-client')

    assert await rq_backend.extend_request_processing_time(request, timedelta(minutes=10)) is False
    assert await get_blocked_until(rq_backend, request) == blocked_until


async def test_extend_expired_lock(rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a lock that has already expired isn't extended."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    request = await rq_backend.fetch_next_request()
    assert request is not None

    after_expiry = datetime.now(UTC) + timedelta(hours=1)
    monkeypatch.setattr(f'{MODULE}.datetime', Mock(now=Mock(return_value=after_expiry)))

    assert await rq_backend.extend_request_processing_time(request, timedelta(minutes=10)) is False


@pytest.mark.parametrize(
    'delta',
    [
        pytest.param(timedelta(0), id='zero'),
        pytest.param(timedelta(seconds=-1), id='negative'),
    ],
)
async def test_extend_rejects_non_positive_delta(rq_backend: RedisRequestQueueBackend, delta: timedelta) -> None:
    """Test that a lock extension must be positive."""
    with pytest.raises(ValueError, match='must be positive'):
        await rq_backend.extend_request_processing_time(Request.from_url('https://example.com/1'), delta)


async def test_closed_backend_skips_scripts(
    redis_client: FakeAsyncRedis,
    suppress_user_warning: None,  # noqa: ARG001
) -> None:
    """A queue of a closed backend raises before its scripts lock or extend any request."""
    request = Request.from_url('https://example.com/1')

    async with RedisStorageBackend(redis=redis_client) as storage_backend:
        rq_backend = await storage_backend.create_rq_backend(name='test_request_queue')
        await rq_backend.add_batch_of_requests([request])

    with pytest.raises(RuntimeError, match=r'RedisStorageBackend is closed'):
        await rq_backend.fetch_next_request()

    with pytest.raises(RuntimeError, match=r'RedisStorageBackend is closed'):
        await rq_backend.extend_request_processing_time(request, timedelta(minutes=10))

    assert await await_redis_response(redis_client.hlen(rq_backend._in_progress_key)) == 0


async def test_closed_backend_skips_fetch_cache(
    redis_client: FakeAsyncRedis,
    suppress_user_warning: None,  # noqa: ARG001
) -> None:
    """A queue of a closed backend raises instead of serving the requests it fetched earlier."""
    requests = [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]

    async with RedisStorageBackend(redis=redis_client) as storage_backend:
        rq_backend = await storage_backend.create_rq_backend(name='test_request_queue')
        await rq_backend.add_batch_of_requests(requests)
        await rq_backend.fetch_next_request()

    assert len(rq_backend._pending_fetch_cache) == 1

    with pytest.raises(RuntimeError, match=r'RedisStorageBackend is closed'):
        await rq_backend.fetch_next_request()

    with pytest.raises(RuntimeError, match=r'RedisStorageBackend is closed'):
        await rq_backend.is_empty()
