from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from importlib.util import find_spec
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
from redis.exceptions import BusyLoadingError, RedisError, ResponseError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from crawlee import Request
from crawlee.storage_backends import RedisStorageBackend
from crawlee.storage_backends._redis import _backend_mixin
from crawlee.storage_backends._redis._utils import await_redis_response
from crawlee.storages import RequestQueue

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable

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
            raise RedisConnectionError('connection lost')
        return result

    lossy_script.side_effect = run_script
    return lossy_script


async def _never_reply(**_: Any) -> None:
    """Stand in for a Lua script whose reply never comes."""
    await asyncio.Event().wait()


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
    request_keys = await await_redis_response(rq_backend.redis.zrange('request_queues:test_request_queue:queue', 0, -1))
    assert isinstance(request_keys, list)
    assert len(request_keys) == 3

    # Verify actual request file content
    requests_records_data = await await_redis_response(
        rq_backend.redis.hgetall('request_queues:test_request_queue:data')
    )
    assert isinstance(requests_records_data, dict)

    for key in request_keys:
        assert isinstance(key, bytes)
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
    """A fetch stamps `accessed_at` at most every 5 s, and an add both times at most every 5 s."""
    # Stamp the metadata updates from a controlled clock, so the checks don't depend on the wall clock resolution.
    clock = Mock()
    monkeypatch.setattr(_backend_mixin, 'datetime', clock)

    # Opening the storage stamps an access too, so the clock starts after its interval. `get_metadata()` reads the
    # record before stamping its own access, so it reports the earlier stamps.
    read_time = datetime.now(UTC) + timedelta(seconds=5)
    clock.now.return_value = read_time
    metadata = await rq_backend.get_metadata()
    initial_created = metadata.created_at
    initial_modified = metadata.modified_at

    clock.now.return_value = read_time + timedelta(seconds=4)
    await rq_backend.fetch_next_request()

    metadata = await rq_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at == read_time
    assert metadata.modified_at == initial_modified

    # The add counts the new requests in a script of its own, so it stamps the times on their own too.
    write_time = read_time + timedelta(seconds=4)
    clock.now.return_value = write_time
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    clock.now.return_value = write_time + timedelta(seconds=1)
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/2')])

    metadata = await rq_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at == write_time
    assert metadata.modified_at == write_time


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


@pytest.mark.parametrize(
    ('error', 'attempts'),
    [
        pytest.param(RedisConnectionError('connection lost'), 3, id='connection-error'),
        pytest.param(RedisTimeoutError('timeout reading from socket'), 3, id='timeout-error'),
        pytest.param(BusyLoadingError('Redis is loading the dataset in memory'), 3, id='server-loading'),
        pytest.param(ResponseError('WRONGTYPE Operation against a key holding the wrong kind'), 1, id='error-reply'),
        pytest.param(ValueError('unexpected error'), 1, id='unexpected-error'),
    ],
)
async def test_get_metadata_retries_transient_errors(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch, error: Exception, attempts: int
) -> None:
    """Test that `get_metadata` retries transient Redis errors and raises the others at once."""
    mock_pipe = MagicMock()
    mock_pipe.execute = AsyncMock(side_effect=error)

    mock_pipeline_ctx = MagicMock()
    mock_pipeline_ctx.__aenter__ = AsyncMock(return_value=mock_pipe)
    mock_pipeline_ctx.__aexit__ = AsyncMock(return_value=None)

    monkeypatch.setattr('crawlee._utils.retry._retry_sleep', AsyncMock())

    # Scoped, so the fixture drops the queue through the real pipeline.
    with monkeypatch.context() as mp:
        mp.setattr(rq_backend.redis, 'pipeline', Mock(return_value=mock_pipeline_ctx))
        with pytest.raises(type(error)):
            await rq_backend.get_metadata()

    assert mock_pipe.execute.await_count == attempts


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


async def test_failed_mark_keeps_in_progress(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a failed `mark_request_as_handled` leaves the request in progress, so a later call can mark it."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/restore')])

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    failing_script = AsyncMock(side_effect=RedisConnectionError('connection lost'))

    with monkeypatch.context() as mp:
        mp.setattr('crawlee._utils.retry._retry_sleep', AsyncMock())
        mp.setattr(rq_backend, '_mark_request_as_handled_script', failing_script)
        with pytest.raises(RedisError):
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

    with pytest.raises(RedisError):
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

    with pytest.raises(RedisError):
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

    with pytest.raises(RedisError):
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

    # A queue of the wrong type fails the script on the queue write.
    await await_redis_response(rq_backend.redis.set(rq_backend._queue_key, 'not a sorted set'))

    with pytest.raises(RedisError):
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

    queue = await await_redis_response(rq_backend.redis.zrange(rq_backend._queue_key, 0, -1))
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

    queue_length = await await_redis_response(rq_backend.redis.zcard(rq_backend._queue_key))
    assert queue_length == 0


async def test_forefront_readd_moves_queued(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that a forefront add of a queued request moves it to the front and doesn't count it again."""
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(3)]
    await rq_backend.add_batch_of_requests(requests)

    response = await rq_backend.add_batch_of_requests([requests[2]], forefront=True)
    assert response.processed_requests[0].was_already_present is True

    queue = await await_redis_response(rq_backend.redis.zrange(rq_backend._queue_key, 0, -1))
    assert queue == [requests[i].unique_key.encode() for i in (2, 0, 1)]

    metadata = await rq_backend.get_metadata()
    assert metadata.total_request_count == 3
    assert metadata.pending_request_count == 3


async def test_readd_reports_handled(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that adding a handled request again reports it as handled and doesn't queue it."""
    request = Request.from_url('https://example.com/handled')
    await rq_backend.add_batch_of_requests([request])
    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None
    await rq_backend.mark_request_as_handled(fetched)

    response = await rq_backend.add_batch_of_requests([request])
    assert response.processed_requests[0].was_already_handled is True

    queue_length = await await_redis_response(rq_backend.redis.zcard(rq_backend._queue_key))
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
        response = await rq_backend.add_batch_of_requests([request])

    assert response.processed_requests[0].was_already_handled is True

    queue_length = await await_redis_response(rq_backend.redis.zcard(rq_backend._queue_key))
    assert queue_length == 0

    metadata = await rq_backend.get_metadata()
    assert metadata.pending_request_count == 0


async def test_forefront_readd_purged_meanwhile(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that a forefront add sends a queued request without data and doesn't queue it after a purge meanwhile."""
    request = Request.from_url('https://example.com/purged-meanwhile')
    await rq_backend.add_batch_of_requests([request])

    add_script = rq_backend._add_requests_script
    assert add_script is not None

    async def purge_then_add(*args: Any, **kwargs: Any) -> Any:
        await rq_backend.purge()
        return await add_script(*args, **kwargs)

    script_mock = AsyncMock(side_effect=purge_then_add)
    with patch.object(rq_backend, '_add_requests_script', script_mock):
        response = await rq_backend.add_batch_of_requests([request], forefront=True)

    assert script_mock.await_args is not None
    assert script_mock.await_args.kwargs['args'][-1] == ''

    assert response.processed_requests[0].was_already_present is True

    queue_length = await await_redis_response(rq_backend.redis.zcard(rq_backend._queue_key))
    assert queue_length == 0

    request_data = await await_redis_response(rq_backend.redis.hget(rq_backend._data_key, request.unique_key))
    assert request_data is None


async def test_add_lost_reply_counts_once(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that an add retried after a lost reply returns the request as processed and counts it once."""
    request = Request.from_url('https://example.com/lost-reply')
    lossy_script = _lose_first_reply(rq_backend._add_requests_script)

    with monkeypatch.context() as mp:
        mp.setattr('crawlee.storage_backends._utils._retry_sleep', AsyncMock())
        mp.setattr(rq_backend, '_add_requests_script', lossy_script)
        response = await rq_backend.add_batch_of_requests([request])

    assert [processed.unique_key for processed in response.processed_requests] == [request.unique_key]
    assert response.unprocessed_requests == []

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

    queue_length = await await_redis_response(rq_backend.redis.zcard(rq_backend._queue_key))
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

    # A forefront add queues the requests in reverse order.
    queue = await await_redis_response(rq_backend.redis.zrange(rq_backend._queue_key, 0, -1))
    assert queue == [request.unique_key.encode() for request in reversed(requests)]


@pytest.mark.parametrize('stale', [pytest.param(False, id='reclaim'), pytest.param(True, id='stale-reclaim')])
async def test_reclaim_queues_request_last(rq_backend: RedisRequestQueueBackend, *, stale: bool) -> None:
    """Test that a request reclaimed by `reclaim_request` or as stale goes after the queued requests."""
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(3)]
    await rq_backend.add_batch_of_requests(requests)

    # A negative block time makes the fetch block the request only until a moment that has already passed.
    with (
        patch.object(rq_backend, '_MAX_BATCH_FETCH_SIZE', 1),
        patch.object(rq_backend, '_block_request_time', timedelta(milliseconds=-1)),
    ):
        fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    if stale:
        await rq_backend._reclaim_stale_requests()
    else:
        await rq_backend.reclaim_request(fetched)

    queue = await await_redis_response(rq_backend.redis.zrange(rq_backend._queue_key, 0, -1))
    assert queue == [request.unique_key.encode() for request in [*requests[1:], requests[0]]]


@pytest.mark.parametrize(
    'broken_key',
    [
        pytest.param('data', id='data-hash'),
        pytest.param('metadata', id='metadata'),
    ],
)
async def test_partial_add_keeps_request_new(rq_backend: RedisRequestQueueBackend, broken_key: str) -> None:
    """Test that an add script failing midway raises and doesn't leave the request reported as present."""
    request = Request.from_url('https://example.com/script-error')
    metadata = await await_redis_response(rq_backend.redis.json().get(rq_backend.metadata_key))

    if broken_key == 'data':
        # A data hash of the wrong type fails the script on its first write of a new request.
        await await_redis_response(rq_backend.redis.set(rq_backend._data_key, 'not a hash'))
    else:
        # A missing metadata key fails the script on the counts, after the request is queued.
        await await_redis_response(rq_backend.redis.delete(rq_backend.metadata_key))

    with pytest.raises(RedisError):
        await rq_backend.add_batch_of_requests([request])

    await await_redis_response(rq_backend.redis.delete(rq_backend._data_key))
    await await_redis_response(rq_backend.redis.json().set(rq_backend.metadata_key, '$', metadata))

    response = await rq_backend.add_batch_of_requests([request])
    assert response.processed_requests[0].was_already_present is False


async def test_add_failed_chunk_unprocessed(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that an add retries a failing chunk, then returns it and the later chunks as unprocessed."""
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(5)]
    add_script = rq_backend._add_requests_script
    assert add_script is not None

    async def add_first_chunk(*args: Any, **kwargs: Any) -> Any:
        if failing_script.await_count == 1:
            return await add_script(*args, **kwargs)
        raise RedisConnectionError('connection lost')

    failing_script = AsyncMock(side_effect=add_first_chunk)

    with monkeypatch.context() as mp:
        mp.setattr('crawlee.storage_backends._utils._retry_sleep', AsyncMock())
        mp.setattr(rq_backend, '_MAX_BATCH_ADD_SIZE', 2)
        mp.setattr(rq_backend, '_add_requests_script', failing_script)
        response = await rq_backend.add_batch_of_requests(requests)

    processed_keys = [request.unique_key for request in response.processed_requests]
    unprocessed_keys = [request.unique_key for request in response.unprocessed_requests]
    assert processed_keys == [request.unique_key for request in requests[:2]]
    assert unprocessed_keys == [request.unique_key for request in requests[2:]]

    # The first chunk takes one call, the failing one six, and the last chunk none.
    assert failing_script.await_count == 7


async def test_partial_fetch_keeps_queued(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that a fetch script failing midway leaves the request in the queue."""
    request = Request.from_url('https://example.com/in-progress-error')
    await rq_backend.add_batch_of_requests([request])

    # An in-progress hash of the wrong type fails the script before the request leaves the queue.
    await await_redis_response(rq_backend.redis.set(rq_backend._in_progress_key, 'not a hash'))

    with pytest.raises(RedisError):
        await rq_backend.fetch_next_request()

    await await_redis_response(rq_backend.redis.delete(rq_backend._in_progress_key))

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None
    assert fetched.unique_key == request.unique_key


async def test_concurrent_fetch_waits_for_batch(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A fetch or `is_empty` made during a batch fetch waits for the batch, so each fetch gets a request."""
    await rq_backend.add_batch_of_requests(
        [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]
    )

    fetch_script = rq_backend._fetch_script
    assert fetch_script is not None
    released = asyncio.Event()

    async def held_fetch_script(*args: Any, **kwargs: Any) -> Any:
        await released.wait()
        return await fetch_script(*args, **kwargs)

    monkeypatch.setattr(rq_backend, '_fetch_script', held_fetch_script)

    fetches = asyncio.gather(rq_backend.fetch_next_request(), rq_backend.fetch_next_request())
    is_empty = asyncio.create_task(rq_backend.is_empty())
    # Gives `is_empty` time to answer before the batch lands if it doesn't wait for the batch.
    await asyncio.wait([is_empty], timeout=0.1)
    released.set()

    first, second = await fetches
    assert first is not None
    assert second is not None
    assert await is_empty is True


async def test_is_finished_ignores_pending_count(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that `is_finished` checks the queue and the requests in progress, not the pending count."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    assert await rq_backend.is_finished() is False

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    assert await rq_backend.is_finished() is False

    await rq_backend.mark_request_as_handled(fetched)
    await await_redis_response(rq_backend.redis.json().set(rq_backend.metadata_key, '$.pending_request_count', 5))

    assert await rq_backend.is_finished() is True


async def test_is_finished_rereads_queue(rq_backend: RedisRequestQueueBackend) -> None:
    """Test that `is_finished` reads the queue again with the requests in progress, after `is_empty` returns."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])

    # A request reclaimed to the queue after `is_empty` returns is queued when `is_finished` reads the queue again.
    with patch.object(rq_backend, 'is_empty', AsyncMock(return_value=True)):
        assert await rq_backend.is_finished() is False


async def test_open_converts_v1_list_queue(
    rq_backend: RedisRequestQueueBackend,
    redis_client: FakeAsyncRedis,
) -> None:
    """Test that opening a request queue whose queue is a v1 list converts it and keeps the order of the list."""
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(3)]
    await rq_backend.add_batch_of_requests(requests)

    # Rebuild the queue as the list v1 kept, in an order that differs from the add.
    listed_keys = [request.unique_key for request in reversed(requests)]
    await await_redis_response(rq_backend.redis.delete(rq_backend._queue_key))
    await await_redis_response(rq_backend.redis.rpush(rq_backend._queue_key, *listed_keys))

    reopened = await RedisStorageBackend(
        redis=redis_client, queue_dedup_strategy=rq_backend._dedup_strategy
    ).create_rq_backend(name='test_request_queue')

    fetched_keys = []
    while (request := await reopened.fetch_next_request()) is not None:
        fetched_keys.append(request.unique_key)

    assert fetched_keys == listed_keys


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
        pytest.param([timedelta(minutes=1)], timedelta(minutes=3), id='shorter-keeps-default'),
        pytest.param([timedelta(minutes=10)], timedelta(minutes=11), id='longer-raises'),
        pytest.param([timedelta(minutes=10), timedelta(minutes=5)], timedelta(minutes=11), id='never-lowered'),
    ],
)
async def test_block_follows_processing_time(
    rq_backend: RedisRequestQueueBackend,
    processing_times: list[timedelta],
    expected_block_time: timedelta,
) -> None:
    """Test that a fetched request is blocked for the longer of the default time and a minute over the expected time."""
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


@pytest.mark.parametrize(
    ('processing_times_after_purge', 'expected_block_time'),
    [
        pytest.param([], timedelta(minutes=3), id='restores-default'),
        pytest.param([timedelta(minutes=5)], timedelta(minutes=6), id='accepts-shorter-after'),
        pytest.param([timedelta(minutes=1)], timedelta(minutes=3), id='shorter-than-default-keeps-default'),
    ],
)
async def test_purge_resets_processing_time(
    rq_backend: RedisRequestQueueBackend,
    processing_times_after_purge: list[timedelta],
    expected_block_time: timedelta,
) -> None:
    """A purge restores the default lock so a later shorter expected processing time can take effect."""
    await rq_backend.set_expected_request_processing_time(timedelta(minutes=10))
    await rq_backend.purge()
    for processing_time in processing_times_after_purge:
        await rq_backend.set_expected_request_processing_time(processing_time)

    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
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


@pytest.mark.parametrize('forefront', [pytest.param(False, id='regular'), pytest.param(True, id='forefront')])
async def test_reclaim_lock_of_another_client(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch, *, forefront: bool
) -> None:
    """Test that a request another client fetched after this client's lock expired isn't reclaimed."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])

    with monkeypatch.context() as mp:
        # A negative block time makes the fetch block the request only until a moment that has already passed.
        mp.setattr(rq_backend, '_block_request_time', timedelta(milliseconds=-1))
        request = await rq_backend.fetch_next_request()
    assert request is not None
    await rq_backend._reclaim_stale_requests()

    with monkeypatch.context() as mp:
        mp.setattr(rq_backend, 'client_key', 'another-client')
        assert await rq_backend.fetch_next_request() is not None

    assert await rq_backend.reclaim_request(request, forefront=forefront) is None
    assert await rq_backend.fetch_next_request() is None

    # The other client still holds the lock.
    monkeypatch.setattr(rq_backend, 'client_key', 'another-client')
    assert await rq_backend.extend_request_processing_time(request, timedelta(minutes=1)) is True


async def test_extend_expired_lock(rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a lock that has already expired isn't extended."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    request = await rq_backend.fetch_next_request()
    assert request is not None

    after_expiry = datetime.now(UTC) + timedelta(hours=1)
    monkeypatch.setattr(f'{MODULE}.datetime', Mock(now=Mock(return_value=after_expiry)))

    assert await rq_backend.extend_request_processing_time(request, timedelta(minutes=10)) is False


@pytest.mark.parametrize(
    ('processing_time', 'handed_out_after', 'relocked_for'),
    [
        pytest.param(None, timedelta(seconds=30), None, id='within-slack'),
        pytest.param(timedelta(minutes=5), timedelta(seconds=90), timedelta(minutes=6), id='after-slack'),
        pytest.param(None, timedelta(minutes=4), timedelta(minutes=3), id='expired-lock'),
    ],
)
async def test_cached_request_relocked_after_slack(
    rq_backend: RedisRequestQueueBackend,
    monkeypatch: pytest.MonkeyPatch,
    processing_time: timedelta | None,
    handed_out_after: timedelta,
    relocked_for: timedelta | None,
) -> None:
    """Test that a cached request is locked again only when it's handed out over a minute after the fetch."""
    requests = [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]
    await rq_backend.add_batch_of_requests(requests)
    if processing_time is not None:
        await rq_backend.set_expected_request_processing_time(processing_time)
    assert await rq_backend.fetch_next_request() is not None
    blocked_until = await get_blocked_until(rq_backend, requests[1])

    handed_out_at = datetime.now(UTC) + handed_out_after
    monkeypatch.setattr(f'{MODULE}.datetime', Mock(now=Mock(return_value=handed_out_at)))

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None
    assert fetched.unique_key == requests[1].unique_key
    expected_blocked_until = blocked_until
    if relocked_for is not None:
        expected_blocked_until = int((handed_out_at + relocked_for).timestamp() * 1000)
    assert await get_blocked_until(rq_backend, requests[1]) == expected_blocked_until


async def test_forefront_reclaim_relocked(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a request reclaimed to the front is locked again when it's handed out over a minute later."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    request = await rq_backend.fetch_next_request()
    assert request is not None
    assert await rq_backend.reclaim_request(request, forefront=True) is not None

    handed_out_at = datetime.now(UTC) + timedelta(seconds=90)
    monkeypatch.setattr(f'{MODULE}.datetime', Mock(now=Mock(return_value=handed_out_at)))

    assert await rq_backend.fetch_next_request() is not None
    relocked_until = int((handed_out_at + timedelta(minutes=3)).timestamp() * 1000)
    assert await get_blocked_until(rq_backend, request) == relocked_until


@pytest.mark.parametrize(
    'taken_by_this_client',
    [
        pytest.param(False, id='another-client-same-expiry'),
        pytest.param(True, id='later-batch-of-this-client'),
    ],
)
async def test_cached_request_lost_lock_skipped(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch, *, taken_by_this_client: bool
) -> None:
    """Test that a cached request whose lock was taken again isn't handed out."""
    requests = [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]
    await rq_backend.add_batch_of_requests(requests)
    first = await rq_backend.fetch_next_request()
    assert first is not None
    await rq_backend.mark_request_as_handled(first)

    # The cached request was taken again: by a later batch of this client, with a new expiry, or by another client that
    # happens to set the same one.
    blocked_until = await get_blocked_until(rq_backend, requests[1])
    if taken_by_this_client:
        client_id = rq_backend.client_key
        taken_until = blocked_until + int(timedelta(minutes=3).total_seconds() * 1000)
    else:
        client_id = 'another-client'
        taken_until = blocked_until
    lock = json.dumps({'client_id': client_id, 'blocked_until_timestamp': taken_until})
    await await_redis_response(rq_backend.redis.hset(rq_backend._in_progress_key, requests[1].unique_key, lock))

    # The cached request is handed out over a minute after the fetch, so the fetch tries to lock it again.
    handed_out_at = datetime.fromtimestamp(blocked_until / 1000, tz=UTC) - timedelta(seconds=30)
    monkeypatch.setattr(f'{MODULE}.datetime', Mock(now=Mock(return_value=handed_out_at)))
    assert await rq_backend.fetch_next_request() is None
    assert await get_blocked_until(rq_backend, requests[1]) == taken_until


async def test_requeued_cached_request_served_once(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a cached request whose expired lock went back to the queue is handed out once."""
    requests = [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]
    await rq_backend.add_batch_of_requests(requests)

    with monkeypatch.context() as mp:
        # A negative block time makes the fetch block the requests only until a moment that has already passed.
        mp.setattr(rq_backend, '_block_request_time', timedelta(milliseconds=-1))
        first = await rq_backend.fetch_next_request()
    assert first is not None
    await rq_backend.mark_request_as_handled(first)
    await rq_backend._reclaim_stale_requests()

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None
    assert fetched.unique_key == requests[1].unique_key
    assert await rq_backend.fetch_next_request() is None


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(RedisConnectionError, id='not-run'),
        pytest.param(asyncio.CancelledError, id='cancelled'),
        pytest.param(None, id='reply-lost'),
    ],
)
async def test_failed_relock_keeps_request(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch, error: type[BaseException] | None
) -> None:
    """Test that a cached request whose re-lock fails or is cancelled is handed out by the next attempt."""
    requests = [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]
    await rq_backend.add_batch_of_requests(requests)
    assert await rq_backend.fetch_next_request() is not None

    # The cached request is handed out over a minute after the fetch, so the fetch locks it again.
    handed_out_at = datetime.now(UTC) + timedelta(seconds=90)
    monkeypatch.setattr(f'{MODULE}.datetime', Mock(now=Mock(return_value=handed_out_at)))
    relock_script = rq_backend._relock_script
    assert relock_script is not None

    async def fail_before_first_run(*args: Any, **kwargs: Any) -> Any:
        if flaky_script.await_count == 1 and error is not None:
            raise error
        return await relock_script(*args, **kwargs)

    # The first re-lock raises `error` before it runs, or runs and loses its reply.
    flaky_script = AsyncMock(side_effect=fail_before_first_run) if error else _lose_first_reply(relock_script)
    monkeypatch.setattr('crawlee._utils.retry._retry_sleep', AsyncMock())
    monkeypatch.setattr(rq_backend, '_relock_script', flaky_script)

    if error is asyncio.CancelledError:
        # A cancelled fetch isn't retried, so the next fetch hands the request out.
        with pytest.raises(asyncio.CancelledError):
            await rq_backend.fetch_next_request()
    fetched = await rq_backend.fetch_next_request()

    assert fetched is not None
    assert fetched.unique_key == requests[1].unique_key
    assert flaky_script.await_count == 2


async def test_resent_relock_hands_out_request(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a cached request is handed out when the Redis client resends its re-lock after a lost reply."""
    requests = [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]
    await rq_backend.add_batch_of_requests(requests)
    assert await rq_backend.fetch_next_request() is not None

    # The cached request is handed out over a minute after the fetch, so the fetch locks it again.
    handed_out_at = datetime.now(UTC) + timedelta(seconds=90)
    monkeypatch.setattr(f'{MODULE}.datetime', Mock(now=Mock(return_value=handed_out_at)))
    relock_script = rq_backend._relock_script
    assert relock_script is not None

    async def run_twice(*args: Any, **kwargs: Any) -> Any:
        # The reply of the first run is lost, so the client sends the same command again.
        await relock_script(*args, **kwargs)
        return await relock_script(*args, **kwargs)

    monkeypatch.setattr(rq_backend, '_relock_script', AsyncMock(side_effect=run_twice))

    fetched = await rq_backend.fetch_next_request()

    assert fetched is not None
    assert fetched.unique_key == requests[1].unique_key


async def test_fetch_after_batch_wait_relocks(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a fetch that waited for a batch locks the cached request again over a minute after the fetch."""
    requests = [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]
    await rq_backend.add_batch_of_requests(requests)
    handed_out_at = datetime.now(UTC) + timedelta(seconds=90)
    now = Mock(return_value=datetime.now(UTC))
    monkeypatch.setattr(f'{MODULE}.datetime', Mock(now=now))

    fetch_script = rq_backend._fetch_script
    assert fetch_script is not None
    released = asyncio.Event()

    async def held_fetch_script(*args: Any, **kwargs: Any) -> Any:
        await released.wait()
        requests_json = await fetch_script(*args, **kwargs)
        # The cached request is handed out over a minute after the batch fetch.
        now.return_value = handed_out_at
        return requests_json

    monkeypatch.setattr(rq_backend, '_fetch_script', held_fetch_script)

    fetches = asyncio.gather(rq_backend.fetch_next_request(), rq_backend.fetch_next_request())
    # Lets the second fetch start waiting for the batch of the first one.
    await asyncio.sleep(0)
    released.set()

    await fetches
    relocked_until = int((handed_out_at + timedelta(minutes=3)).timestamp() * 1000)
    assert await get_blocked_until(rq_backend, requests[1]) == relocked_until


async def test_failed_fetch_stamp_claims_nothing(
    rq_backend: RedisRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a fetch retried after a failed metadata update gets the requests the failed attempt didn't claim."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    update_metadata = rq_backend._update_metadata

    async def fail_first_update(*args: Any, **kwargs: Any) -> None:
        if flaky_update.await_count == 1:
            raise RedisConnectionError('connection lost')
        await update_metadata(*args, **kwargs)

    flaky_update = AsyncMock(side_effect=fail_first_update)
    monkeypatch.setattr('crawlee._utils.retry._retry_sleep', AsyncMock())
    monkeypatch.setattr(rq_backend, '_update_metadata', flaky_update)

    assert await rq_backend.fetch_next_request() is not None
    assert flaky_update.await_count == 2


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


@pytest.mark.parametrize(
    'request_count',
    [
        pytest.param(5, id='whole-queue-prefetched'),
        pytest.param(12, id='more-requests-queued'),
    ],
)
async def test_close_releases_prefetched_requests(
    redis_client: FakeAsyncRedis,
    suppress_user_warning: None,  # noqa: ARG001
    request_count: int,
) -> None:
    """Test that closing the storage backend puts the prefetched requests back to the front of the queue in order."""
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(request_count)]

    async with RedisStorageBackend(redis=redis_client) as storage_backend:
        rq_backend = await storage_backend.create_rq_backend(name='test-request-queue')
        await rq_backend.add_batch_of_requests(requests)
        request = await rq_backend.fetch_next_request()
        assert request is not None
        await rq_backend.mark_request_as_handled(request)

    fetched_urls = []

    async with RedisStorageBackend(redis=redis_client) as storage_backend:
        rq_backend = await storage_backend.create_rq_backend(name='test-request-queue')
        while (request := await rq_backend.fetch_next_request()) is not None:
            fetched_urls.append(request.url)
            await rq_backend.mark_request_as_handled(request)

        assert await rq_backend.is_finished() is True

    assert fetched_urls == [request.url for request in requests[1:]]


async def test_close_releases_unreferenced_queue(
    redis_client: FakeAsyncRedis,
    suppress_user_warning: None,  # noqa: ARG001
) -> None:
    """Test that closing the storage backend releases the requests of a queue that only the storage cache holds."""
    async with RedisStorageBackend(redis=redis_client) as storage_backend:
        request_queue = await RequestQueue.open(name='test-request-queue', storage_backend=storage_backend)
        # The background task of `add_requests` would hold the queue too.
        await request_queue.add_request('https://example.com/1')
        await request_queue.add_request('https://example.com/2')
        assert await request_queue.fetch_next_request() is not None
        del request_queue

    async with RedisStorageBackend(redis=redis_client) as storage_backend:
        rq_backend = await storage_backend.create_rq_backend(name='test-request-queue')
        request = await rq_backend.fetch_next_request()

    assert request is not None
    assert request.url == 'https://example.com/2'


async def test_close_keeps_requests_with_lost_lock(
    redis_client: FakeAsyncRedis,
    suppress_user_warning: None,  # noqa: ARG001
) -> None:
    """Test that closing the storage backend releases only the prefetched requests whose lock it still holds."""
    handed_out, held_1, requeued, taken, held_2 = [Request.from_url(f'https://example.com/{i}') for i in range(5)]
    other_blocked_until = int((datetime.now(UTC) + timedelta(minutes=3)).timestamp() * 1000)
    other_lock = json.dumps({'client_id': 'another-client', 'blocked_until_timestamp': other_blocked_until})

    async with RedisStorageBackend(redis=redis_client) as storage_backend:
        rq_backend = await storage_backend.create_rq_backend(name='test-request-queue')
        await rq_backend.add_batch_of_requests([handed_out, held_1, requeued, taken, held_2])
        assert await rq_backend.fetch_next_request() is not None
        handed_out_lock = await await_redis_response(
            redis_client.hget(rq_backend._in_progress_key, handed_out.unique_key)
        )

        # The locks of two prefetched requests expired: another client took one, the other one is back in the queue. Its
        # score is negative, as after forefront adds.
        await await_redis_response(redis_client.hset(rq_backend._in_progress_key, taken.unique_key, other_lock))
        await await_redis_response(redis_client.hdel(rq_backend._in_progress_key, requeued.unique_key))
        await await_redis_response(redis_client.zadd(rq_backend._queue_key, {requeued.unique_key: -5}))

    queue = await await_redis_response(redis_client.zrange(rq_backend._queue_key, 0, -1))
    in_progress = await await_redis_response(redis_client.hgetall(rq_backend._in_progress_key))
    assert queue == [request.unique_key.encode() for request in (held_1, held_2, requeued)]
    assert in_progress == {
        handed_out.unique_key.encode(): handed_out_lock,
        taken.unique_key.encode(): other_lock.encode(),
    }


async def test_fetch_during_close_skips_released(
    redis_client: FakeAsyncRedis,
    suppress_user_warning: None,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test that a fetch made while `close` releases the prefetched requests doesn't hand out any of them."""
    fetched_during_release = []

    async with RedisStorageBackend(redis=redis_client) as storage_backend:
        rq_backend = await storage_backend.create_rq_backend(name='test-request-queue')
        await rq_backend.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(2)])
        assert await rq_backend.fetch_next_request() is not None

        release_script = rq_backend._release_script
        assert release_script is not None

        async def fetch_then_release(*args: Any, **kwargs: Any) -> Any:
            fetched_during_release.append(await rq_backend.fetch_next_request())
            return await release_script(*args, **kwargs)

        monkeypatch.setattr(rq_backend, '_release_script', AsyncMock(side_effect=fetch_then_release))

    assert fetched_during_release == [None]


@pytest.mark.parametrize(
    ('release_effect', 'expected_releases'),
    [
        pytest.param(RedisConnectionError('connection lost'), 2, id='connection-lost'),
        pytest.param(_never_reply, 1, id='no-reply'),
    ],
)
async def test_close_survives_failed_release(
    redis_client: FakeAsyncRedis,
    suppress_user_warning: None,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
    release_effect: Exception | Callable[..., Awaitable[None]],
    expected_releases: int,
) -> None:
    """Test that closing goes on to the next queue after a failed release and gives up when Redis doesn't reply."""
    release_script = AsyncMock(side_effect=release_effect)
    monkeypatch.setattr(RedisStorageBackend, '_RELEASE_TIMEOUT', timedelta(milliseconds=100))
    storage_backend = RedisStorageBackend(redis=redis_client)
    rq_backends = [await storage_backend.create_rq_backend(name=f'test-request-queue-{i}') for i in range(2)]

    for rq_backend in rq_backends:
        await rq_backend.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(2)])
        assert await rq_backend.fetch_next_request() is not None
        monkeypatch.setattr(rq_backend, '_release_script', release_script)

    await asyncio.wait_for(storage_backend.close(), timeout=5)

    assert release_script.await_count == expected_releases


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
        prefetched = list(rq_backend._pending_fetch_cache)

    assert len(prefetched) == 1
    # A fetch that is still running when the backend closes can cache its batch after the release.
    rq_backend._pending_fetch_cache.extend(prefetched)

    with pytest.raises(RuntimeError, match=r'RedisStorageBackend is closed'):
        await rq_backend.fetch_next_request()

    with pytest.raises(RuntimeError, match=r'RedisStorageBackend is closed'):
        await rq_backend.is_empty()
