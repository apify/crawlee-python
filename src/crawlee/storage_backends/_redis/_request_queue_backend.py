from __future__ import annotations

import asyncio
import json
from collections import deque
from datetime import UTC, datetime, timedelta
from logging import getLogger
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, NotRequired

from typing_extensions import override

from crawlee import Request
from crawlee._utils.crypto import crypto_random_object_id
from crawlee._utils.log import request_log_extra
from crawlee._utils.retry import retry_on_error
from crawlee.storage_backends._base import RequestQueueBackend
from crawlee.storage_backends._utils import add_load_error, retry_unprocessed_requests
from crawlee.storage_backends.models import (
    AddRequestsResponse,
    ProcessedRequest,
    RequestQueueMetadata,
    UnprocessedRequest,
)

from ._backend_mixin import TRANSIENT_ERRORS, MetadataUpdateParams, RedisBackendMixin
from ._utils import await_redis_response, decode_strings

if TYPE_CHECKING:
    from collections.abc import Sequence

    from redis.asyncio import Redis
    from redis.asyncio.client import Pipeline
    from redis.commands.core import AsyncScript

    from ._storage_backend import RedisStorageBackend

logger = getLogger(__name__)

# Statuses the add script returns for each request.
_ADD_STATUS_ADDED = 0
_ADD_STATUS_PRESENT = 1
_ADD_STATUS_HANDLED = 2


class _QueueMetadataUpdateParams(MetadataUpdateParams):
    """Parameters for updating queue metadata."""

    new_handled_request_count: NotRequired[int]
    new_pending_request_count: NotRequired[int]
    new_total_request_count: NotRequired[int]
    delta_handled_request_count: NotRequired[int]
    delta_pending_request_count: NotRequired[int]
    delta_total_request_count: NotRequired[int]
    recalculate: NotRequired[bool]


class _CachedRequest(NamedTuple):
    """A request that this client has locked in Redis and keeps for a later fetch."""

    request: Request

    blocked_until: tuple[int, ...]
    """The lock expiries this client may have written for the request last, in milliseconds: the one of the fetch or
    forefront reclaim, and those of the re-locks whose outcome isn't known."""


class RedisRequestQueueBackend(RequestQueueBackend, RedisBackendMixin):
    """Redis implementation of the request queue backend.

    This backend persists requests to Redis using multiple data structures for efficient queue operations,
    deduplication, and concurrent access safety. Requests are stored with FIFO ordering and support
    both regular and forefront (high-priority) insertion modes.

    The implementation uses Bloom filters for efficient request deduplication and a Redis sorted set for
    queue operations. Request blocking and client coordination is handled through Redis hashes
    with timestamp-based expiration for stale request recovery.

    The request queue data is stored in Redis using the following key patterns:
    - `request_queues:{name}:queue` - Redis sorted set ordering the queued requests
    - `request_queues:{name}:data` - Redis hash storing serialized Request objects by unique_key
    - `request_queues:{name}:in_progress` - Redis hash tracking requests currently being processed
    - `request_queues:{name}:added_bloom_filter` - Bloom filter for added request deduplication (`bloom` dedup_strategy)
    - `request_queues:{name}:handled_bloom_filter` - Bloom filter for completed request tracking (`bloom`
        dedup_strategy)
    - `request_queues:{name}:pending_set` - Redis set for added request deduplication (`default` dedup_strategy)
    - `request_queues:{name}:handled_set` - Redis set for completed request tracking (`default` dedup_strategy)
    - `request_queues:{name}:metadata` - Redis JSON object containing queue metadata

    Requests are serialized to JSON for storage and maintain proper FIFO ordering through the scores of the
    sorted set. The implementation provides concurrent access safety through atomic Lua scripts,
    Bloom filter operations, and Redis's built-in atomicity guarantees for individual operations.
    """

    _DEFAULT_NAME = 'default'
    """Default Request Queue name key prefix when none provided."""

    _MAIN_KEY = 'request_queues'
    """Main Redis key prefix for Request Queue."""

    _STORAGE_TYPE = 'Request queue'
    """Human-readable storage type for error messages."""

    _MAX_BATCH_FETCH_SIZE = 10
    """Maximum number of requests to fetch in a single batch operation."""

    _MAX_BATCH_ADD_SIZE = 1000
    """Maximum number of requests to pass to one call of the add script. The script unpacks two values per request, and
    Lua in Redis fails to unpack about 8000 values."""

    _DEFAULT_BLOCK_REQUEST_TIME = timedelta(minutes=3)
    """How long a fetched request stays blocked unless the expected processing time plus `_BATCH_LOCK_SLACK` is
    longer."""

    _BATCH_LOCK_SLACK = timedelta(minutes=1)
    """How much longer than the expected processing time a fetched batch stays blocked. A cached request handed out
    within this time of the fetch keeps its lock, others are locked again."""

    _RECLAIM_INTERVAL = timedelta(seconds=30)
    """Interval to check for stale requests to reclaim."""

    def __init__(
        self,
        storage_name: str,
        storage_id: str,
        storage_backend: RedisStorageBackend,
        dedup_strategy: Literal['default', 'bloom'] = 'default',
        bloom_error_rate: float = 1e-7,
    ) -> None:
        """Initialize a new instance.

        Preferably use the `RedisRequestQueueBackend.open` class method to create a new instance.
        """
        super().__init__(storage_name=storage_name, storage_id=storage_id, storage_backend=storage_backend)

        self._dedup_strategy = dedup_strategy
        """Deduplication strategy for the queue."""

        self._bloom_error_rate = bloom_error_rate
        """Desired false positive rate for Bloom filters."""

        self._pending_fetch_cache: deque[_CachedRequest] = deque()
        """Requests locked by this client for later fetches, in queue order."""

        self._fetch_lock = asyncio.Lock()
        """Lets one batch fetch of this client run at a time, so that a concurrent fetch takes from the batch instead of
        claiming a batch of its own, and `is_empty` sees the requests the batch has taken.
        """

        self.client_key = crypto_random_object_id(length=32)[:32]
        """Unique identifier for this client instance."""

        self._block_request_time = self._DEFAULT_BLOCK_REQUEST_TIME
        """How long a fetched request stays blocked for other clients before it can be autoreclaimed."""

        # Lua scripts for atomic operations
        self._fetch_script: AsyncScript | None = None
        self._reclaim_stale_script: AsyncScript | None = None
        self._add_requests_script: AsyncScript | None = None
        self._mark_request_as_handled_script: AsyncScript | None = None
        self._reclaim_request_script: AsyncScript | None = None
        self._extend_lock_script: AsyncScript | None = None
        self._relock_script: AsyncScript | None = None
        self._convert_list_queue_script: AsyncScript | None = None

        self._next_reclaim_stale: datetime | None = None

    @property
    def _added_filter_key(self) -> str:
        """Return the Redis key for the added requests Bloom filter."""
        if self._dedup_strategy != 'bloom':
            raise RuntimeError('The added requests filter is only available with the bloom deduplication strategy.')
        return f'{self._MAIN_KEY}:{self._storage_name}:added_bloom_filter'

    @property
    def _handled_filter_key(self) -> str:
        """Return the Redis key for the handled requests Bloom filter."""
        if self._dedup_strategy != 'bloom':
            raise RuntimeError('The handled requests filter is only available with the bloom deduplication strategy.')
        return f'{self._MAIN_KEY}:{self._storage_name}:handled_bloom_filter'

    @property
    def _pending_set_key(self) -> str:
        """Return the Redis key for the pending requests set."""
        if self._dedup_strategy != 'default':
            raise RuntimeError('The pending requests set is only available with the default deduplication strategy.')
        return f'{self._MAIN_KEY}:{self._storage_name}:pending_set'

    @property
    def _handled_set_key(self) -> str:
        """Return the Redis key for the handled requests set."""
        if self._dedup_strategy != 'default':
            raise RuntimeError('The handled requests set is only available with the default deduplication strategy.')
        return f'{self._MAIN_KEY}:{self._storage_name}:handled_set'

    @property
    def _queue_key(self) -> str:
        """Return the Redis key for the request queue."""
        return f'{self._MAIN_KEY}:{self._storage_name}:queue'

    @property
    def _data_key(self) -> str:
        """Return the Redis key for the request data hash."""
        return f'{self._MAIN_KEY}:{self._storage_name}:data'

    @property
    def _in_progress_key(self) -> str:
        """Return the Redis key for the in-progress requests hash."""
        return f'{self._MAIN_KEY}:{self._storage_name}:in_progress'

    @classmethod
    async def open(
        cls,
        *,
        id: str | None,
        name: str | None,
        alias: str | None,
        storage_backend: RedisStorageBackend,
        dedup_strategy: Literal['default', 'bloom'] = 'default',
        bloom_error_rate: float = 1e-7,
    ) -> RedisRequestQueueBackend:
        """Open or create a new Redis request queue backend.

        This method attempts to open an existing request queue from the Redis database. If a queue with the specified
        ID or name exists, it loads the metadata from the database. If no existing queue is found, a new one
        is created.

        Args:
            id: The ID of the request queue. If not provided, a random ID will be generated.
            name: The name of the dataset for named (global scope) storages.
            alias: The alias of the dataset for unnamed (run scope) storages.
            storage_backend: The storage backend providing the Redis client.
            dedup_strategy: Strategy for request queue deduplication. Options are:
                - 'default': Uses Redis sets for exact deduplication.
                - 'bloom': Uses Redis Bloom filters for probabilistic deduplication with lower memory usage. When using
                    this approach, there is a possibility 1e-7 that requests will be skipped in the queue.
            bloom_error_rate: Desired false positive rate for Bloom filter deduplication. Only relevant if
                `dedup_strategy` is set to 'bloom'.

        Returns:
            An instance for the opened or created storage backend.
        """
        backend = await cls._open(
            id=id,
            name=name,
            alias=alias,
            storage_backend=storage_backend,
            metadata_model=RequestQueueMetadata,
            extra_metadata_fields={
                'handled_request_count': 0,
                'pending_request_count': 0,
                'total_request_count': 0,
            },
            instance_kwargs={'dedup_strategy': dedup_strategy, 'bloom_error_rate': bloom_error_rate},
        )
        await backend._convert_list_queue()  # noqa: SLF001
        return backend

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def get_metadata(self) -> RequestQueueMetadata:
        return await self._get_metadata(RequestQueueMetadata)

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def drop(self) -> None:
        if self._dedup_strategy == 'bloom':
            extra_keys = [self._added_filter_key, self._handled_filter_key]
        elif self._dedup_strategy == 'default':
            extra_keys = [self._pending_set_key, self._handled_set_key]
        else:
            raise RuntimeError(f'Unknown deduplication strategy: {self._dedup_strategy}')
        extra_keys.extend([self._queue_key, self._data_key, self._in_progress_key])
        await self._drop(extra_keys=extra_keys)
        self._pending_fetch_cache.clear()

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def purge(self) -> None:
        if self._dedup_strategy == 'bloom':
            extra_keys = [self._added_filter_key, self._handled_filter_key]
        elif self._dedup_strategy == 'default':
            extra_keys = [self._pending_set_key, self._handled_set_key]
        else:
            raise RuntimeError(f'Unknown deduplication strategy: {self._dedup_strategy}')
        extra_keys.extend([self._queue_key, self._data_key, self._in_progress_key])
        await self._purge(
            extra_keys=extra_keys,
            metadata_kwargs=_QueueMetadataUpdateParams(
                update_accessed_at=True,
                update_modified_at=True,
                new_pending_request_count=0,
                new_handled_request_count=0,
                new_total_request_count=0,
            ),
        )
        self._pending_fetch_cache.clear()
        self._block_request_time = self._DEFAULT_BLOCK_REQUEST_TIME

    @retry_unprocessed_requests
    @override
    async def add_batch_of_requests(
        self,
        requests: Sequence[Request],
        *,
        forefront: bool = False,
    ) -> AddRequestsResponse:
        processed_requests: list[ProcessedRequest] = []
        unprocessed_requests: list[UnprocessedRequest] = []

        unique_requests = list({request.unique_key: request for request in requests}.values())

        for chunk_start in range(0, len(unique_requests), self._MAX_BATCH_ADD_SIZE):
            chunk = unique_requests[chunk_start : chunk_start + self._MAX_BATCH_ADD_SIZE]

            try:
                statuses = await self._add_chunk(chunk, forefront=forefront)
            except TRANSIENT_ERRORS as e:
                logger.debug('Failed to add requests to Redis with error: %s', e)
                # `retry_unprocessed_requests` tries this chunk and the later ones again. Requests added by a call whose
                # reply was lost come back from the retry as already present.
                unprocessed_requests.extend(
                    UnprocessedRequest(unique_key=request.unique_key, url=request.url, method=request.method)
                    for request in unique_requests[chunk_start:]
                )
                break

            for request, status in zip(chunk, statuses, strict=True):
                processed_requests.append(
                    ProcessedRequest(
                        unique_key=request.unique_key,
                        was_already_present=status != _ADD_STATUS_ADDED,
                        was_already_handled=status == _ADD_STATUS_HANDLED,
                    )
                )

        return AddRequestsResponse(
            processed_requests=processed_requests,
            unprocessed_requests=unprocessed_requests,
        )

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def fetch_next_request(self) -> Request | None:
        # Cached requests are served only while the storage backend is open.
        redis = self.redis

        if self._relock_script is None:
            raise RuntimeError('Scripts not loaded. Call _ensure_scripts_loaded() before using the backend.')

        while True:
            while self._pending_fetch_cache:
                cached_request = self._pending_fetch_cache.popleft()
                now_timestamp = int(datetime.now(tz=UTC).timestamp() * 1000)
                lock_left = timedelta(milliseconds=min(cached_request.blocked_until) - now_timestamp)
                if lock_left >= self._block_request_time - self._BATCH_LOCK_SLACK:
                    return cached_request.request
                if await self._relock_cached_request(redis, self._relock_script, cached_request):
                    return cached_request.request

            async with self._fetch_lock:
                # The batch fetched while this call waited for the lock may have filled the cache. Its requests are
                # handed out outside the lock, so that concurrent calls don't wait for each other's re-locks.
                if not self._pending_fetch_cache and not await self._fetch_batch(redis):
                    return None

    async def _relock_cached_request(
        self, redis: Redis, relock_script: AsyncScript, cached_request: _CachedRequest
    ) -> bool:
        """Lock a cached request for the whole block time from now, unless this client no longer holds the lock.

        The lock expiry must still be the one this client wrote, so a request that went back to the queue after the lock
        expired and was fetched again isn't handed out twice.
        """
        blocked_until_timestamp = int((datetime.now(tz=UTC) + self._block_request_time).timestamp() * 1000)

        try:
            relocked = await relock_script(
                keys=[self._in_progress_key],
                args=[
                    cached_request.request.unique_key,
                    self.client_key,
                    blocked_until_timestamp,
                    *cached_request.blocked_until,
                ],
                client=redis,
            )
        except BaseException:
            # A re-lock that failed may still have run, so its expiry is accepted when the retry re-locks.
            blocked_until = (*cached_request.blocked_until, blocked_until_timestamp)
            self._pending_fetch_cache.appendleft(_CachedRequest(cached_request.request, blocked_until))
            raise

        if relocked:
            return True

        logger.debug(
            'Skipping a fetched request whose lock this client lost',
            extra=request_log_extra(cached_request.request),
        )
        return False

    async def _fetch_batch(self, redis: Redis) -> bool:
        """Block the next batch of requests for this client and cache it, or return `False` if there are none to block.

        A stored request that can't be loaded is marked as handled, so a batch may leave the cache empty.
        """
        if self._fetch_script is None:
            raise RuntimeError('Scripts not loaded. Call _ensure_scripts_loaded() before using the backend.')

        # Stamped before the fetch, so that a failed stamp doesn't leave fetched requests in progress unserved.
        async with self._get_pipeline() as pipe:
            await self._update_metadata(pipe, **_QueueMetadataUpdateParams(update_accessed_at=True))

        blocked_until_timestamp = int((datetime.now(tz=UTC) + self._block_request_time).timestamp() * 1000)

        # The script retrieves requests from the queue and places them in the in_progress hash. It returns the unique
        # key of each request followed by its data.
        batch = await self._fetch_script(
            keys=[self._queue_key, self._in_progress_key, self._data_key],
            args=[self.client_key, blocked_until_timestamp, self._MAX_BATCH_FETCH_SIZE],
            client=redis,
        )

        if not batch:
            # Yield to the event loop like the other clients do, so a caller polling an empty queue can't starve the
            # tasks that would fill it. A Redis client doesn't always yield on its own.
            await asyncio.sleep(0)
            return False

        unique_keys = decode_strings(batch[::2])
        load_errors = list[tuple[str, str | bytes, Exception]]()

        for unique_key, request_data in zip(unique_keys, batch[1::2], strict=True):
            try:
                request = Request.model_validate_json(request_data)
            except Exception as exc:
                # Not only a `ValidationError`, a header that isn't a string raises an `AttributeError`.
                load_errors.append((unique_key, request_data, exc))
            else:
                self._pending_fetch_cache.append(_CachedRequest(request, (blocked_until_timestamp,)))

        # Marked once the rest of the batch is cached, so a failed mark doesn't leave it in progress unserved. Logged
        # before the mark, which may have run even when it fails.
        for unique_key, request_data, error in load_errors:
            logger.error('Stored request "%s" could not be loaded and is marked as handled: %r', unique_key, error)
            await self._run_mark_script(unique_key, add_load_error(request_data, error), datetime.now(UTC))

        return True

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def get_request(self, unique_key: str) -> Request | None:
        request_data = await await_redis_response(self.redis.hget(self._data_key, unique_key))

        if isinstance(request_data, (str, bytes, bytearray)):
            return Request.model_validate_json(request_data)

        return None

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def mark_request_as_handled(self, request: Request) -> ProcessedRequest | None:
        now = datetime.now(UTC)
        if request.handled_at is None:
            request.handled_at = now
        request_data = request.model_dump_json(by_alias=True)

        if not await self._run_mark_script(request.unique_key, request_data, now):
            logger.warning('Marking request %s as handled that is not in progress.', request.unique_key)
            return None

        return ProcessedRequest(
            unique_key=request.unique_key,
            was_already_present=True,
            was_already_handled=True,
        )

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def reclaim_request(
        self,
        request: Request,
        *,
        forefront: bool = False,
    ) -> ProcessedRequest | None:
        if self._reclaim_request_script is None:
            raise RuntimeError('Scripts not loaded. Call _ensure_scripts_loaded() before using the client.')

        now = datetime.now(UTC)
        blocked_until_timestamp = int((now + self._block_request_time).timestamp() * 1000)

        reclaimed = await self._reclaim_request_script(
            keys=[self._in_progress_key, self._queue_key, self._data_key, self.metadata_key],
            args=[
                request.unique_key,
                request.model_dump_json(by_alias=True),
                json.dumps(now.isoformat()),
                int(forefront),
                self.client_key,
                blocked_until_timestamp,
            ],
            client=self.redis,
        )

        if not reclaimed:
            logger.debug(
                "Skipping the reclaim of a request that isn't in progress in this client",
                extra=request_log_extra(request),
            )
            return None

        # Cache the request only after the script has run, so a retried call doesn't cache it twice.
        if forefront:
            self._pending_fetch_cache.appendleft(_CachedRequest(request, (blocked_until_timestamp,)))

        return ProcessedRequest(
            unique_key=request.unique_key,
            was_already_present=True,
            was_already_handled=False,
        )

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def is_empty(self) -> bool:
        # Cached requests are reported only while the storage backend is open.
        redis = self.redis

        # Requests buffered for fetching mean the queue is not empty.
        if self._pending_fetch_cache:
            return False

        # A batch fetch in flight may not have taken its requests out of the queue yet.
        async with self._fetch_lock:
            if self._pending_fetch_cache:
                return False

            # Reclaim stale requests if needed
            if self._next_reclaim_stale is None or datetime.now(tz=UTC) >= self._next_reclaim_stale:
                await self._reclaim_stale_requests()
                self._next_reclaim_stale = datetime.now(tz=UTC) + self._RECLAIM_INTERVAL

            # Check if there are any requests in the queue.
            requests_in_queue = await await_redis_response(redis.zcard(self._queue_key))
            return requests_in_queue == 0

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def is_finished(self) -> bool:
        if not await self.is_empty():
            return False

        # Read in one transaction, so a request reclaimed from `in_progress` to the queue in between isn't missed.
        async with self._get_pipeline(with_execute=False) as pipe:
            await await_redis_response(pipe.zcard(self._queue_key))
            await await_redis_response(pipe.hlen(self._in_progress_key))
            requests_in_queue, requests_in_progress = await pipe.execute()

        return requests_in_queue == 0 and requests_in_progress == 0

    @override
    async def set_expected_request_processing_time(self, processing_time: timedelta) -> None:
        # Only raised, so a short expected processing time never cuts the default block.
        self._block_request_time = max(self._block_request_time, processing_time + self._BATCH_LOCK_SLACK)

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def extend_request_processing_time(self, request: Request, delta: timedelta) -> bool:
        if delta <= timedelta(0):
            raise ValueError(f'The lock extension must be positive, got {delta}.')

        if self._extend_lock_script is None:
            raise RuntimeError('Scripts not loaded. Call _ensure_scripts_loaded() before using the backend.')

        current_time = int(datetime.now(tz=UTC).timestamp() * 1000)
        delta_ms = int(delta.total_seconds() * 1000)
        extended = await self._extend_lock_script(
            keys=[self._in_progress_key],
            args=[request.unique_key, self.client_key, current_time, delta_ms],
            client=self.redis,
        )
        return extended == 1

    async def _load_scripts(self) -> None:
        """Ensure Lua scripts are loaded in Redis."""
        self._fetch_script = await self._create_script('atomic_fetch_request.lua')
        self._reclaim_stale_script = await self._create_script('reclaim_stale_requests.lua')
        self._mark_request_as_handled_script = await self._create_script('atomic_mark_request_as_handled.lua')
        self._reclaim_request_script = await self._create_script('atomic_reclaim_request.lua')
        self._extend_lock_script = await self._create_script('extend_request_lock.lua')
        self._relock_script = await self._create_script('relock_request.lua')
        self._add_requests_script = await self._create_script('atomic_add_requests.lua')
        self._convert_list_queue_script = await self._create_script('convert_list_queue.lua')

    @override
    async def _create_storage(self, pipeline: Pipeline) -> None:
        # Create Bloom filters for added and handled requests
        if self._dedup_strategy == 'bloom':
            await await_redis_response(
                pipeline.bf().create(
                    self._added_filter_key, errorRate=self._bloom_error_rate, capacity=100000, expansion=10
                )
            )
            await await_redis_response(
                pipeline.bf().create(
                    self._handled_filter_key, errorRate=self._bloom_error_rate, capacity=100000, expansion=10
                )
            )

    async def _run_mark_script(self, unique_key: str, request_data: str | bytes, now: datetime) -> bool:
        """Mark a request as handled and store its data, or return `False` if the request isn't in progress."""
        if self._mark_request_as_handled_script is None:
            raise RuntimeError('Scripts not loaded. Call _ensure_scripts_loaded() before using the client.')

        if self._dedup_strategy == 'bloom':
            dedup_keys = [self._handled_filter_key]
        else:
            dedup_keys = [self._handled_set_key, self._pending_set_key]

        # One script, so a connection error can't leave the request out of `in_progress` without marking it handled.
        marked = await self._mark_request_as_handled_script(
            keys=[self._in_progress_key, self._data_key, self.metadata_key, *dedup_keys],
            args=[unique_key, request_data, json.dumps(now.isoformat()), self._dedup_strategy],
            client=self.redis,
        )
        return bool(marked)

    async def _reclaim_stale_requests(self) -> None:
        """Reclaim requests that have been in progress for too long."""
        if self._reclaim_stale_script is None:
            raise RuntimeError('Scripts not loaded. Call _ensure_scripts_loaded() before using the backend.')

        current_time = int(datetime.now(tz=UTC).timestamp() * 1000)

        await self._reclaim_stale_script(
            keys=[self._in_progress_key, self._queue_key, self._data_key], args=[current_time], client=self.redis
        )

    async def _add_chunk(self, requests: Sequence[Request], *, forefront: bool) -> list[int]:
        """Add requests in one call of the add script and return the status of each."""
        if self._add_requests_script is None:
            raise RuntimeError('Scripts not loaded. Call _ensure_scripts_loaded() before using the backend.')

        unique_keys = [request.unique_key for request in requests]

        if self._dedup_strategy == 'bloom':
            dedup_keys = [self._added_filter_key, self._handled_filter_key]
        else:
            dedup_keys = [self._pending_set_key, self._handled_set_key]

        # Check which requests are already added or handled, so the script gets only the ones it may change
        async with self._get_pipeline(with_execute=False) as pipe:
            if self._dedup_strategy == 'bloom':
                await await_redis_response(pipe.bf().mexists(self._added_filter_key, *unique_keys))
                await await_redis_response(pipe.bf().mexists(self._handled_filter_key, *unique_keys))
            else:
                await await_redis_response(pipe.smismember(self._pending_set_key, unique_keys))
                await await_redis_response(pipe.smismember(self._handled_set_key, unique_keys))

            # Stamped in the check pipeline to save a round trip, so `modified_at` is set before the add runs.
            await self._update_metadata(
                pipe,
                **_QueueMetadataUpdateParams(update_accessed_at=True, update_modified_at=True),
            )

            pipe_results = await pipe.execute()

        added_flags = pipe_results[0]
        handled_flags = pipe_results[1]

        statuses: dict[str, int] = {}
        script_keys: list[str] = []
        script_args: list[str] = []

        for request, is_added, is_handled in zip(requests, added_flags, handled_flags, strict=True):
            if is_handled:
                statuses[request.unique_key] = _ADD_STATUS_HANDLED
            elif is_added and not forefront:
                # Only a forefront add changes a request that's already added, by moving it to the front.
                statuses[request.unique_key] = _ADD_STATUS_PRESENT
            else:
                script_keys.append(request.unique_key)
                script_args.append(request.unique_key)
                # A request that's already added only moves, so the script gets it without its data.
                script_args.append('' if is_added else request.model_dump_json(by_alias=True))

        if script_keys:
            # The script checks the requests again, since another client may add or handle them after the check.
            script_statuses = await self._add_requests_script(
                keys=[self._queue_key, self._data_key, self.metadata_key, *dedup_keys],
                args=[int(forefront), self._dedup_strategy, *script_args],
                client=self.redis,
            )
            statuses.update(zip(script_keys, script_statuses, strict=True))

        return [statuses[unique_key] for unique_key in unique_keys]

    async def _convert_list_queue(self) -> None:
        """Convert the queue of a request queue written by Crawlee v1, which kept it in a list, to a sorted set."""
        if self._convert_list_queue_script is None:
            raise RuntimeError('Scripts not loaded. Call _ensure_scripts_loaded() before using the backend.')

        await self._convert_list_queue_script(
            keys=[self._queue_key, f'{self._queue_key}:converting'],
            client=self.redis,
        )

    @override
    async def _specific_update_metadata(
        self,
        pipeline: Pipeline,
        *,
        delta_handled_request_count: int | None = None,
        new_handled_request_count: int | None = None,
        delta_pending_request_count: int | None = None,
        new_pending_request_count: int | None = None,
        delta_total_request_count: int | None = None,
        new_total_request_count: int | None = None,
        **_kwargs: Any,
    ) -> None:
        """Update the dataset metadata with current information.

        Args:
            pipeline: The Redis pipeline to use for the update.
            new_handled_request_count: If provided, update the handled_request_count to this value.
            new_pending_request_count: If provided, update the pending_request_count to this value.
            new_total_request_count: If provided, update the total_request_count to this value.
            delta_handled_request_count: If provided, add this value to the handled_request_count.
            delta_pending_request_count: If provided, add this value to the pending_request_count.
            delta_total_request_count: If provided, add this value to the total_request_count.
        """
        if new_pending_request_count is not None:
            await await_redis_response(
                pipeline.json().set(
                    self.metadata_key, '$.pending_request_count', new_pending_request_count, nx=False, xx=True
                )
            )
        elif delta_pending_request_count is not None:
            await await_redis_response(
                pipeline.json().numincrby(self.metadata_key, '$.pending_request_count', delta_pending_request_count)
            )

        if new_handled_request_count is not None:
            await await_redis_response(
                pipeline.json().set(
                    self.metadata_key, '$.handled_request_count', new_handled_request_count, nx=False, xx=True
                )
            )
        elif delta_handled_request_count is not None:
            await await_redis_response(
                pipeline.json().numincrby(self.metadata_key, '$.handled_request_count', delta_handled_request_count)
            )

        if new_total_request_count is not None:
            await await_redis_response(
                pipeline.json().set(
                    self.metadata_key, '$.total_request_count', new_total_request_count, nx=False, xx=True
                )
            )
        elif delta_total_request_count is not None:
            await await_redis_response(
                pipeline.json().numincrby(self.metadata_key, '$.total_request_count', delta_total_request_count)
            )
