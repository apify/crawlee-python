from __future__ import annotations

import asyncio
from collections import deque
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from hashlib import sha256
from logging import getLogger
from typing import TYPE_CHECKING, Any, NamedTuple, NotRequired, Self, cast

from sqlalchemy import Boolean, CursorResult, case, delete, exists, func, literal_column, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import load_only
from typing_extensions import override

from crawlee import Request
from crawlee._utils.crypto import crypto_random_object_id
from crawlee._utils.log import request_log_extra
from crawlee._utils.retry import retry_on_error
from crawlee.storage_backends._base import RequestQueueBackend
from crawlee.storage_backends._utils import add_load_error, load_json_object, retry_unprocessed_requests
from crawlee.storage_backends.models import (
    AddRequestsResponse,
    ProcessedRequest,
    RequestQueueMetadata,
    UnprocessedRequest,
)

from ._backend_mixin import TRANSIENT_ERRORS, MetadataUpdateParams, SqlBackendMixin
from ._db_models import RequestDb, RequestQueueMetadataBufferDb, RequestQueueMetadataDb, RequestQueueStateDb

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy.ext.asyncio import AsyncSession
    from sqlalchemy.sql import ColumnElement

    from ._storage_backend import SqlStorageBackend


logger = getLogger(__name__)


class _QueueMetadataUpdateParams(MetadataUpdateParams):
    """Parameters for updating queue metadata."""

    new_handled_request_count: NotRequired[int]
    new_pending_request_count: NotRequired[int]
    new_total_request_count: NotRequired[int]
    delta_handled_request_count: NotRequired[int]
    delta_pending_request_count: NotRequired[int]
    delta_total_request_count: NotRequired[int]


class _CachedRequest(NamedTuple):
    """A request that this client has locked in the database and keeps for a later fetch."""

    request: Request

    blocked_until: tuple[datetime, ...]
    """The lock expiries this client may have written for the request last: the one of the fetch or forefront reclaim,
    and those of the re-locks whose outcome isn't known."""


class SqlRequestQueueBackend(
    RequestQueueBackend, SqlBackendMixin[RequestQueueMetadataDb, RequestQueueMetadataBufferDb, RequestDb]
):
    """SQL implementation of the request queue backend.

    This backend persists requests to a SQL database with transaction handling and
    concurrent access safety. Requests are stored with sequence-based ordering and
    efficient querying capabilities.

    The implementation uses negative sequence numbers for forefront (high-priority) requests
    and positive sequence numbers for regular requests, allowing for efficient single-query
    ordering. A cache mechanism reduces database queries.

    The request queue data is stored in SQL database tables following the pattern:
    - `request_queues` table: Contains queue metadata (id, name, timestamps, request counts)
    - `request_queue_records` table: Contains individual requests with JSON data, unique keys for deduplication,
    sequence numbers for ordering, and processing status flags
    - `request_queue_state` table: Maintains counters for sequence numbers to ensure proper ordering of requests.
    - `request_queue_metadata_buffer` table: Buffers metadata updates for performance optimization

    Requests are serialized to JSON for storage and maintain proper ordering through sequence
    numbers. The implementation provides concurrent access safety through transaction
    handling, locking mechanisms, and optimized database indexes for efficient querying.
    """

    _DEFAULT_NAME = 'default'
    """Default dataset name used when no name is provided."""

    _MAX_BATCH_FETCH_SIZE = 10
    """Maximum number of requests to fetch from the database in a single batch operation.

    Used to limit the number of requests loaded and locked for processing at once (improves efficiency and reduces
    database load).
    """

    _METADATA_TABLE = RequestQueueMetadataDb
    """SQLAlchemy model for request queue metadata."""

    _ITEM_TABLE = RequestDb
    """SQLAlchemy model for request items."""

    _STORAGE_TYPE = 'Request queue'
    """Human-readable storage type for error messages."""

    _DEFAULT_BLOCK_REQUEST_TIME = timedelta(minutes=3)
    """How long a fetched request stays blocked unless the expected processing time plus `_BATCH_LOCK_SLACK` is
    longer."""

    _BATCH_LOCK_SLACK = timedelta(minutes=1)
    """How much longer than the expected processing time a fetched batch stays blocked. A cached request handed out
    within this time of the fetch keeps its lock, others are locked again."""

    _BUFFER_TABLE = RequestQueueMetadataBufferDb
    """SQLAlchemy model for metadata buffer."""

    def __init__(
        self,
        *,
        id: str,
        storage_backend: SqlStorageBackend,
    ) -> None:
        """Initialize a new instance.

        Preferably use the `SqlRequestQueueBackend.open` class method to create a new instance.
        """
        super().__init__(id=id, storage_backend=storage_backend)

        self._pending_fetch_cache: deque[_CachedRequest] = deque()
        """Requests locked by this client for later fetches, in queue order."""

        self._fetch_lock = asyncio.Lock()
        """Lets one batch fetch of this client run at a time, so that a concurrent fetch takes from the batch instead of
        racing it for the same rows, and `is_empty` sees the requests the batch has taken.
        """

        self.client_key = crypto_random_object_id(length=32)[:32]
        """Unique identifier for this client instance."""

        self._block_request_time = self._DEFAULT_BLOCK_REQUEST_TIME
        """How long a request is considered blocked in the database after being fetched for processing."""

    @classmethod
    async def open(
        cls,
        *,
        id: str | None,
        name: str | None,
        alias: str | None,
        storage_backend: SqlStorageBackend,
    ) -> Self:
        """Open an existing request queue or create a new one.

        This method first tries to find an existing queue by ID or name.
        If found, it returns a backend for that queue. If not found, it creates
        a new queue with the specified parameters.

        Args:
            id: The ID of the request queue to open. Takes precedence over name.
            name: The name of the request queue for named (global scope) storages.
            alias: The alias of the request queue for unnamed (run scope) storages.
            storage_backend: The SQL storage backend used to access the database.

        Returns:
            An instance for the opened or created request queue.

        Raises:
            ValueError: If a queue with the specified ID is not found.
        """
        return await cls._safely_open(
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
        )

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def get_metadata(self) -> RequestQueueMetadata:
        # The database is a single place of truth
        return await self._get_metadata(RequestQueueMetadata)

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def drop(self) -> None:
        """Delete this request queue and all its records from the database.

        This operation is irreversible. Uses CASCADE deletion to remove all related records.
        """
        await self._drop()

        self._pending_fetch_cache.clear()

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def purge(self) -> None:
        """Remove all requests from this queue while keeping the queue.

        Deletes this queue's records from the `request_queue_records` table. A later metadata read recounts the
        requests, which drops the buffered counts of the deleted ones.
        """
        async with self.get_session(with_simple_commit=True) as session:
            await session.execute(delete(self._ITEM_TABLE).where(self._ITEM_TABLE.request_queue_id == self._id))
            await self._add_buffer_record(session, update_modified_at=True, recalculate=True)

        # Clear recoverable state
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
        if not requests:
            return AddRequestsResponse(processed_requests=[], unprocessed_requests=[])

        processed_requests = []
        unprocessed_requests = []
        transaction_processed_requests = []
        transaction_processed_requests_unique_keys = set()

        new_request_count = 0

        # Deduplicate requests by unique_key upfront
        unique_requests = {}
        for req in requests:
            request_id = self._get_int_id_from_unique_key(req.unique_key)
            if request_id not in unique_requests:
                unique_requests[request_id] = req

        # Get existing requests by unique keys
        stmt = (
            select(self._ITEM_TABLE)
            .where(
                self._ITEM_TABLE.request_queue_id == self._id,
                self._ITEM_TABLE.request_id.in_(set(unique_requests.keys())),
            )
            .options(
                load_only(
                    self._ITEM_TABLE.request_id,
                    self._ITEM_TABLE.is_handled,
                    self._ITEM_TABLE.time_blocked_until,
                )
            )
        )

        async with self.get_session() as session:
            try:
                result = await session.execute(stmt)
            except TRANSIENT_ERRORS as e:
                logger.debug('Failed to add requests to DB with error: %s', e)
                # Nothing has been written yet, so `retry_unprocessed_requests` can try the whole batch again. The
                # rollback is best effort, so the batch comes back unprocessed even when the database is unreachable.
                with suppress(TimeoutError, SQLAlchemyError, OSError):
                    await session.rollback()
                return AddRequestsResponse(
                    processed_requests=[],
                    unprocessed_requests=[
                        UnprocessedRequest(unique_key=request.unique_key, url=request.url, method=request.method)
                        for request in unique_requests.values()
                    ],
                )

            result = cast('CursorResult', result) if not isinstance(result, CursorResult) else result
            existing_requests = {req.request_id: req for req in result.scalars()}
            insert_values: list[dict] = []

            for request_id, request in unique_requests.items():
                existing_req_db = existing_requests.get(request_id)
                # New Request, add it
                if existing_req_db is None:
                    value = {
                        'request_id': request_id,
                        'request_queue_id': self._id,
                        'data': request.model_dump_json(by_alias=True),
                        'is_handled': False,
                    }

                    insert_values.append(value)
                    transaction_processed_requests.append(
                        ProcessedRequest(
                            unique_key=request.unique_key,
                            was_already_present=False,
                            was_already_handled=False,
                        )
                    )
                    transaction_processed_requests_unique_keys.add(request.unique_key)
                # Already handled request, skip adding
                elif existing_req_db.is_handled:
                    processed_requests.append(
                        ProcessedRequest(
                            unique_key=request.unique_key,
                            was_already_present=True,
                            was_already_handled=True,
                        )
                    )
                # Already in progress in one of the clients
                elif existing_req_db.time_blocked_until:
                    processed_requests.append(
                        ProcessedRequest(
                            unique_key=request.unique_key,
                            was_already_present=True,
                            was_already_handled=False,
                        )
                    )
                # Queued request added at the front, move it there
                elif forefront:
                    insert_values.append(
                        {
                            'request_queue_id': self._id,
                            'request_id': request_id,
                            'data': request.model_dump_json(by_alias=True),
                            'is_handled': False,
                        }
                    )
                    transaction_processed_requests.append(
                        ProcessedRequest(
                            unique_key=request.unique_key,
                            was_already_present=True,
                            was_already_handled=False,
                        )
                    )
                    transaction_processed_requests_unique_keys.add(request.unique_key)
                # Queued request added at the end, keep its position
                else:
                    processed_requests.append(
                        ProcessedRequest(
                            unique_key=request.unique_key,
                            was_already_present=True,
                            was_already_handled=False,
                        )
                    )

            try:
                if insert_values:
                    sequence_numbers = await self._reserve_sequence_numbers(
                        session, count=len(insert_values), forefront=forefront
                    )
                    for value, sequence_number in zip(insert_values, sequence_numbers, strict=True):
                        value['sequence_number'] = sequence_number
                    # Release the state row lock before inserting, so concurrent adds wait only for the reservation. A
                    # batch that reserved later numbers can then be inserted and fetched before an earlier one.
                    await session.commit()

                    # Insert in `request_id` order, so concurrent batches lock the rows they insert in the same order.
                    insert_values.sort(key=lambda value: value['request_id'])

                    if forefront and self._storage_backend.get_dialect_name() == 'postgresql':
                        # One upsert inserts the new requests and moves the queued ones to the front, also ones that
                        # another client added after the read above. It locks every row in `request_id` order, so
                        # concurrent forefront adds of the same requests don't deadlock. Only an inserted row has
                        # `xmax = 0`, so the returned flags count the new requests.
                        insert_stmt = pg_insert(self._ITEM_TABLE).values(insert_values)
                        upsert_stmt = insert_stmt.on_conflict_do_update(
                            index_elements=[self._ITEM_TABLE.request_id, self._ITEM_TABLE.request_queue_id],
                            set_={'sequence_number': insert_stmt.excluded.sequence_number},
                            where=self._ITEM_TABLE.is_handled == False,  # noqa: E712
                        ).returning(literal_column('xmax = 0', Boolean))
                        result = await session.execute(upsert_stmt)
                        inserted_flags = result.scalars().all()
                        new_request_count += inserted_flags.count(True)
                    else:
                        if forefront:
                            # Requests already in the queue only move to the front, also ones that another client added
                            # after the read above. They're updated before the insert to avoid a deadlock of two
                            # concurrent adds on MySQL and MariaDB.
                            sequence_number_by_id = {
                                value['request_id']: value['sequence_number'] for value in insert_values
                            }
                            move_stmt = (
                                update(self._ITEM_TABLE)
                                .where(
                                    self._ITEM_TABLE.request_queue_id == self._id,
                                    self._ITEM_TABLE.request_id.in_(list(sequence_number_by_id)),
                                    self._ITEM_TABLE.is_handled == False,  # noqa: E712
                                )
                                .values(sequence_number=case(sequence_number_by_id, value=self._ITEM_TABLE.request_id))
                                .execution_options(synchronize_session=False)
                            )
                            await session.execute(move_stmt)

                        # A request already in the queue isn't inserted again, so the row count is the number of new
                        # requests, also when another client adds the same request at the same time.
                        insert_stmt_with_ignore = self._build_insert_stmt_with_ignore(self._ITEM_TABLE, insert_values)
                        result = await session.execute(insert_stmt_with_ignore)
                        result = cast('CursorResult', result) if not isinstance(result, CursorResult) else result
                        new_request_count += result.rowcount

                await self._add_buffer_record(
                    session,
                    update_modified_at=True,
                    delta_pending_request_count=new_request_count,
                    delta_total_request_count=new_request_count,
                )

                await session.commit()
                processed_requests.extend(transaction_processed_requests)
            except TRANSIENT_ERRORS as e:
                logger.debug('Failed add requests to DB with error: %s', e)
                # The rollback is best effort, so the requests come back unprocessed even when the database is
                # unreachable.
                with suppress(TimeoutError, SQLAlchemyError, OSError):
                    await session.rollback()
                # The requests and the buffer record that counts them commit together, so a failed add leaves the counts
                # right. Its timestamps never reach the database, so the next write writes them at once.
                self._timestamp_throttle.reset()
                transaction_processed_requests.clear()
                unprocessed_requests.extend(
                    [
                        UnprocessedRequest(
                            unique_key=request.unique_key,
                            url=request.url,
                            method=request.method,
                        )
                        for request in unique_requests.values()
                        if request.unique_key in transaction_processed_requests_unique_keys
                    ]
                )

        return AddRequestsResponse(
            processed_requests=processed_requests,
            unprocessed_requests=unprocessed_requests,
        )

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def get_request(self, unique_key: str) -> Request | None:
        request_id = self._get_int_id_from_unique_key(unique_key)

        stmt = select(self._ITEM_TABLE).where(
            self._ITEM_TABLE.request_queue_id == self._id, self._ITEM_TABLE.request_id == request_id
        )
        async with self.get_session(with_simple_commit=True) as session:
            result = await session.execute(stmt)
            request_db = result.scalar_one_or_none()

            if request_db is None:
                logger.warning('Request with ID "%s" not found in the queue.', unique_key)
                return None

            await self._add_buffer_record(session)

        return Request.model_validate_json(request_db.data)

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def fetch_next_request(self) -> Request | None:
        while True:
            while self._pending_fetch_cache:
                cached_request = self._pending_fetch_cache.popleft()
                lock_left = min(cached_request.blocked_until) - datetime.now(UTC)
                if lock_left >= self._block_request_time - self._BATCH_LOCK_SLACK:
                    return cached_request.request
                if await self._relock_cached_request(cached_request):
                    return cached_request.request

            async with self._fetch_lock:
                # The batch fetched while this call waited for the lock may have filled the cache. Its requests are
                # handed out outside the lock, so that concurrent calls don't wait for each other's re-locks.
                if not self._pending_fetch_cache and not await self._fetch_batch():
                    return None

    async def _relock_cached_request(self, cached_request: _CachedRequest) -> bool:
        """Lock a cached request for the whole block time from now, unless this client no longer holds the lock.

        The lock expiry must still be the one this client wrote, so a request that another client or a later batch of
        this client fetched after the lock expired isn't handed out again.
        """
        request_id = self._get_int_id_from_unique_key(cached_request.request.unique_key)
        relocked_until = None

        try:
            async with self.get_session(with_simple_commit=True) as session:
                # Waiting for a connection from the pool mustn't shorten the lock.
                await session.connection()
                relocked_until = datetime.now(UTC) + self._block_request_time
                stmt = (
                    update(self._ITEM_TABLE)
                    .where(
                        self._ITEM_TABLE.request_queue_id == self._id,
                        self._ITEM_TABLE.request_id == request_id,
                        self._ITEM_TABLE.client_key == self.client_key,
                        self._ITEM_TABLE.time_blocked_until.in_(cached_request.blocked_until),
                    )
                    .values(time_blocked_until=relocked_until)
                )
                result = await session.execute(stmt)
        except BaseException:
            # A re-lock that failed may still have committed, so its expiry is accepted when the retry re-locks.
            blocked_until = cached_request.blocked_until
            if relocked_until is not None:
                blocked_until = (*blocked_until, relocked_until)
            self._pending_fetch_cache.appendleft(_CachedRequest(cached_request.request, blocked_until))
            raise

        result = cast('CursorResult', result) if not isinstance(result, CursorResult) else result
        if result.rowcount == 1:
            return True

        logger.debug(
            'Skipping a fetched request whose lock this client lost',
            extra=request_log_extra(cached_request.request),
        )
        return False

    async def _fetch_batch(self) -> bool:
        """Block the next batch of requests for this client and cache it, or return `False` if there are none to block.

        A stored request that can't be loaded is marked as handled, so a batch may leave the cache empty.
        """
        dialect = self._storage_backend.get_dialect_name()
        requests = list[Request]()
        load_error_count = 0

        async with self.get_session(with_simple_commit=True) as session:
            # Waiting for a connection from the pool mustn't shorten the lock.
            await session.connection()
            now = datetime.now(UTC)
            block_until = now + self._block_request_time

            # Get available requests not blocked by another client
            stmt = (
                select(self._ITEM_TABLE)
                .where(
                    self._ITEM_TABLE.request_queue_id == self._id,
                    self._ITEM_TABLE.is_handled == False,  # noqa: E712
                    or_(self._ITEM_TABLE.time_blocked_until.is_(None), self._ITEM_TABLE.time_blocked_until < now),
                )
                .order_by(self._ITEM_TABLE.sequence_number.asc())
                .limit(self._MAX_BATCH_FETCH_SIZE)
            )

            # We use the `skip_locked` database mechanism to prevent the 'interception' of requests by another client
            if dialect in {'postgresql', 'mysql', 'mariadb'}:
                stmt = stmt.with_for_update(skip_locked=True)
                result = await session.execute(stmt)
                requests_db = result.scalars().all()

                if not requests_db:
                    return False

                # All requests received have already been reserved for update with the help of `skip_locked`.
                request_ids = {r.request_id for r in requests_db}

                update_stmt = (
                    update(self._ITEM_TABLE)
                    .where(self._ITEM_TABLE.request_queue_id == self._id, self._ITEM_TABLE.request_id.in_(request_ids))
                    .values(time_blocked_until=block_until, client_key=self.client_key)
                )
                await session.execute(update_stmt)

                blocked_ids = request_ids
            else:
                # For other databases, we first select the requests, then try to update them to be blocked.
                result = await session.execute(stmt)
                requests_db = result.scalars().all()

                if not requests_db:
                    return False

                request_ids = {r.request_id for r in requests_db}

                update_stmt = (
                    update(self._ITEM_TABLE)
                    .where(
                        self._ITEM_TABLE.request_queue_id == self._id,
                        self._ITEM_TABLE.request_id.in_(request_ids),
                        self._ITEM_TABLE.is_handled == False,  # noqa: E712
                        or_(self._ITEM_TABLE.time_blocked_until.is_(None), self._ITEM_TABLE.time_blocked_until < now),
                    )
                    .values(time_blocked_until=block_until, client_key=self.client_key)
                    .returning(self._ITEM_TABLE.request_id)
                )

                update_result = await session.execute(update_stmt)
                blocked_ids = {row[0] for row in update_result.fetchall()}

                if not blocked_ids:
                    await session.rollback()
                    return False

            for request_db in requests_db:
                if request_db.request_id not in blocked_ids:
                    continue

                try:
                    request = Request.model_validate_json(request_db.data)
                except Exception as exc:
                    # Not only a `ValidationError`, a header that isn't a string raises an `AttributeError`.
                    load_error_count += 1
                    await self._mark_unloadable_request(session, request_db, exc)
                else:
                    requests.append(request)

            await self._add_buffer_record(
                session,
                update_modified_at=load_error_count > 0,
                delta_pending_request_count=-load_error_count,
                delta_handled_request_count=load_error_count,
            )

        self._pending_fetch_cache.extend(_CachedRequest(request, (block_until,)) for request in requests)
        return True

    async def _mark_unloadable_request(self, session: AsyncSession, request_db: RequestDb, error: Exception) -> None:
        """Log a stored request that can't be loaded and mark it as handled, in the transaction that blocked it."""
        # The ID is a hash of the unique key, so it's logged only when the data has no readable key.
        record = load_json_object(request_db.data) or {}
        unique_key = record.get('uniqueKey') or request_db.request_id
        # Logged before the commit, which may have marked the request even when it fails.
        logger.error('Stored request "%s" could not be loaded and is marked as handled: %r', unique_key, error)

        stmt = (
            update(self._ITEM_TABLE)
            .where(
                self._ITEM_TABLE.request_queue_id == self._id,
                self._ITEM_TABLE.request_id == request_db.request_id,
            )
            .values(
                is_handled=True,
                time_blocked_until=None,
                client_key=None,
                data=add_load_error(request_db.data, error),
            )
        )
        await session.execute(stmt)

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def mark_request_as_handled(self, request: Request) -> ProcessedRequest | None:
        request_id = self._get_int_id_from_unique_key(request.unique_key)

        # Update the request's handled_at timestamp.
        if request.handled_at is None:
            request.handled_at = datetime.now(UTC)

        # Update request in Db
        stmt = (
            update(self._ITEM_TABLE)
            .where(self._ITEM_TABLE.request_queue_id == self._id, self._ITEM_TABLE.request_id == request_id)
            .values(
                is_handled=True, time_blocked_until=None, client_key=None, data=request.model_dump_json(by_alias=True)
            )
        )
        async with self.get_session(with_simple_commit=True) as session:
            result = await session.execute(stmt.where(self._ITEM_TABLE.is_handled == False))  # noqa: E712
            result = cast('CursorResult', result) if not isinstance(result, CursorResult) else result
            handled_delta = result.rowcount

            # A request handled before, by a retried call or by another client after its lock expired, is updated
            # without being counted again.
            if handled_delta == 0:
                result = await session.execute(stmt)
                result = cast('CursorResult', result) if not isinstance(result, CursorResult) else result

                if result.rowcount == 0:
                    logger.warning('Request %s not found in database.', request.unique_key)
                    return None

            await self._add_buffer_record(
                session,
                update_modified_at=True,
                delta_pending_request_count=-handled_delta,
                delta_handled_request_count=handled_delta,
            )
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
        request_id = self._get_int_id_from_unique_key(request.unique_key)

        # Only the client whose `client_key` the request carries reclaims it, even after the lock expired. Marking a
        # request as handled clears its `client_key`, so a handled request isn't reclaimed either.
        stmt = update(self._ITEM_TABLE).where(
            self._ITEM_TABLE.request_queue_id == self._id,
            self._ITEM_TABLE.request_id == request_id,
            self._ITEM_TABLE.client_key == self.client_key,
        )

        async with self.get_session(with_simple_commit=True) as session:
            sequence_numbers = await self._reserve_sequence_numbers(session, count=1, forefront=forefront)
            new_sequence = sequence_numbers[0]
            # Release the state row lock before updating the request, as in `add_batch_of_requests`.
            await session.commit()

            block_until = datetime.now(UTC) + self._block_request_time

            # Update sequence number if changing priority
            if forefront:
                # Extend blocking for forefront request, it is considered blocked by the current client.
                stmt = stmt.values(
                    sequence_number=new_sequence,
                    time_blocked_until=block_until,
                    data=request.model_dump_json(by_alias=True),
                )
            else:
                stmt = stmt.values(
                    sequence_number=new_sequence,
                    time_blocked_until=None,
                    client_key=None,
                    data=request.model_dump_json(by_alias=True),
                )

            result = await session.execute(stmt)
            result = cast('CursorResult', result) if not isinstance(result, CursorResult) else result

            if result.rowcount == 0:
                logger.debug(
                    "Skipping the reclaim of a request that isn't in progress in this client",
                    extra=request_log_extra(request),
                )
                return None
            await self._add_buffer_record(session, update_modified_at=True)

        # put the forefront request at the beginning of the cache
        if forefront:
            self._pending_fetch_cache.appendleft(_CachedRequest(request, (block_until,)))

        return ProcessedRequest(
            unique_key=request.unique_key,
            was_already_present=True,
            was_already_handled=False,
        )

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def is_empty(self) -> bool:
        # Requests buffered for fetching mean the queue is not empty.
        if self._pending_fetch_cache:
            return False

        # A batch fetch in flight hasn't committed its block yet, so the query below would still count its requests.
        async with self._fetch_lock:
            if self._pending_fetch_cache:
                return False

            now = datetime.now(UTC)

            # Check if there are any unhandled requests that are not blocked.
            async with self.get_session(with_simple_commit=True) as session:
                stmt = select(
                    exists().where(
                        self._ITEM_TABLE.request_queue_id == self._id,
                        self._ITEM_TABLE.is_handled == False,  # noqa: E712
                        or_(self._ITEM_TABLE.time_blocked_until.is_(None), self._ITEM_TABLE.time_blocked_until < now),
                    )
                )
                result = await session.execute(stmt)

                await self._add_buffer_record(session)

                return not result.scalar()

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def is_finished(self) -> bool:
        # Requests locked by any client, this one's cached requests included, are unhandled too.
        stmt = select(
            exists().where(
                self._ITEM_TABLE.request_queue_id == self._id,
                self._ITEM_TABLE.is_handled == False,  # noqa: E712
            )
        )

        async with self.get_session(with_simple_commit=True) as session:
            result = await session.execute(stmt)
            has_unhandled_requests = result.scalar()
            await self._add_buffer_record(session)

        if has_unhandled_requests:
            return False

        # A finished queue whose counts drifted has its requests recounted by a later metadata read.
        metadata = await self._get_metadata(RequestQueueMetadata)
        if metadata.pending_request_count != 0:
            async with self.get_session(with_simple_commit=True) as session:
                await self._add_buffer_record(session, recalculate=True)

        return True

    async def _release_pending_fetch_cache(self) -> None:
        """Unlock the prefetched requests that this client has not handed out, so that other clients can fetch them.

        If the database is unreachable, the requests stay locked until their `time_blocked_until` expires.
        """
        if not self._pending_fetch_cache:
            return

        request_ids = {
            self._get_int_id_from_unique_key(cached.request.unique_key) for cached in self._pending_fetch_cache
        }
        self._pending_fetch_cache.clear()

        # The `client_key` condition skips requests whose lock expired and was taken by another client.
        stmt = (
            update(self._ITEM_TABLE)
            .where(
                self._ITEM_TABLE.request_queue_id == self._id,
                self._ITEM_TABLE.request_id.in_(request_ids),
                self._ITEM_TABLE.client_key == self.client_key,
            )
            .values(time_blocked_until=None, client_key=None)
        )

        try:
            async with self.get_session(with_simple_commit=True) as session:
                await session.execute(stmt)
        except (SQLAlchemyError, OSError) as e:
            logger.debug('Failed to release prefetched requests with error: %s', e)

    async def _reserve_sequence_numbers(self, session: AsyncSession, *, count: int, forefront: bool) -> range:
        """Take the next `count` sequence numbers, locking the state row until the transaction ends."""
        if forefront:
            counter = RequestQueueStateDb.forefront_sequence_counter
            step = -1
        else:
            counter = RequestQueueStateDb.sequence_counter
            step = 1

        update_stmt = (
            update(RequestQueueStateDb)
            .where(RequestQueueStateDb.request_queue_id == self._id)
            .values({counter: counter + step * count})
        )
        result = await session.execute(update_stmt)
        result = cast('CursorResult', result) if not isinstance(result, CursorResult) else result

        if result.rowcount == 0:
            # The state row is created on first use, possibly by several clients at once. An upsert locks an existing
            # row exclusively, while an insert that ignores it takes a shared lock that deadlocks on MySQL.
            upsert_stmt = self._build_upsert_stmt(
                RequestQueueStateDb,
                {'request_queue_id': self._id},
                update_columns=['request_queue_id'],
                conflict_cols=['request_queue_id'],
            )
            await session.execute(upsert_stmt)
            await session.execute(update_stmt)

        result = await session.execute(select(counter).where(RequestQueueStateDb.request_queue_id == self._id))
        new_counter = result.scalar_one()

        return range(new_counter - step * count, new_counter, step)

    @override
    async def set_expected_request_processing_time(self, processing_time: timedelta) -> None:
        # Only raised, so a short expected processing time never cuts the default block.
        self._block_request_time = max(self._block_request_time, processing_time + self._BATCH_LOCK_SLACK)

    @retry_on_error(*TRANSIENT_ERRORS)
    @override
    async def extend_request_processing_time(self, request: Request, delta: timedelta) -> bool:
        if delta <= timedelta(0):
            raise ValueError(f'The lock extension must be positive, got {delta}.')

        request_id = self._get_int_id_from_unique_key(request.unique_key)
        held_by_this_client = (
            self._ITEM_TABLE.request_queue_id == self._id,
            self._ITEM_TABLE.request_id == request_id,
            self._ITEM_TABLE.client_key == self.client_key,
            self._ITEM_TABLE.time_blocked_until >= datetime.now(UTC),
        )

        async with self.get_session(with_simple_commit=True) as session:
            select_stmt = select(self._ITEM_TABLE.time_blocked_until).where(*held_by_this_client)
            select_result = await session.execute(select_stmt)
            blocked_until = select_result.scalar_one_or_none()
            if blocked_until is None:
                return False

            # Matching the expiry read above leaves the row untouched if the request was locked anew in between.
            update_stmt = (
                update(self._ITEM_TABLE)
                .where(*held_by_this_client, self._ITEM_TABLE.time_blocked_until == blocked_until)
                .values(time_blocked_until=blocked_until + delta)
            )
            result = await session.execute(update_stmt)
            result = cast('CursorResult', result) if not isinstance(result, CursorResult) else result

        return result.rowcount == 1

    @override
    def _specific_update_metadata(
        self,
        new_handled_request_count: int | None = None,
        new_pending_request_count: int | None = None,
        new_total_request_count: int | None = None,
        delta_handled_request_count: int | None = None,
        delta_pending_request_count: int | None = None,
        delta_total_request_count: int | None = None,
        **_kwargs: dict[str, Any],
    ) -> dict[str, Any]:
        """Update the request queue metadata in the database.

        Args:
            new_handled_request_count: If provided, update the handled_request_count to this value.
            new_pending_request_count: If provided, update the pending_request_count to this value.
            new_total_request_count: If provided, update the total_request_count to this value.
            delta_handled_request_count: If provided, add this value to the handled_request_count.
            delta_pending_request_count: If provided, add this value to the pending_request_count.
            delta_total_request_count: If provided, add this value to the total_request_count.
        """
        values_to_set: dict[str, Any] = {}

        if new_handled_request_count is not None:
            values_to_set['handled_request_count'] = new_handled_request_count
        elif delta_handled_request_count is not None:
            values_to_set['handled_request_count'] = (
                self._METADATA_TABLE.handled_request_count + delta_handled_request_count
            )

        if new_pending_request_count is not None:
            values_to_set['pending_request_count'] = new_pending_request_count
        elif delta_pending_request_count is not None:
            values_to_set['pending_request_count'] = (
                self._METADATA_TABLE.pending_request_count + delta_pending_request_count
            )

        if new_total_request_count is not None:
            values_to_set['total_request_count'] = new_total_request_count
        elif delta_total_request_count is not None:
            values_to_set['total_request_count'] = self._METADATA_TABLE.total_request_count + delta_total_request_count

        return values_to_set

    @staticmethod
    @lru_cache(maxsize=10000)
    def _get_int_id_from_unique_key(unique_key: str) -> int:
        """Generate a deterministic integer ID for a unique_key.

        Args:
            unique_key: Unique key to be used to generate ID.

        Returns:
            An integer ID based on the unique_key.
        """
        hashed_key = sha256(unique_key.encode('utf-8')).hexdigest()
        name_length = 15
        return int(hashed_key[:name_length], 16)

    @override
    def _prepare_buffer_data(
        self,
        delta_handled_request_count: int | None = None,
        delta_pending_request_count: int | None = None,
        delta_total_request_count: int | None = None,
        *,
        recalculate: bool = False,
        **_kwargs: Any,
    ) -> dict[str, Any]:
        """Prepare request queue specific buffer data.

        Args:
            delta_handled_request_count: If provided, add this value to the handled_request_count.
            delta_pending_request_count: If provided, add this value to the pending_request_count.
            delta_total_request_count: If provided, add this value to the total_request_count.
            recalculate: If True, recount the handled, pending and total request counts from the request table.
        """
        buffer_data: dict[str, Any] = {}

        if delta_handled_request_count:
            buffer_data['delta_handled_count'] = delta_handled_request_count

        if delta_pending_request_count:
            buffer_data['delta_pending_count'] = delta_pending_request_count

        if delta_total_request_count:
            buffer_data['delta_total_count'] = delta_total_request_count

        if recalculate:
            buffer_data['need_recalc'] = True

        return buffer_data

    @override
    async def _apply_buffer_updates(self, session: AsyncSession) -> tuple[int, int | None]:
        aggregations: list[ColumnElement[Any]] = [
            func.count().label('record_count'),
            func.max(self._BUFFER_TABLE.id).label('max_id'),
            func.max(self._BUFFER_TABLE.accessed_at).label('max_accessed_at'),
            func.max(self._BUFFER_TABLE.modified_at).label('max_modified_at'),
            func.sum(self._BUFFER_TABLE.delta_handled_count).label('delta_handled_count'),
            func.sum(self._BUFFER_TABLE.delta_pending_count).label('delta_pending_count'),
            func.sum(self._BUFFER_TABLE.delta_total_count).label('delta_total_count'),
        ]

        if self._storage_backend.get_dialect_name() == 'postgresql':
            aggregations.append(func.bool_or(self._BUFFER_TABLE.need_recalc).label('need_recalc'))
        else:
            aggregations.append(func.max(self._BUFFER_TABLE.need_recalc).label('need_recalc'))

        aggregation_stmt = select(*aggregations).where(self._BUFFER_TABLE.storage_id == self._id)

        result = await session.execute(aggregation_stmt)
        row = result.one()

        if row.need_recalc:
            return await self._apply_recount(session)

        await self._update_metadata(
            session,
            **_QueueMetadataUpdateParams(
                accessed_at=row.max_accessed_at,
                modified_at=row.max_modified_at,
                delta_handled_request_count=row.delta_handled_count,
                delta_pending_request_count=row.delta_pending_count,
                delta_total_request_count=row.delta_total_count,
            ),
        )
        return row.record_count, row.max_id

    async def _apply_recount(self, session: AsyncSession) -> tuple[int, int | None]:
        """Apply the timestamps of the buffer records and set the request counts to a recount of the queue's requests.

        The requests and the buffer records are counted in one statement, from one snapshot, so a request marked as
        handled after the buffer was aggregated is counted only together with its buffer record, which is then deleted
        with the others.

        Returns:
            The number of buffer records the recount covers and the highest ID among them.
        """
        total_count_stmt = (
            select(func.count())
            .select_from(self._ITEM_TABLE)
            .where(self._ITEM_TABLE.request_queue_id == self._id)
            .scalar_subquery()
        )
        handled_count_stmt = (
            select(func.count())
            .select_from(self._ITEM_TABLE)
            .where(self._ITEM_TABLE.request_queue_id == self._id, self._ITEM_TABLE.is_handled.is_(True))
            .scalar_subquery()
        )
        count_stmt = select(
            func.count().label('record_count'),
            func.max(self._BUFFER_TABLE.id).label('max_id'),
            func.max(self._BUFFER_TABLE.accessed_at).label('max_accessed_at'),
            func.max(self._BUFFER_TABLE.modified_at).label('max_modified_at'),
            total_count_stmt.label('total_count'),
            handled_count_stmt.label('handled_count'),
        ).where(self._BUFFER_TABLE.storage_id == self._id)

        result = await session.execute(count_stmt)
        row = result.one()

        await self._update_metadata(
            session,
            **_QueueMetadataUpdateParams(
                accessed_at=row.max_accessed_at,
                modified_at=row.max_modified_at,
                new_total_request_count=row.total_count,
                new_handled_request_count=row.handled_count,
                new_pending_request_count=row.total_count - row.handled_count,
            ),
        )
        return row.record_count, row.max_id
