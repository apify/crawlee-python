from __future__ import annotations

from collections import deque
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from hashlib import sha256
from logging import getLogger
from typing import TYPE_CHECKING, Any, NotRequired, Self, cast

from sqlalchemy import CursorResult, exists, func, or_, select, update
from sqlalchemy.exc import ProgrammingError, SQLAlchemyError
from sqlalchemy.orm import load_only
from typing_extensions import override

from crawlee import Request
from crawlee._utils.crypto import crypto_random_object_id
from crawlee._utils.retry import retry_on_error
from crawlee.storage_backends._base import RequestQueueBackend
from crawlee.storage_backends.models import (
    AddRequestsResponse,
    ProcessedRequest,
    RequestQueueMetadata,
    UnprocessedRequest,
)

from ._backend_mixin import MetadataUpdateParams, SqlBackendMixin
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
    recalculate: NotRequired[bool]
    update_had_multiple_clients: NotRequired[bool]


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
    - `request_queues` table: Contains queue metadata (id, name, timestamps, request counts, multi-client flag)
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
    """How long a fetched request stays blocked unless a longer expected processing time is set."""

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

        self._pending_fetch_cache: deque[Request] = deque()
        """Cache for requests: ordered by sequence number."""

        self.client_key = crypto_random_object_id(length=32)[:32]
        """Unique identifier for this client instance."""

        self._had_multiple_clients = False
        """Indicates whether the queue has been accessed by multiple clients."""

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
                'had_multiple_clients': False,
                'handled_request_count': 0,
                'pending_request_count': 0,
                'total_request_count': 0,
            },
        )

    @retry_on_error(SQLAlchemyError)
    @override
    async def get_metadata(self) -> RequestQueueMetadata:
        # The database is a single place of truth
        metadata = await self._get_metadata(RequestQueueMetadata)
        self._had_multiple_clients = metadata.had_multiple_clients
        return metadata

    @retry_on_error(SQLAlchemyError)
    @override
    async def drop(self) -> None:
        """Delete this request queue and all its records from the database.

        This operation is irreversible. Uses CASCADE deletion to remove all related records.
        """
        await self._drop()

        self._pending_fetch_cache.clear()

    @retry_on_error(SQLAlchemyError)
    @override
    async def purge(self) -> None:
        """Remove all items from this dataset while keeping the dataset structure.

        Resets pending_request_count and handled_request_count to 0 and deletes all records from request_queue_records
        table.
        """
        now = datetime.now(UTC)
        await self._purge(
            metadata_kwargs=_QueueMetadataUpdateParams(
                accessed_at=now,
                modified_at=now,
                new_pending_request_count=0,
                new_handled_request_count=0,
                new_total_request_count=0,
            )
        )

        # Clear recoverable state
        self._pending_fetch_cache.clear()

    @override
    async def add_batch_of_requests(
        self,
        requests: Sequence[Request],
        *,
        forefront: bool = False,
    ) -> AddRequestsResponse:
        if not requests:
            return AddRequestsResponse(processed_requests=[], unprocessed_requests=[])

        # Clear empty cache since we're adding requests
        processed_requests = []
        unprocessed_requests = []
        transaction_processed_requests = []
        transaction_processed_requests_unique_keys = set()

        approximate_new_request = 0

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
            except ProgrammingError:
                # A `ProgrammingError`, such as a missing table or permission on PostgreSQL, doesn't go away on a retry.
                raise
            except (TimeoutError, SQLAlchemyError, OSError) as e:
                logger.debug('Failed to add requests to DB with error: %s', e)
                # asyncpg raises connection errors as a plain `OSError` and a connect timeout as `TimeoutError`. Nothing
                # has been written yet, so the caller can retry the whole batch.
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
                elif existing_req_db and existing_req_db.is_handled:
                    processed_requests.append(
                        ProcessedRequest(
                            unique_key=request.unique_key,
                            was_already_present=True,
                            was_already_handled=True,
                        )
                    )
                # Already in progress in one of the clients
                elif existing_req_db and existing_req_db.time_blocked_until:
                    processed_requests.append(
                        ProcessedRequest(
                            unique_key=request.unique_key,
                            was_already_present=True,
                            was_already_handled=False,
                        )
                    )
                # Request in database but not yet handled and not in progress
                elif existing_req_db and not existing_req_db.is_handled and not existing_req_db.time_blocked_until:
                    # Forefront request, update its sequence number
                    if forefront:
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
                    # Regular request, keep its position
                    else:
                        processed_requests.append(
                            ProcessedRequest(
                                unique_key=request.unique_key,
                                was_already_present=True,
                                was_already_handled=False,
                            )
                        )
                # Unexpected condition
                else:
                    unprocessed_requests.append(
                        UnprocessedRequest(
                            unique_key=request.unique_key,
                            url=request.url,
                            method=request.method,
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

                    # Insert in `request_id` order, so concurrent batches lock their rows in the same order.
                    insert_values.sort(key=lambda value: value['request_id'])

                    if forefront:
                        # If the request already exists in the database, we update the sequence_number
                        # by shifting request to the left.
                        upsert_stmt = self._build_upsert_stmt(
                            self._ITEM_TABLE,
                            insert_values,
                            update_columns=['sequence_number'],
                            conflict_cols=['request_id', 'request_queue_id'],
                        )
                        result = await session.execute(upsert_stmt)
                    else:
                        # If the request already exists in the database, we ignore this request when inserting.
                        insert_stmt_with_ignore = self._build_insert_stmt_with_ignore(self._ITEM_TABLE, insert_values)
                        result = await session.execute(insert_stmt_with_ignore)

                    result = cast('CursorResult', result) if not isinstance(result, CursorResult) else result
                    approximate_new_request += result.rowcount

                await self._add_buffer_record(
                    session,
                    update_modified_at=True,
                    delta_pending_request_count=approximate_new_request,
                    delta_total_request_count=approximate_new_request,
                )

                await session.commit()
                processed_requests.extend(transaction_processed_requests)
            except ProgrammingError:
                # A `ProgrammingError`, such as a missing table or permission on PostgreSQL, doesn't go away on a retry.
                raise
            except (TimeoutError, SQLAlchemyError, OSError) as e:
                logger.debug('Failed add requests to DB with error: %s', e)
                # The rollback and recount are best effort, so the requests come back unprocessed even when the database
                # is unreachable.
                try:
                    await session.rollback()
                    await self._add_buffer_record(
                        session,
                        update_modified_at=True,
                        recalculate=True,
                    )
                    await session.commit()
                except (TimeoutError, SQLAlchemyError, OSError) as recount_error:
                    logger.debug('Failed to recount requests after a failed add: %s', recount_error)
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

    @retry_on_error(SQLAlchemyError)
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

    @retry_on_error(SQLAlchemyError)
    @override
    async def fetch_next_request(self) -> Request | None:
        if self._pending_fetch_cache:
            return self._pending_fetch_cache.popleft()

        now = datetime.now(UTC)
        block_until = now + self._block_request_time
        dialect = self._storage_backend.get_dialect_name()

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

        requests_db = None

        async with self.get_session(with_simple_commit=True) as session:
            # We use the `skip_locked` database mechanism to prevent the 'interception' of requests by another client
            if dialect in {'postgresql', 'mysql', 'mariadb'}:
                stmt = stmt.with_for_update(skip_locked=True)
                result = await session.execute(stmt)
                requests_db = result.scalars().all()

                if not requests_db:
                    return None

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
                    return None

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
                    return None

            await self._add_buffer_record(session)

        if not requests_db:
            return None

        requests = [Request.model_validate_json(r.data) for r in requests_db if r.request_id in blocked_ids]

        if not requests:
            return None

        self._pending_fetch_cache.extend(requests[1:])

        return requests[0]

    @retry_on_error(SQLAlchemyError)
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
            result = await session.execute(stmt)
            result = cast('CursorResult', result) if not isinstance(result, CursorResult) else result

            if result.rowcount == 0:
                logger.warning('Request %s not found in database.', request.unique_key)
                return None

            await self._add_buffer_record(
                session, update_modified_at=True, delta_pending_request_count=-1, delta_handled_request_count=1
            )
        return ProcessedRequest(
            unique_key=request.unique_key,
            was_already_present=True,
            was_already_handled=True,
        )

    @retry_on_error(SQLAlchemyError)
    @override
    async def reclaim_request(
        self,
        request: Request,
        *,
        forefront: bool = False,
    ) -> ProcessedRequest | None:
        request_id = self._get_int_id_from_unique_key(request.unique_key)

        stmt = update(self._ITEM_TABLE).where(
            self._ITEM_TABLE.request_queue_id == self._id, self._ITEM_TABLE.request_id == request_id
        )

        async with self.get_session(with_simple_commit=True) as session:
            sequence_numbers = await self._reserve_sequence_numbers(session, count=1, forefront=forefront)
            new_sequence = sequence_numbers[0]
            # Release the state row lock before updating the request, as in `add_batch_of_requests`.
            await session.commit()

            # Update sequence number if changing priority
            if forefront:
                now = datetime.now(UTC)
                block_until = now + self._block_request_time
                # Extend blocking for forefront request, it is considered blocked by the current client.
                stmt = stmt.values(
                    sequence_number=new_sequence,
                    time_blocked_until=block_until,
                    client_key=self.client_key,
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
                logger.warning('Request %s not found in database.', request.unique_key)
                return None
            await self._add_buffer_record(session, update_modified_at=True)

        # put the forefront request at the beginning of the cache
        if forefront:
            self._pending_fetch_cache.appendleft(request)

        return ProcessedRequest(
            unique_key=request.unique_key,
            was_already_present=True,
            was_already_handled=False,
        )

    @retry_on_error(SQLAlchemyError)
    @override
    async def is_empty(self) -> bool:
        # Requests buffered for fetching mean the queue is not empty.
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

    @retry_on_error(SQLAlchemyError)
    @override
    async def is_finished(self) -> bool:
        # If the queue is not empty, it is not finished
        if not await self.is_empty():
            return False

        metadata = await self.get_metadata()

        async with self.get_session(with_simple_commit=True) as session:
            # If there are no pending requests, check if there are any buffered updates
            if metadata.pending_request_count == 0:
                # Check for active buffer lock (indicates pending buffer processing)
                buffer_lock_stmt = select(self._METADATA_TABLE.buffer_locked_until).where(
                    self._METADATA_TABLE.id == self._id
                )
                buffer_lock_result = await session.execute(buffer_lock_stmt)
                buffer_locked_until = buffer_lock_result.scalar()

                # If buffer is locked, there are pending updates being processed
                if buffer_locked_until is not None:
                    await self._add_buffer_record(session)
                    return False

                # Check if there are any buffered updates that might change the pending count
                buffer_check_stmt = select(
                    exists().where(
                        (self._BUFFER_TABLE.storage_id == self._id)
                        & (
                            (self._BUFFER_TABLE.delta_pending_count != 0) | (self._BUFFER_TABLE.need_recalc == True)  # noqa: E712
                        )
                    )
                )
                buffer_result = await session.execute(buffer_check_stmt)
                has_pending_buffer_updates = buffer_result.scalar()

                await self._add_buffer_record(session)

                # If there are no pending requests and no buffered updates, the queue is finished
                return not has_pending_buffer_updates

            # There are pending requests (may be inaccurate), ensure recalculated metadata
            await self._add_buffer_record(session, update_modified_at=True, recalculate=True)

        return False

    async def _release_pending_fetch_cache(self) -> None:
        """Unlock the prefetched requests that this client has not handed out, so that other clients can fetch them.

        If the database is unreachable, the requests stay locked until their `time_blocked_until` expires.
        """
        if not self._pending_fetch_cache:
            return

        request_ids = {self._get_int_id_from_unique_key(request.unique_key) for request in self._pending_fetch_cache}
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
        self._block_request_time = max(self._block_request_time, processing_time)

    @retry_on_error(SQLAlchemyError)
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
        *,
        recalculate: bool = False,
        update_had_multiple_clients: bool = False,
        **_kwargs: dict[str, Any],
    ) -> dict[str, Any]:
        """Update the request queue metadata in the database.

        Args:
            session: The SQLAlchemy session to use for database operations.
            new_handled_request_count: If provided, update the handled_request_count to this value.
            new_pending_request_count: If provided, update the pending_request_count to this value.
            new_total_request_count: If provided, update the total_request_count to this value.
            delta_handled_request_count: If provided, add this value to the handled_request_count.
            delta_pending_request_count: If provided, add this value to the pending_request_count.
            delta_total_request_count: If provided, add this value to the total_request_count.
            recalculate: If True, recalculate the pending_request_count, and total_request_count on request table.
            update_had_multiple_clients: If True, set had_multiple_clients to True.
        """
        values_to_set: dict[str, Any] = {}

        if update_had_multiple_clients:
            values_to_set['had_multiple_clients'] = True

        if recalculate:
            stmt = (
                update(self._METADATA_TABLE)
                .where(self._METADATA_TABLE.request_queue_id == self._id)
                .values(
                    pending_request_count=(
                        select(func.count())
                        .select_from(self._ITEM_TABLE)
                        .where(self._ITEM_TABLE.request_queue_id == self._id, self._ITEM_TABLE.is_handled.is_(False))
                        .scalar_subquery()
                    ),
                    total_request_count=(
                        select(func.count())
                        .select_from(self._ITEM_TABLE)
                        .where(self._ITEM_TABLE.request_queue_id == self._id)
                        .scalar_subquery()
                    ),
                    handled_request_count=(
                        select(func.count())
                        .select_from(self._ITEM_TABLE)
                        .where(self._ITEM_TABLE.request_queue_id == self._id, self._ITEM_TABLE.is_handled.is_(True))
                        .scalar_subquery()
                    ),
                )
            )

            values_to_set['custom_stmt'] = stmt

        else:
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
                values_to_set['total_request_count'] = (
                    self._METADATA_TABLE.total_request_count + delta_total_request_count
                )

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
            recalculate: If True, recalculate the pending_request_count, and total_request_count on request table.
        """
        buffer_data: dict[str, Any] = {
            'client_id': self.client_key,
        }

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
    async def _apply_buffer_updates(self, session: AsyncSession, max_buffer_id: int) -> None:
        aggregations: list[ColumnElement[Any]] = [
            func.max(self._BUFFER_TABLE.accessed_at).label('max_accessed_at'),
            func.max(self._BUFFER_TABLE.modified_at).label('max_modified_at'),
            func.sum(self._BUFFER_TABLE.delta_handled_count).label('delta_handled_count'),
            func.sum(self._BUFFER_TABLE.delta_pending_count).label('delta_pending_count'),
            func.sum(self._BUFFER_TABLE.delta_total_count).label('delta_total_count'),
        ]

        if not self._had_multiple_clients:
            aggregations.append(func.count(func.distinct(self._BUFFER_TABLE.client_id)).label('unique_clients_count'))

        if self._storage_backend.get_dialect_name() == 'postgresql':
            aggregations.append(func.bool_or(self._BUFFER_TABLE.need_recalc).label('need_recalc'))
        else:
            aggregations.append(func.max(self._BUFFER_TABLE.need_recalc).label('need_recalc'))

        aggregation_stmt = select(*aggregations).where(
            self._BUFFER_TABLE.storage_id == self._id, self._BUFFER_TABLE.id <= max_buffer_id
        )

        result = await session.execute(aggregation_stmt)
        row = result.first()

        if not row:
            return

        await self._update_metadata(
            session,
            **_QueueMetadataUpdateParams(
                accessed_at=row.max_accessed_at,
                modified_at=row.max_modified_at,
                update_had_multiple_clients=not self._had_multiple_clients and row.unique_clients_count > 1,
                delta_handled_request_count=row.delta_handled_count,
                delta_pending_request_count=row.delta_pending_count,
                delta_total_request_count=row.delta_total_count,
                recalculate=bool(row.need_recalc),
            ),
        )
