from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from itertools import chain, repeat
from typing import TYPE_CHECKING, Any
from unittest.mock import DEFAULT, AsyncMock, Mock

import pytest
from sqlalchemy import inspect, select, update
from sqlalchemy.exc import IntegrityError, InterfaceError, OperationalError, ProgrammingError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from crawlee import Request
from crawlee.configuration import Configuration
from crawlee.storage_backends import SqlStorageBackend
from crawlee.storage_backends._sql import _backend_mixin
from crawlee.storage_backends._sql._db_models import RequestDb, RequestQueueMetadataBufferDb, RequestQueueMetadataDb
from crawlee.storage_backends.models import RequestQueueMetadata

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from contextlib import AbstractAsyncContextManager
    from pathlib import Path

    from sqlalchemy import Connection
    from sqlalchemy.ext.asyncio import AsyncConnection

    from crawlee.storage_backends._sql import SqlRequestQueueBackend

MODULE = 'crawlee.storage_backends._sql._request_queue_backend'


@pytest.fixture
def configuration(tmp_path: Path) -> Configuration:
    """Temporary configuration for tests."""
    return Configuration(
        storage_dir=str(tmp_path),
    )


@pytest.fixture
async def rq_backend(
    configuration: Configuration,
) -> AsyncGenerator[SqlRequestQueueBackend, None]:
    """A fixture for a SQL request queue backend."""
    async with SqlStorageBackend() as storage_backend:
        backend = await storage_backend.create_rq_backend(
            name='test-request-queue',
            configuration=configuration,
        )
        yield backend
        await backend.drop()


async def get_blocked_until(rq_backend: SqlRequestQueueBackend, request: Request | None = None) -> datetime | None:
    """Read the lock expiry of the given request, or of the only request in the queue."""
    metadata = await rq_backend.get_metadata()
    async with rq_backend.get_session() as session:
        stmt = select(RequestDb.time_blocked_until).where(RequestDb.request_queue_id == metadata.id)
        if request is not None:
            stmt = stmt.where(RequestDb.request_id == rq_backend._get_int_id_from_unique_key(request.unique_key))
        result = await session.execute(stmt)
        return result.scalar_one()


async def override_stored_fields(
    rq_backend: SqlRequestQueueBackend, request: Request, fields: dict[str, Any] | None
) -> None:
    """Overwrite fields in the stored JSON of the given request, or the whole JSON with plain text for `None`."""
    data = 'not a JSON'
    if fields is not None:
        record = request.model_dump(mode='json', by_alias=True)
        data = json.dumps(record | fields)

    request_id = rq_backend._get_int_id_from_unique_key(request.unique_key)
    async with rq_backend.get_session(with_simple_commit=True) as session:
        await session.execute(update(RequestDb).where(RequestDb.request_id == request_id).values(data=data))


# Helper function that allows you to use inspect with an asynchronous engine
def get_tables(sync_conn: Connection) -> list[str]:
    inspector = inspect(sync_conn)
    return inspector.get_table_names()


async def test_create_tables_with_connection_string(configuration: Configuration, tmp_path: Path) -> None:
    """Test that SQL request queue backend creates tables with a connection string."""
    storage_dir = tmp_path / 'test_table.db'

    async with SqlStorageBackend(connection_string=f'sqlite+aiosqlite:///{storage_dir}') as storage_backend:
        await storage_backend.create_rq_backend(
            name='test-request-queue',
            configuration=configuration,
        )

        async with storage_backend.engine.begin() as conn:
            tables = await conn.run_sync(get_tables)
            assert 'request_queues' in tables
            assert 'request_queue_records' in tables
            assert 'request_queue_state' in tables


async def test_create_tables_with_engine(configuration: Configuration, tmp_path: Path) -> None:
    """Test that SQL request queue backend creates tables with a pre-configured engine."""
    storage_dir = tmp_path / 'test_table.db'

    engine = create_async_engine(f'sqlite+aiosqlite:///{storage_dir}', future=True, echo=False)

    async with SqlStorageBackend(engine=engine) as storage_backend:
        await storage_backend.create_rq_backend(
            name='test-request-queue',
            configuration=configuration,
        )

        async with engine.begin() as conn:
            tables = await conn.run_sync(get_tables)
            assert 'request_queues' in tables
            assert 'request_queue_records' in tables
            assert 'request_queue_state' in tables

    await engine.dispose()


async def test_tables_and_metadata_record(configuration: Configuration) -> None:
    """Test that SQL request queue creates proper tables and metadata records."""
    async with SqlStorageBackend() as storage_backend:
        backend = await storage_backend.create_rq_backend(
            name='test-request-queue',
            configuration=configuration,
        )

        backend_metadata = await backend.get_metadata()

        async with storage_backend.engine.begin() as conn:
            tables = await conn.run_sync(get_tables)
            assert 'request_queues' in tables
            assert 'request_queue_records' in tables
            assert 'request_queue_state' in tables

        async with backend.get_session() as session:
            stmt = select(RequestQueueMetadataDb).where(RequestQueueMetadataDb.name == 'test-request-queue')
            result = await session.execute(stmt)
            orm_metadata = result.scalar_one_or_none()
            metadata = RequestQueueMetadata.model_validate(orm_metadata)
            assert metadata.id == backend_metadata.id
            assert metadata.name == 'test-request-queue'

        await backend.drop()


async def test_request_records_persistence(rq_backend: SqlRequestQueueBackend) -> None:
    """Test that all added requests are persisted and can be retrieved from the database."""
    requests = [
        Request.from_url('https://example.com/1'),
        Request.from_url('https://example.com/2'),
        Request.from_url('https://example.com/3'),
    ]

    await rq_backend.add_batch_of_requests(requests)

    metadata = await rq_backend.get_metadata()

    async with rq_backend.get_session() as session:
        stmt = select(RequestDb).where(RequestDb.request_queue_id == metadata.id)
        result = await session.execute(stmt)
        db_requests = result.scalars().all()
        assert len(db_requests) == 3
    for db_request in db_requests:
        request = json.loads(db_request.data)
        assert request['url'] in ['https://example.com/1', 'https://example.com/2', 'https://example.com/3']


@pytest.mark.parametrize(
    ('forefront', 'expected_sequence_numbers'),
    [
        pytest.param(False, list(range(1, 101)), id='regular'),
        pytest.param(True, list(range(-100, 0)), id='forefront'),
    ],
)
async def test_concurrent_adds_get_unique_sequence_numbers(
    rq_backend: SqlRequestQueueBackend,
    *,
    forefront: bool,
    expected_sequence_numbers: list[int],
) -> None:
    """Test that concurrent `add_batch_of_requests` calls give every request its own sequence number."""
    batches = [[Request.from_url(f'https://example.com/{batch}/{i}') for i in range(5)] for batch in range(20)]

    await asyncio.gather(*(rq_backend.add_batch_of_requests(batch, forefront=forefront) for batch in batches))

    metadata = await rq_backend.get_metadata()

    async with rq_backend.get_session() as session:
        stmt = select(RequestDb.sequence_number).where(RequestDb.request_queue_id == metadata.id)
        result = await session.execute(stmt)
        sequence_numbers = result.scalars().all()

    assert sorted(sequence_numbers) == expected_sequence_numbers


@pytest.mark.parametrize(
    ('forefront', 'expected_sequence_numbers'),
    [
        pytest.param(False, list(range(21, 41)), id='regular'),
        pytest.param(True, list(range(-20, 0)), id='forefront'),
    ],
)
async def test_concurrent_reclaims_get_unique_sequence_numbers(
    rq_backend: SqlRequestQueueBackend,
    *,
    forefront: bool,
    expected_sequence_numbers: list[int],
) -> None:
    """Test that concurrent `reclaim_request` calls give every request its own sequence number."""
    await rq_backend.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(20)])

    fetched = []
    while (request := await rq_backend.fetch_next_request()) is not None:
        fetched.append(request)

    await asyncio.gather(*(rq_backend.reclaim_request(request, forefront=forefront) for request in fetched))

    metadata = await rq_backend.get_metadata()

    async with rq_backend.get_session() as session:
        stmt = select(RequestDb.sequence_number).where(RequestDb.request_queue_id == metadata.id)
        result = await session.execute(stmt)
        sequence_numbers = result.scalars().all()

    assert sorted(sequence_numbers) == expected_sequence_numbers


async def test_drop_removes_records(rq_backend: SqlRequestQueueBackend) -> None:
    """Test that drop removes all records from the database."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])
    metadata = await rq_backend.get_metadata()
    async with rq_backend.get_session() as session:
        stmt = select(RequestDb).where(RequestDb.request_queue_id == metadata.id)
        result = await session.execute(stmt)
        records = result.scalars().all()
        assert len(records) == 1

    await rq_backend.drop()

    async with rq_backend.get_session() as session:
        stmt = select(RequestDb).where(RequestDb.request_queue_id == metadata.id)
        result = await session.execute(stmt)
        records = result.scalars().all()
        assert len(records) == 0
        db_metadata = await session.get(RequestQueueMetadataDb, metadata.id)
        assert db_metadata is None


async def test_metadata_record_updates(rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    """A read records `accessed_at` at most every 5 s, and an add both times, at once when it adds requests."""
    metadata = await rq_backend.get_metadata()
    initial_created = metadata.created_at
    initial_modified = metadata.modified_at

    clock = Mock()
    monkeypatch.setattr(_backend_mixin, 'datetime', clock)

    read_time = metadata.accessed_at + timedelta(seconds=1)
    clock.now.return_value = read_time
    await rq_backend.is_empty()
    clock.now.return_value = read_time + timedelta(seconds=4)
    await rq_backend.is_empty()

    metadata = await rq_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at == read_time
    assert metadata.modified_at == initial_modified

    # The second add comes within the interval of the first, but it records the new request anyway.
    clock.now.return_value = read_time + timedelta(seconds=4)
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    add_time = read_time + timedelta(seconds=5)
    clock.now.return_value = add_time
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/2')])

    # An add of a known request records nothing new.
    clock.now.return_value = read_time + timedelta(seconds=6)
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])

    metadata = await rq_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at == add_time
    assert metadata.modified_at == add_time


async def test_access_after_failed_add_recorded(
    rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read right after an add whose commit fails records `accessed_at`."""
    metadata = await rq_backend.get_metadata()

    clock = Mock()
    monkeypatch.setattr(_backend_mixin, 'datetime', clock)
    clock.now.return_value = metadata.accessed_at + timedelta(seconds=1)
    monkeypatch.setattr('crawlee.storage_backends._utils._retry_sleep', AsyncMock())

    with monkeypatch.context() as mp:
        error = OperationalError('COMMIT', {}, Exception('database is locked'))
        mp.setattr(AsyncSession, 'commit', AsyncMock(side_effect=error))
        await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])

    read_time = metadata.accessed_at + timedelta(seconds=2)
    clock.now.return_value = read_time
    await rq_backend.is_empty()

    metadata = await rq_backend.get_metadata()
    assert metadata.accessed_at == read_time


async def test_data_persistence_across_reopens(configuration: Configuration) -> None:
    """Test that data persists correctly when reopening the same request queue."""
    async with SqlStorageBackend() as storage_backend:
        original_backend = await storage_backend.create_rq_backend(
            name='persistence-test',
            configuration=configuration,
        )

        test_requests = [
            Request.from_url('https://example.com/1'),
            Request.from_url('https://example.com/2'),
        ]
        await original_backend.add_batch_of_requests(test_requests)

        rq_id = (await original_backend.get_metadata()).id

        # Reopen by ID and verify data persists
        reopened_backend = await storage_backend.create_rq_backend(
            id=rq_id,
            configuration=configuration,
        )

        metadata = await reopened_backend.get_metadata()
        assert metadata.total_request_count == 2

        # Fetch requests to verify they're still there
        request1 = await reopened_backend.fetch_next_request()
        request2 = await reopened_backend.fetch_next_request()

        assert request1 is not None
        assert request2 is not None
        assert {request1.url, request2.url} == {'https://example.com/1', 'https://example.com/2'}

        await reopened_backend.drop()


@pytest.mark.parametrize(
    ('error', 'attempts'),
    [
        pytest.param(OperationalError('SELECT', {}, Exception('database is locked')), 3, id='operational-error'),
        pytest.param(ConnectionRefusedError(), 3, id='connection-refused'),
        pytest.param(TimeoutError(), 3, id='connect-timeout'),
        pytest.param(InterfaceError('SELECT', {}, Exception('connection is closed')), 3, id='interface-error'),
        pytest.param(PoolTimeoutError('QueuePool limit reached'), 3, id='pool-timeout'),
        pytest.param(IntegrityError('INSERT', {}, Exception('duplicate key')), 1, id='integrity-error'),
    ],
)
async def test_get_metadata_retries_transient_errors(
    rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch, error: Exception, attempts: int
) -> None:
    """Test that `get_metadata` retries transient database errors and raises the others at once."""
    execute = AsyncMock(side_effect=error)
    monkeypatch.setattr('crawlee._utils.retry._retry_sleep', AsyncMock())

    with monkeypatch.context() as mp:
        mp.setattr(AsyncSession, 'execute', execute)
        with pytest.raises(type(error)):
            await rq_backend.get_metadata()

    assert execute.await_count == attempts


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(OperationalError('SELECT', {}, Exception('database is locked')), id='operational-error'),
        pytest.param(ConnectionRefusedError(), id='connection-error'),
    ],
)
async def test_add_read_failure_unprocessed(
    rq_backend: SqlRequestQueueBackend,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
) -> None:
    """Test that a failed read of existing requests returns the whole batch as unprocessed, also when rollbacks fail."""
    requests = [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]
    dialect = rq_backend._storage_backend.engine.dialect
    monkeypatch.setattr('crawlee.storage_backends._utils._retry_sleep', AsyncMock())

    with monkeypatch.context() as mp:
        # The read fails in the database, so the session has a transaction to roll back.
        mp.setattr(dialect, 'do_execute', Mock(side_effect=error))
        mp.setattr(dialect, 'do_rollback', Mock(side_effect=error))
        response = await rq_backend.add_batch_of_requests(requests)

    assert response.processed_requests == []
    assert [request.unique_key for request in response.unprocessed_requests] == [
        request.unique_key for request in requests
    ]


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(OperationalError('COMMIT', {}, Exception('database is locked')), id='operational-error'),
        pytest.param(ConnectionResetError(), id='connection-error'),
    ],
)
async def test_add_write_failure_unprocessed(
    rq_backend: SqlRequestQueueBackend,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
) -> None:
    """Test that new requests come back unprocessed once when every commit and rollback fails."""
    existing = Request.from_url('https://example.com/existing')
    new = Request.from_url('https://example.com/new')
    await rq_backend.add_batch_of_requests([existing])
    monkeypatch.setattr('crawlee.storage_backends._utils._retry_sleep', AsyncMock())

    with monkeypatch.context() as mp:
        mp.setattr(AsyncSession, 'commit', AsyncMock(side_effect=error))
        # Fails every rollback, also the one that closing the session runs.
        mp.setattr(rq_backend._storage_backend.engine.dialect, 'do_rollback', Mock(side_effect=error))
        response = await rq_backend.add_batch_of_requests([existing, new, new])

    assert [request.unique_key for request in response.processed_requests] == [existing.unique_key]
    assert [request.unique_key for request in response.unprocessed_requests] == [new.unique_key]


async def test_add_retries_transient_error(
    rq_backend: SqlRequestQueueBackend,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test that an add tried again after a transient error adds every request."""
    requests = [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]
    dialect = rq_backend._storage_backend.engine.dialect
    error = OperationalError('SELECT', {}, Exception('database is locked'))
    monkeypatch.setattr('crawlee.storage_backends._utils._retry_sleep', AsyncMock())

    with monkeypatch.context() as mp:
        mp.setattr(dialect, 'do_execute', Mock(side_effect=chain([error], repeat(DEFAULT)), wraps=dialect.do_execute))
        response = await rq_backend.add_batch_of_requests(requests)

    assert [request.unique_key for request in response.processed_requests] == [
        request.unique_key for request in requests
    ]
    assert response.unprocessed_requests == []

    metadata = await rq_backend.get_metadata()
    assert metadata.pending_request_count == 2
    assert metadata.total_request_count == 2


async def test_failed_add_resets_timestamp_throttle(
    rq_backend: SqlRequestQueueBackend,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After an add fails, the next access writes its `accessed_at` at once."""
    clock = Mock()
    # Whole seconds, which MySQL and MariaDB `DATETIME` columns keep.
    clock.now.return_value = datetime.now(UTC).replace(microsecond=0) + timedelta(minutes=1)
    monkeypatch.setattr(_backend_mixin, 'datetime', clock)

    error = OperationalError('COMMIT', {}, Exception('database is locked'))
    monkeypatch.setattr('crawlee.storage_backends._utils._retry_sleep', AsyncMock())
    with monkeypatch.context() as mp:
        # The commit after the reservation of sequence numbers passes, the one after the insert and every later one
        # fail.
        mp.setattr(AsyncSession, 'commit', AsyncMock(side_effect=chain([None], repeat(error))))
        response = await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])
    assert response.unprocessed_requests

    access_time = clock.now.return_value + timedelta(seconds=1)
    clock.now.return_value = access_time
    await rq_backend.is_empty()

    metadata = await rq_backend.get_metadata()
    assert metadata.accessed_at == access_time


@pytest.mark.parametrize(
    'method',
    [
        pytest.param('execute', id='read'),
        pytest.param('commit', id='write'),
    ],
)
@pytest.mark.parametrize(
    'error',
    [
        pytest.param(ProgrammingError('SELECT', {}, Exception('relation does not exist')), id='programming-error'),
        pytest.param(IntegrityError('INSERT', {}, Exception('duplicate key')), id='integrity-error'),
    ],
)
async def test_add_permanent_error_raises(
    rq_backend: SqlRequestQueueBackend,
    monkeypatch: pytest.MonkeyPatch,
    method: str,
    error: Exception,
) -> None:
    """Test that a permanent database error during an add is raised, not returned as unprocessed."""
    with monkeypatch.context() as mp:
        mp.setattr(AsyncSession, method, AsyncMock(side_effect=error))
        with pytest.raises(type(error)):
            await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])


@pytest.mark.parametrize(
    ('handled', 'mark_count_lost'),
    [
        pytest.param(False, False, id='in-progress'),
        pytest.param(True, False, id='finished'),
        pytest.param(True, True, id='finished-with-lost-mark-count'),
    ],
)
async def test_is_finished_recounts_wrong_counts(
    rq_backend: SqlRequestQueueBackend,
    monkeypatch: pytest.MonkeyPatch,
    *,
    handled: bool,
    mark_count_lost: bool,
) -> None:
    """`is_finished` has the requests recounted only for a finished queue with wrong counts."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])
    request = await rq_backend.fetch_next_request()
    assert request is not None
    if handled:
        with monkeypatch.context() as mp:
            if mark_count_lost:
                mp.setattr(rq_backend, '_add_buffer_record', AsyncMock())
            await rq_backend.mark_request_as_handled(request)

    add_buffer_record = AsyncMock(wraps=rq_backend._add_buffer_record)
    monkeypatch.setattr(rq_backend, '_add_buffer_record', add_buffer_record)

    assert await rq_backend.is_finished() is handled
    recounted = any(call.kwargs.get('recalculate') for call in add_buffer_record.call_args_list)
    assert recounted is mark_count_lost


async def test_forefront_readd_moves_to_front(rq_backend: SqlRequestQueueBackend) -> None:
    """A forefront add moves a queued request to the front."""
    await rq_backend.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(2)])

    await rq_backend.add_batch_of_requests(
        [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/new')], forefront=True
    )

    fetched_urls = []
    while (request := await rq_backend.fetch_next_request()) is not None:
        fetched_urls.append(request.url)
    assert fetched_urls == ['https://example.com/new', 'https://example.com/1', 'https://example.com/0']


async def test_forefront_moves_concurrent_add(
    rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A forefront add moves a request that another client adds at the end at the same time, counting it once."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/old')])
    request = Request.from_url('https://example.com/new')
    commit = AsyncSession.commit

    async def commit_and_add_at_end(session: AsyncSession) -> None:
        # The first commit comes after the read of existing requests and before the insert.
        await commit(session)
        mp.undo()
        await rq_backend.add_batch_of_requests([request])

    with monkeypatch.context() as mp:
        mp.setattr(AsyncSession, 'commit', commit_and_add_at_end)
        await rq_backend.add_batch_of_requests([request], forefront=True)

    metadata = await rq_backend.get_metadata()
    assert metadata.total_request_count == 2
    assert metadata.pending_request_count == 2

    fetched_urls = []
    while (fetched := await rq_backend.fetch_next_request()) is not None:
        fetched_urls.append(fetched.url)
    assert fetched_urls == ['https://example.com/new', 'https://example.com/old']


async def test_repeated_mark_stores_data(rq_backend: SqlRequestQueueBackend) -> None:
    """Marking a handled request again stores its data."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])
    request = await rq_backend.fetch_next_request()
    assert request is not None
    await rq_backend.mark_request_as_handled(request)

    request.user_data['note'] = 'marked again'
    assert await rq_backend.mark_request_as_handled(request) is not None

    stored = await rq_backend.get_request(request.unique_key)
    assert stored is not None
    assert stored.user_data['note'] == 'marked again'


@pytest.mark.parametrize(
    'fields',
    [
        pytest.param(None, id='not-json'),
        pytest.param({'method': 'PURGE'}, id='failed-validation'),
        pytest.param({'headers': {'x-page': 1}}, id='non-string-header'),
        pytest.param({'method': 'PURGE', 'uniqueKey': None}, id='null-unique-key'),
    ],
)
async def test_invalid_request_marked_handled(
    rq_backend: SqlRequestQueueBackend,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    fields: dict[str, Any] | None,
) -> None:
    """A stored request that can't be loaded is logged and marked as handled, and the fetch returns the next one."""
    invalid = Request.from_url('https://example.com/invalid')
    valid = Request.from_url('https://example.com/valid')
    await rq_backend.add_batch_of_requests([invalid, valid])
    await override_stored_fields(rq_backend, invalid, fields)

    clock = Mock()
    clock.now.return_value = datetime.now(UTC) + timedelta(minutes=1)
    monkeypatch.setattr(_backend_mixin, 'datetime', clock)

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None
    assert fetched.unique_key == valid.unique_key

    metadata = await rq_backend.get_metadata()
    assert metadata.modified_at == clock.now.return_value
    assert metadata.handled_request_count == 1
    assert metadata.pending_request_count == 1

    await rq_backend.mark_request_as_handled(fetched)
    assert await rq_backend.is_finished() is True

    request_id = rq_backend._get_int_id_from_unique_key(invalid.unique_key)
    errors = [record.getMessage() for record in caplog.records if record.levelname == 'ERROR']
    assert len(errors) == 1
    has_unique_key = fields is not None and 'uniqueKey' not in fields
    logged_key = invalid.unique_key if has_unique_key else request_id
    assert f'"{logged_key}"' in errors[0]

    async with rq_backend.get_session() as session:
        stored = await session.scalar(select(RequestDb).where(RequestDb.request_id == request_id))
    assert stored is not None
    assert stored.time_blocked_until is None
    assert stored.client_key is None
    if fields is not None:
        error_messages = json.loads(stored.data)['errorMessages']
        assert len(error_messages) == 1
        assert error_messages[0] in errors[0]


async def test_fetch_keeps_modified_at(rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    """A fetch that marks no request as handled records its access, but no modification."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])
    initial_modified = (await rq_backend.get_metadata()).modified_at

    clock = Mock()
    clock.now.return_value = initial_modified + timedelta(minutes=1)
    monkeypatch.setattr(_backend_mixin, 'datetime', clock)

    assert await rq_backend.fetch_next_request() is not None

    metadata = await rq_backend.get_metadata()
    assert metadata.accessed_at == clock.now.return_value
    assert metadata.modified_at == initial_modified


async def test_lost_commit_logs_invalid_request(
    rq_backend: SqlRequestQueueBackend, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An invalid request is logged even when the reply to the commit that marks it as handled is lost."""
    invalid = Request.from_url('https://example.com/invalid')
    await rq_backend.add_batch_of_requests([invalid])
    await override_stored_fields(rq_backend, invalid, None)
    get_session = rq_backend.get_session

    @asynccontextmanager
    async def lossy_session() -> AsyncGenerator[AsyncSession]:
        async with get_session(with_simple_commit=True) as session:
            yield session
        raise OperationalError('COMMIT', {}, Exception('connection lost'))

    # Only the first session, the one of the first batch fetch, loses the reply.
    sessions = chain([lossy_session()], repeat(DEFAULT))
    monkeypatch.setattr('crawlee._utils.retry._retry_sleep', AsyncMock())
    monkeypatch.setattr(rq_backend, 'get_session', Mock(side_effect=sessions, wraps=get_session))

    assert await rq_backend.fetch_next_request() is None
    assert await rq_backend.is_finished() is True

    errors = [record for record in caplog.records if record.levelname == 'ERROR']
    assert len(errors) == 1


async def test_fetch_skips_invalid_batch(rq_backend: SqlRequestQueueBackend) -> None:
    """A fetch marks a batch with no loadable request as handled and goes on to the next batch."""
    batch_size = rq_backend._MAX_BATCH_FETCH_SIZE
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(batch_size + 1)]
    await rq_backend.add_batch_of_requests(requests)
    for request in requests[:batch_size]:
        await override_stored_fields(rq_backend, request, None)

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None
    assert fetched.unique_key == requests[-1].unique_key

    metadata = await rq_backend.get_metadata()
    assert metadata.handled_request_count == batch_size


async def test_concurrent_fetch_waits_for_batch(
    rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A fetch or `is_empty` made during a batch fetch waits for the batch, so each fetch gets a request."""
    await rq_backend.add_batch_of_requests(
        [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]
    )

    get_session = rq_backend.get_session
    released = asyncio.Event()

    @asynccontextmanager
    async def held_session(**kwargs: Any) -> AsyncGenerator[AsyncSession]:
        await released.wait()
        async with get_session(**kwargs) as session:
            yield session

    # Only the first session, the one of the first batch fetch, is held.
    sessions = iter([held_session])

    def open_session(**kwargs: Any) -> AbstractAsyncContextManager[AsyncSession]:
        session_factory = next(sessions, get_session)
        return session_factory(**kwargs)

    monkeypatch.setattr(rq_backend, 'get_session', open_session)

    fetches = asyncio.gather(rq_backend.fetch_next_request(), rq_backend.fetch_next_request())
    is_empty = asyncio.create_task(rq_backend.is_empty())
    # Gives `is_empty` time to answer before the batch lands if it doesn't wait for the batch.
    await asyncio.wait([is_empty], timeout=0.1)
    released.set()

    first, second = await fetches
    assert first is not None
    assert second is not None
    assert await is_empty is True


async def test_late_buffer_record_kept(rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    """A buffer record with a lower ID committed while the buffer is applied is kept for the next metadata read."""
    late_record = RequestQueueMetadataBufferDb(
        request_queue_id=rq_backend._id,
        accessed_at=datetime.now(UTC),
        delta_pending_count=1,
        delta_total_count=1,
    )
    async with rq_backend.get_session(with_simple_commit=True) as session:
        session.add(late_record)
        await session.flush()
        late_record_id = late_record.id
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])
    apply_buffer_updates = rq_backend._apply_buffer_updates

    async def apply_without_late_record(session: AsyncSession) -> tuple[int, int | None]:
        # The aggregation misses the record, like one that another client commits right after it.
        record_stmt = update(RequestQueueMetadataBufferDb).where(RequestQueueMetadataBufferDb.id == late_record_id)
        await session.execute(record_stmt.values(request_queue_id='hidden'))
        applied = await apply_buffer_updates(session)
        await session.execute(record_stmt.values(request_queue_id=rq_backend._id))
        return applied

    with monkeypatch.context() as mp:
        mp.setattr(rq_backend, '_apply_buffer_updates', apply_without_late_record)
        await rq_backend._process_buffers()

    metadata = await rq_backend.get_metadata()
    assert metadata.pending_request_count == 2


async def test_recount_applies_late_records(
    rq_backend: SqlRequestQueueBackend,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A recount applies the buffer records written before it, their timestamps included, and only once."""
    marked = Request.from_url('https://example.com/marked')
    await rq_backend.add_batch_of_requests([marked, Request.from_url('https://example.com/queued')])
    async with rq_backend.get_session(with_simple_commit=True) as session:
        await rq_backend._add_buffer_record(session, recalculate=True)
    apply_recount = rq_backend._apply_recount
    marked_id = rq_backend._get_int_id_from_unique_key(marked.unique_key)

    # Whole seconds, which MySQL and MariaDB `DATETIME` columns keep.
    mark_time = datetime.now(UTC).replace(microsecond=0) + timedelta(minutes=1)

    async def mark_then_recount(session: AsyncSession) -> tuple[int, int | None]:
        # A request is marked as handled after the buffer was aggregated.
        mark_stmt = (
            update(RequestDb)
            .where(RequestDb.request_queue_id == rq_backend._id, RequestDb.request_id == marked_id)
            .values(is_handled=True)
        )
        await session.execute(mark_stmt)
        mark_record = RequestQueueMetadataBufferDb(
            request_queue_id=rq_backend._id,
            accessed_at=mark_time,
            modified_at=mark_time,
            delta_pending_count=-1,
            delta_handled_count=1,
        )
        session.add(mark_record)
        await session.flush()
        return await apply_recount(session)

    with monkeypatch.context() as mp:
        mp.setattr(rq_backend, '_apply_recount', mark_then_recount)
        await rq_backend.get_metadata()

    metadata = await rq_backend.get_metadata()
    assert metadata.handled_request_count == 1
    assert metadata.pending_request_count == 1
    assert metadata.accessed_at == mark_time
    assert metadata.modified_at == mark_time


@pytest.mark.parametrize(
    ('queue_id', 'name'),
    [
        pytest.param('queue-id', None, id='by-id'),
        pytest.param(None, 'new-queue', id='new-queue-by-name'),
    ],
)
async def test_open_error_raises(
    rq_backend: SqlRequestQueueBackend,
    configuration: Configuration,
    monkeypatch: pytest.MonkeyPatch,
    queue_id: str | None,
    name: str | None,
) -> None:
    """An error while opening a queue by ID, or a new queue by name, is raised."""
    storage_backend = rq_backend._storage_backend
    # The default queue, which the open by ID must not fall back to.
    await storage_backend.create_rq_backend(configuration=configuration)
    backend_class = type(rq_backend)
    monkeypatch.setattr(backend_class, '_open', AsyncMock(side_effect=SQLAlchemyError('open failed')))

    with pytest.raises(SQLAlchemyError, match='open failed'):
        await backend_class.open(id=queue_id, name=name, alias=None, storage_backend=storage_backend)


async def test_open_name_race_returns_queue(
    rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An open by name that fails because another client created the queue at the same time returns that queue."""
    storage_backend = rq_backend._storage_backend
    backend_class = type(rq_backend)
    # The queue that another client created after this client looked it up.
    created = await backend_class.open(id=None, name='raced-queue', alias=None, storage_backend=storage_backend)
    duplicate_error = IntegrityError('INSERT INTO request_queues', {}, Exception('duplicate name'))
    monkeypatch.setattr(backend_class, '_open', AsyncMock(side_effect=duplicate_error))

    backend = await backend_class.open(id=None, name='raced-queue', alias=None, storage_backend=storage_backend)

    assert backend._id == created._id


async def test_purge_drops_buffered_counts(rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    """A purge drops the buffered counts of the requests it deletes, also while another client holds the buffer lock."""
    with monkeypatch.context() as mp:
        mp.setattr(rq_backend, '_try_acquire_buffer_lock', AsyncMock(return_value=False))
        await rq_backend.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(2)])
        await rq_backend.purge()

    metadata = await rq_backend.get_metadata()
    assert metadata.total_request_count == 0
    assert metadata.pending_request_count == 0


async def test_add_batch_duplicates_keep_first(rq_backend: SqlRequestQueueBackend) -> None:
    """Test that a batch with a duplicate unique key stores the first request."""
    first = Request.from_url('https://example.com/first', unique_key='key')
    second = Request.from_url('https://example.com/second', unique_key='key')

    response = await rq_backend.add_batch_of_requests([first, second])

    assert [request.unique_key for request in response.processed_requests] == ['key']
    stored = await rq_backend.get_request('key')
    assert stored is not None
    assert stored.url == first.url


async def test_close_releases_prefetched_requests(configuration: Configuration) -> None:
    """Test that closing the storage backend unlocks prefetched requests, so a new backend can fetch them right away."""
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(5)]

    async with SqlStorageBackend() as storage_backend:
        rq_backend = await storage_backend.create_rq_backend(name='test-request-queue', configuration=configuration)
        await rq_backend.add_batch_of_requests(requests)
        request = await rq_backend.fetch_next_request()
        assert request is not None
        await rq_backend.mark_request_as_handled(request)

    fetched_urls = []

    async with SqlStorageBackend() as storage_backend:
        rq_backend = await storage_backend.create_rq_backend(name='test-request-queue', configuration=configuration)
        while (request := await rq_backend.fetch_next_request()) is not None:
            fetched_urls.append(request.url)
            await rq_backend.mark_request_as_handled(request)

    assert fetched_urls == [request.url for request in requests[1:]]


async def test_close_keeps_requests_locked_by_another_client(
    configuration: Configuration,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test that closing the storage backend keeps prefetched requests that another client has locked since."""
    async with SqlStorageBackend() as other_storage_backend:
        async with SqlStorageBackend() as storage_backend:
            rq_backend = await storage_backend.create_rq_backend(name='test-request-queue', configuration=configuration)
            await rq_backend.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(5)])

            # The prefetched requests get a lock that has already expired, so the other client can take them over.
            with monkeypatch.context() as mp:
                mp.setattr(rq_backend, '_block_request_time', timedelta(seconds=-1))
                assert await rq_backend.fetch_next_request() is not None

            other_rq_backend = await other_storage_backend.create_rq_backend(
                name='test-request-queue', configuration=configuration
            )
            assert await other_rq_backend.fetch_next_request() is not None

        async with SqlStorageBackend() as new_storage_backend:
            new_rq_backend = await new_storage_backend.create_rq_backend(
                name='test-request-queue', configuration=configuration
            )
            assert await new_rq_backend.fetch_next_request() is None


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
    rq_backend: SqlRequestQueueBackend,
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

    blocked_until = await get_blocked_until(rq_backend)
    assert blocked_until is not None
    assert fetch_started + expected_block_time <= blocked_until <= fetch_finished + expected_block_time


@pytest.mark.parametrize(
    ('processing_times_after_purge', 'expected_block_time'),
    [
        pytest.param([], timedelta(minutes=3), id='restores-default'),
        pytest.param([timedelta(minutes=5)], timedelta(minutes=6), id='accepts-shorter-after'),
        pytest.param([timedelta(minutes=1)], timedelta(minutes=3), id='shorter-than-default-keeps-default'),
    ],
)
async def test_purge_resets_processing_time(
    rq_backend: SqlRequestQueueBackend,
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

    blocked_until = await get_blocked_until(rq_backend)
    assert blocked_until is not None
    assert fetch_started + expected_block_time <= blocked_until <= fetch_finished + expected_block_time


async def test_extend_moves_lock_expiry(rq_backend: SqlRequestQueueBackend) -> None:
    """Test that extending a held lock moves its expiry by the given delta."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    request = await rq_backend.fetch_next_request()
    assert request is not None
    blocked_until = await get_blocked_until(rq_backend)
    assert blocked_until is not None

    assert await rq_backend.extend_request_processing_time(request, timedelta(minutes=10)) is True
    assert await get_blocked_until(rq_backend) == blocked_until + timedelta(minutes=10)


async def test_extend_after_handled(rq_backend: SqlRequestQueueBackend) -> None:
    """Test that the lock of a handled request isn't extended."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    request = await rq_backend.fetch_next_request()
    assert request is not None
    await rq_backend.mark_request_as_handled(request)

    assert await rq_backend.extend_request_processing_time(request, timedelta(minutes=10)) is False


async def test_extend_lock_of_another_client(
    rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a lock held by another client isn't extended."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    request = await rq_backend.fetch_next_request()
    assert request is not None
    blocked_until = await get_blocked_until(rq_backend)

    monkeypatch.setattr(rq_backend, 'client_key', 'another-client')

    assert await rq_backend.extend_request_processing_time(request, timedelta(minutes=10)) is False
    assert await get_blocked_until(rq_backend) == blocked_until


@pytest.mark.parametrize('forefront', [pytest.param(False, id='regular'), pytest.param(True, id='forefront')])
async def test_reclaim_lock_of_another_client(
    rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch, *, forefront: bool
) -> None:
    """Test that a request another client fetched after this client's lock expired isn't reclaimed."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])

    with monkeypatch.context() as mp:
        # A negative block time makes the fetch block the request only until a moment that has already passed.
        mp.setattr(rq_backend, '_block_request_time', timedelta(milliseconds=-1))
        request = await rq_backend.fetch_next_request()
    assert request is not None

    with monkeypatch.context() as mp:
        mp.setattr(rq_backend, 'client_key', 'another-client')
        assert await rq_backend.fetch_next_request() is not None

    assert await rq_backend.reclaim_request(request, forefront=forefront) is None
    assert await rq_backend.fetch_next_request() is None

    # The other client still holds the lock.
    monkeypatch.setattr(rq_backend, 'client_key', 'another-client')
    assert await rq_backend.extend_request_processing_time(request, timedelta(minutes=1)) is True


async def test_reclaim_own_expired_lock(rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a request whose lock expired is reclaimed while no other client has fetched it."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])

    with monkeypatch.context() as mp:
        # A negative block time makes the fetch block the request only until a moment that has already passed.
        mp.setattr(rq_backend, '_block_request_time', timedelta(milliseconds=-1))
        request = await rq_backend.fetch_next_request()
    assert request is not None

    assert await rq_backend.reclaim_request(request) is not None


async def test_extend_expired_lock(rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch) -> None:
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
    rq_backend: SqlRequestQueueBackend,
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
    expected_blocked_until = blocked_until if relocked_for is None else handed_out_at + relocked_for
    assert await get_blocked_until(rq_backend, requests[1]) == expected_blocked_until


async def test_forefront_reclaim_relocked(rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a request reclaimed to the front is locked again when it's handed out over a minute later."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    request = await rq_backend.fetch_next_request()
    assert request is not None
    assert await rq_backend.reclaim_request(request, forefront=True) is not None

    handed_out_at = datetime.now(UTC) + timedelta(seconds=90)
    monkeypatch.setattr(f'{MODULE}.datetime', Mock(now=Mock(return_value=handed_out_at)))

    assert await rq_backend.fetch_next_request() is not None
    assert await get_blocked_until(rq_backend, request) == handed_out_at + timedelta(minutes=3)


@pytest.mark.parametrize(
    'taken_by_this_client',
    [
        pytest.param(False, id='another-client-same-expiry'),
        pytest.param(True, id='later-batch-of-this-client'),
    ],
)
async def test_cached_request_lost_lock_skipped(
    rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch, *, taken_by_this_client: bool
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
    assert blocked_until is not None
    if taken_by_this_client:
        client_key = rq_backend.client_key
        taken_until = blocked_until + timedelta(minutes=3)
    else:
        client_key = 'another-client'
        taken_until = blocked_until
    request_id = rq_backend._get_int_id_from_unique_key(requests[1].unique_key)
    async with rq_backend.get_session(with_simple_commit=True) as session:
        await session.execute(
            update(RequestDb)
            .where(RequestDb.request_queue_id == rq_backend._id, RequestDb.request_id == request_id)
            .values(client_key=client_key, time_blocked_until=taken_until)
        )

    # The cached request is handed out over a minute after the fetch, so the fetch tries to lock it again.
    handed_out_at = blocked_until - timedelta(seconds=30)
    monkeypatch.setattr(f'{MODULE}.datetime', Mock(now=Mock(return_value=handed_out_at)))
    assert await rq_backend.fetch_next_request() is None
    assert await get_blocked_until(rq_backend, requests[1]) == taken_until


@pytest.mark.parametrize(
    ('failing_call', 'error'),
    [
        pytest.param('do_execute', ConnectionResetError, id='not-run'),
        pytest.param('do_execute', asyncio.CancelledError, id='cancelled'),
        pytest.param('do_commit', ConnectionResetError, id='reply-lost'),
    ],
)
async def test_failed_relock_keeps_request(
    rq_backend: SqlRequestQueueBackend,
    monkeypatch: pytest.MonkeyPatch,
    failing_call: str,
    error: type[BaseException],
) -> None:
    """Test that a cached request whose re-lock fails or is cancelled is handed out by the next attempt."""
    requests = [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]
    await rq_backend.add_batch_of_requests(requests)
    assert await rq_backend.fetch_next_request() is not None

    # The cached request is handed out over a minute after the fetch, so the fetch locks it again.
    handed_out_at = datetime.now(UTC) + timedelta(seconds=90)
    monkeypatch.setattr(f'{MODULE}.datetime', Mock(now=Mock(return_value=handed_out_at)))
    dialect = rq_backend._storage_backend.engine.dialect
    real_call = getattr(dialect, failing_call)

    def fail_first_call(*args: Any, **kwargs: Any) -> None:
        # A failed execute writes nothing, while a commit whose reply is lost has committed.
        if flaky_call.call_count == 1 and failing_call == 'do_execute':
            raise error
        real_call(*args, **kwargs)
        if flaky_call.call_count == 1:
            raise error

    flaky_call = Mock(side_effect=fail_first_call)
    monkeypatch.setattr('crawlee._utils.retry._retry_sleep', AsyncMock())

    with monkeypatch.context() as mp:
        mp.setattr(dialect, failing_call, flaky_call)
        if error is asyncio.CancelledError:
            # A cancelled fetch isn't retried, so the next fetch hands the request out.
            with pytest.raises(asyncio.CancelledError):
                await rq_backend.fetch_next_request()
        fetched = await rq_backend.fetch_next_request()

    assert fetched is not None
    assert fetched.unique_key == requests[1].unique_key
    assert flaky_call.call_count == 2


@pytest.mark.parametrize('relock', [pytest.param(False, id='batch-fetch'), pytest.param(True, id='relock')])
async def test_lock_starts_after_connection(
    rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch, *, relock: bool
) -> None:
    """Test that a fetch counts the lock from when it gets a database connection."""
    requests = [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]
    await rq_backend.add_batch_of_requests(requests)
    if relock:
        # The cached request is handed out over a minute after this fetch, so the next fetch locks it again.
        assert await rq_backend.fetch_next_request() is not None

    fetched_at = datetime.now(UTC) + timedelta(seconds=90)
    connected_at = fetched_at + timedelta(seconds=10)
    now = Mock(return_value=fetched_at)
    monkeypatch.setattr(f'{MODULE}.datetime', Mock(now=now))
    connection = AsyncSession.connection

    async def connect_later(session: AsyncSession, *args: Any, **kwargs: Any) -> AsyncConnection:
        now.return_value = connected_at
        return await connection(session, *args, **kwargs)

    monkeypatch.setattr(AsyncSession, 'connection', connect_later)

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None
    assert await get_blocked_until(rq_backend, fetched) == connected_at + timedelta(minutes=3)


async def test_fetch_after_batch_wait_relocks(
    rq_backend: SqlRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a fetch that waited for a batch locks the cached request again over a minute after the fetch."""
    requests = [Request.from_url('https://example.com/1'), Request.from_url('https://example.com/2')]
    await rq_backend.add_batch_of_requests(requests)
    handed_out_at = datetime.now(UTC) + timedelta(seconds=90)
    now = Mock(return_value=datetime.now(UTC))
    monkeypatch.setattr(f'{MODULE}.datetime', Mock(now=now))

    get_session = rq_backend.get_session
    released = asyncio.Event()

    @asynccontextmanager
    async def held_session(**kwargs: Any) -> AsyncGenerator[AsyncSession]:
        await released.wait()
        async with get_session(**kwargs) as session:
            yield session
        # The cached request is handed out over a minute after the batch fetch.
        now.return_value = handed_out_at

    # Only the first session, the one of the batch fetch, is held.
    sessions = iter([held_session])

    def open_session(**kwargs: Any) -> AbstractAsyncContextManager[AsyncSession]:
        session_factory = next(sessions, get_session)
        return session_factory(**kwargs)

    monkeypatch.setattr(rq_backend, 'get_session', open_session)

    fetches = asyncio.gather(rq_backend.fetch_next_request(), rq_backend.fetch_next_request())
    # Lets the second fetch start waiting for the batch of the first one.
    await asyncio.sleep(0)
    released.set()

    await fetches
    assert await get_blocked_until(rq_backend, requests[1]) == handed_out_at + timedelta(minutes=3)


@pytest.mark.parametrize(
    'delta',
    [
        pytest.param(timedelta(0), id='zero'),
        pytest.param(timedelta(seconds=-1), id='negative'),
    ],
)
async def test_extend_rejects_non_positive_delta(rq_backend: SqlRequestQueueBackend, delta: timedelta) -> None:
    """Test that a lock extension must be positive."""
    with pytest.raises(ValueError, match='must be positive'):
        await rq_backend.extend_request_processing_time(Request.from_url('https://example.com/1'), delta)
