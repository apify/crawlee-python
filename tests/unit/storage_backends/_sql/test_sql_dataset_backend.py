from __future__ import annotations

import logging
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Literal
from unittest.mock import AsyncMock, Mock, patch

import pytest
from sqlalchemy import event, func, inspect, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import create_async_engine

from crawlee.configuration import Configuration
from crawlee.storage_backends import SqlStorageBackend
from crawlee.storage_backends._sql import _backend_mixin
from crawlee.storage_backends._sql._db_models import DatasetItemDb, DatasetMetadataBufferDb, DatasetMetadataDb

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from pathlib import Path

    from sqlalchemy import Connection

    from crawlee.storage_backends._sql import SqlDatasetBackend


@pytest.fixture
def configuration(tmp_path: Path) -> Configuration:
    """Temporary configuration for tests."""
    return Configuration(
        storage_dir=str(tmp_path),
    )


# Helper function that allows you to use inspect with an asynchronous engine
def get_tables(sync_conn: Connection) -> list[str]:
    inspector = inspect(sync_conn)
    return inspector.get_table_names()


@pytest.fixture
async def dataset_backend(
    configuration: Configuration,
) -> AsyncGenerator[SqlDatasetBackend, None]:
    """A fixture for a SQL dataset backend."""
    async with SqlStorageBackend() as storage_backend:
        backend = await storage_backend.create_dataset_backend(
            name='test-dataset',
            configuration=configuration,
        )
        yield backend
        await backend.drop()


async def test_create_tables_with_connection_string(configuration: Configuration, tmp_path: Path) -> None:
    """Test that SQL dataset backend creates tables with a connection string."""
    storage_dir = tmp_path / 'test_table.db'

    async with SqlStorageBackend(connection_string=f'sqlite+aiosqlite:///{storage_dir}') as storage_backend:
        await storage_backend.create_dataset_backend(
            name='new-dataset',
            configuration=configuration,
        )

        async with storage_backend.engine.begin() as conn:
            tables = await conn.run_sync(get_tables)
            assert 'dataset_records' in tables
            assert 'datasets' in tables


async def test_create_tables_with_engine(configuration: Configuration, tmp_path: Path) -> None:
    """Test that SQL dataset backend creates tables with a pre-configured engine."""
    storage_dir = tmp_path / 'test_table.db'

    engine = create_async_engine(f'sqlite+aiosqlite:///{storage_dir}', future=True, echo=False)

    async with SqlStorageBackend(engine=engine) as storage_backend:
        await storage_backend.create_dataset_backend(
            name='new-dataset',
            configuration=configuration,
        )

        async with engine.begin() as conn:
            tables = await conn.run_sync(get_tables)
            assert 'dataset_records' in tables
            assert 'datasets' in tables

    await engine.dispose()


async def test_tables_and_metadata_record(configuration: Configuration) -> None:
    """Test that SQL dataset creates proper tables and metadata records."""
    async with SqlStorageBackend() as storage_backend:
        backend = await storage_backend.create_dataset_backend(
            name='new-dataset',
            configuration=configuration,
        )

        backend_metadata = await backend.get_metadata()

        async with storage_backend.engine.begin() as conn:
            tables = await conn.run_sync(get_tables)
            assert 'dataset_records' in tables
            assert 'datasets' in tables

        async with backend.get_session() as session:
            stmt = select(DatasetMetadataDb).where(DatasetMetadataDb.name == 'new-dataset')
            result = await session.execute(stmt)
            orm_metadata = result.scalar_one_or_none()
            assert orm_metadata is not None
            assert orm_metadata.id == backend_metadata.id
            assert orm_metadata.name == 'new-dataset'
            assert orm_metadata.item_count == 0

        await backend.drop()


async def test_record_and_content_verification(dataset_backend: SqlDatasetBackend) -> None:
    """Test that dataset backend can push data and verify its content."""
    item = {'key': 'value', 'number': 42}
    await dataset_backend.push_data([item])

    # Verify metadata record
    metadata = await dataset_backend.get_metadata()
    assert metadata.item_count == 1
    assert metadata.created_at is not None
    assert metadata.modified_at is not None
    assert metadata.accessed_at is not None

    async with dataset_backend.get_session() as session:
        stmt = select(DatasetItemDb).where(DatasetItemDb.dataset_id == metadata.id)
        result = await session.execute(stmt)
        records = result.scalars().all()
        assert len(records) == 1
        saved_item = records[0].data
        assert saved_item == item

    # Test pushing multiple items and verify total count
    items = [{'id': 1, 'name': 'Item 1'}, {'id': 2, 'name': 'Item 2'}, {'id': 3, 'name': 'Item 3'}]
    await dataset_backend.push_data(items)

    async with dataset_backend.get_session() as session:
        stmt = select(DatasetItemDb).where(DatasetItemDb.dataset_id == metadata.id)
        result = await session.execute(stmt)
        records = result.scalars().all()
        assert len(records) == 4


async def test_drop_removes_records(dataset_backend: SqlDatasetBackend) -> None:
    """Test that dropping a dataset removes all records from the database."""
    await dataset_backend.push_data([{'test': 'data'}])

    backend_metadata = await dataset_backend.get_metadata()

    async with dataset_backend.get_session() as session:
        stmt = select(DatasetItemDb).where(DatasetItemDb.dataset_id == backend_metadata.id)
        result = await session.execute(stmt)
        records = result.scalars().all()
        assert len(records) == 1

    # Drop the dataset
    await dataset_backend.drop()

    async with dataset_backend.get_session() as session:
        stmt = select(DatasetItemDb).where(DatasetItemDb.dataset_id == backend_metadata.id)
        result = await session.execute(stmt)
        records = result.scalars().all()
        assert len(records) == 0
        metadata = await session.get(DatasetMetadataDb, backend_metadata.id)
        assert metadata is None


async def test_metadata_record_updates(dataset_backend: SqlDatasetBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    """A read records `accessed_at` at most every 5 s, and a push records both times at once."""
    metadata = await dataset_backend.get_metadata()
    initial_created = metadata.created_at
    initial_modified = metadata.modified_at

    clock = Mock()
    monkeypatch.setattr(_backend_mixin, 'datetime', clock)

    read_time = metadata.accessed_at + timedelta(seconds=1)
    clock.now.return_value = read_time
    await dataset_backend.get_data()
    clock.now.return_value = read_time + timedelta(seconds=4)
    await dataset_backend.get_data()

    metadata = await dataset_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at == read_time
    assert metadata.modified_at == initial_modified

    # The second push comes within the interval of the first, but it records the item count anyway.
    clock.now.return_value = read_time + timedelta(seconds=4)
    await dataset_backend.push_data([{'new': 'item'}])
    push_time = read_time + timedelta(seconds=5)
    clock.now.return_value = push_time
    await dataset_backend.push_data([{'new': 'item'}])

    metadata = await dataset_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at == push_time
    assert metadata.modified_at == push_time
    assert metadata.item_count == 2


async def test_data_persistence_across_reopens(configuration: Configuration) -> None:
    """Test that data persists correctly when reopening the same dataset."""
    async with SqlStorageBackend() as storage_backend:
        original_backend = await storage_backend.create_dataset_backend(
            name='persistence-test',
            configuration=configuration,
        )

        test_data = {'test_item': 'test_value', 'id': 123}
        await original_backend.push_data([test_data])

        dataset_id = (await original_backend.get_metadata()).id

        reopened_backend = await storage_backend.create_dataset_backend(
            id=dataset_id,
            configuration=configuration,
        )

        data = await reopened_backend.get_data()
        assert len(data.items) == 1
        assert data.items[0] == test_data

        await reopened_backend.drop()


async def test_push_data_over_bind_limit(dataset_backend: SqlDatasetBackend) -> None:
    """Test that one push stores items that need more bind parameters than a single statement allows."""
    # Each item takes two bind parameters. SQLite allows 32766 per statement by default, and Debian and Ubuntu builds
    # raise the limit to 250000.
    item_count = 250_000 // 2 + 1
    items = [{'id': i} for i in range(item_count)]
    await dataset_backend.push_data(items)

    result = await dataset_backend.get_data(limit=None)
    assert result.total == item_count
    assert result.items == items


async def test_error_handling_on_push_failure(dataset_backend: SqlDatasetBackend) -> None:
    """Test that push_data properly handles SQL errors and retries."""
    with patch(
        'crawlee.storage_backends._sql._dataset_backend.SqlDatasetBackend.get_session',
    ) as mock_get_session:
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)
        mock_session.execute = AsyncMock(side_effect=SQLAlchemyError('db error'))
        mock_get_session.return_value = mock_session

        with (
            patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock) as mock_sleep,
            pytest.raises(SQLAlchemyError),
        ):
            await dataset_backend.push_data([{'test': 'data'}])

    # Verify that retry logic was attempted
    assert mock_sleep.call_count == 2  # Assuming default max_attempts=3


async def test_push_data_does_not_retry_on_unexpected_exception(dataset_backend: SqlDatasetBackend) -> None:
    """Test that push_data does not retry on unexpected exceptions."""
    with patch(
        'crawlee.storage_backends._sql._dataset_backend.SqlDatasetBackend.get_session',
    ) as mock_get_session:
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)
        mock_session.execute = AsyncMock(side_effect=ValueError('unexpected error'))
        mock_get_session.return_value = mock_session

        with (
            patch('crawlee._utils.retry._retry_sleep', new_callable=AsyncMock) as mock_sleep,
            pytest.raises(ValueError, match='unexpected error'),
        ):
            await dataset_backend.push_data([{'test': 'data'}])

    # Verify that retry logic was not attempted
    assert mock_sleep.call_count == 0


async def test_total_counts_buffered_pushes(
    dataset_backend: SqlDatasetBackend,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`total` counts the pushed items whose metadata update is still in the buffer."""
    monkeypatch.setattr(dataset_backend, '_process_buffers', AsyncMock())
    await dataset_backend.push_data([{'id': i} for i in range(1, 4)])

    page = await dataset_backend.get_data()

    assert page.total == 3


async def test_purge_drops_buffered_counts(dataset_backend: SqlDatasetBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    """A purge drops the buffered counts of the items it deletes, also while another client holds the buffer lock."""
    with monkeypatch.context() as mp:
        mp.setattr(dataset_backend, '_try_acquire_buffer_lock', AsyncMock(return_value=False))
        await dataset_backend.push_data([{'id': i} for i in range(2)])
        await dataset_backend.purge()
        page = await dataset_backend.get_data()

    assert page.total == 0
    metadata = await dataset_backend.get_metadata()
    assert metadata.item_count == 0


async def test_get_data_applies_metadata_buffer(dataset_backend: SqlDatasetBackend) -> None:
    """Reading pages applies the buffered metadata updates, so reads alone don't grow the buffer."""
    await dataset_backend.push_data([{'id': 1}])

    for _ in range(5):
        await dataset_backend.get_data()

    async with dataset_backend.get_session() as session:
        result = await session.execute(select(func.count()).select_from(DatasetMetadataBufferDb))
        buffer_rows = result.scalar_one()

    assert buffer_rows <= 1


async def test_get_data_skips_non_dict_item(
    dataset_backend: SqlDatasetBackend,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A stored item that isn't a dict is skipped with a warning that names its row ID, and `count` still counts it."""
    await dataset_backend.push_data([{'id': 1}, 'text', {'id': 3}])  # ty: ignore[invalid-argument-type]
    dataset_id = (await dataset_backend.get_metadata()).id

    with caplog.at_level(logging.WARNING):
        page = await dataset_backend.get_data()

    assert page.items == [{'id': 1}, {'id': 3}]
    assert page.count == 3
    assert page.total == 3
    assert f'Dataset item 2 in {dataset_id} is not a dict, skipping' in caplog.text


@pytest.mark.parametrize(
    ('first_read_desc', 'change', 'read_kwargs', 'expected_ids', 'statement_part'),
    [
        pytest.param(False, None, {'offset': 2, 'limit': 2}, [2, 3], 'dataset_records.item_id >', id='next-page'),
        pytest.param(
            True,
            None,
            {'offset': 2, 'limit': 2, 'desc': True},
            [3, 2],
            'dataset_records.item_id <',
            id='next-page-desc',
        ),
        pytest.param(False, None, {'offset': 3, 'limit': 2}, [3, 4], 'JOIN', id='other-offset'),
        pytest.param(False, None, {'offset': 2, 'limit': 2, 'desc': True}, [3, 2], 'JOIN', id='other-order'),
        pytest.param(True, 'push', {'offset': 2, 'limit': 2, 'desc': True}, [4, 3], 'JOIN', id='after-push'),
        pytest.param(False, 'purge', {'offset': 2, 'limit': 2}, [2, 3], 'JOIN', id='after-other-client-purge'),
    ],
)
async def test_get_data_continues_only_next_page(
    configuration: Configuration,
    read_kwargs: dict[str, Any],
    *,
    first_read_desc: bool,
    change: Literal['push', 'purge'] | None,
    expected_ids: list[int],
    statement_part: str,
) -> None:
    """A read of the next page of unchanged items continues after the previous one, any other read skips `offset`."""
    async with SqlStorageBackend() as storage_backend:
        backend = await storage_backend.create_dataset_backend(name='pages', configuration=configuration)
        other_backend = await storage_backend.create_dataset_backend(name='other', configuration=configuration)
        # The items of the other dataset come between the items of this one.
        for i in range(6):
            await backend.push_data([{'id': i}])
            await other_backend.push_data([{'id': -1}])
        await backend.get_data(offset=0, limit=2, desc=first_read_desc)
        if change == 'push':
            await backend.push_data([{'id': 6}])
        elif change == 'purge':
            other_client = await storage_backend.create_dataset_backend(name='pages', configuration=configuration)
            await other_client.purge()
            # With both datasets purged, the table is empty, so the new items would get the old IDs if an ID could be
            # given again.
            await other_backend.purge()
            # As many items as before the purge, so that the number of items stays the same.
            await other_client.push_data([{'id': i} for i in range(6)])

        listener = Mock()
        event.listen(storage_backend.engine.sync_engine, 'before_cursor_execute', listener)
        page = await backend.get_data(**read_kwargs)
        event.remove(storage_backend.engine.sync_engine, 'before_cursor_execute', listener)

    statements = [call.args[2] for call in listener.call_args_list]
    items_select = 'SELECT dataset_records.item_id, dataset_records.data'
    [items_statement] = [statement for statement in statements if statement.startswith(items_select)]
    assert [item['id'] for item in page.items] == expected_ids
    # A read of the next page filters by the last item ID, and any other read skips `offset` in a subquery joined with
    # the items.
    assert statement_part in items_statement


async def test_items_indexed_by_dataset_and_id(configuration: Configuration) -> None:
    """The items table has an index on `(dataset_id, item_id)`, whose entries a page read skips."""
    async with SqlStorageBackend() as storage_backend:
        await storage_backend.create_dataset_backend(name='pages', configuration=configuration)
        async with storage_backend.engine.connect() as conn:
            indexes = await conn.run_sync(lambda sync_conn: inspect(sync_conn).get_indexes('dataset_records'))

    assert ['dataset_id', 'item_id'] in [index['column_names'] for index in indexes]
