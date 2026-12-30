from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import inspect, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import create_async_engine

from crawlee.configuration import Configuration
from crawlee.storage_clients import SqlStorageClient
from crawlee.storage_clients._sql._db_models import KeyValueStoreMetadataDb, KeyValueStoreRecordDb
from crawlee.storage_clients.models import KeyValueStoreMetadata

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterator
    from pathlib import Path

    from sqlalchemy import Connection

    from crawlee.storage_clients._sql import SqlKeyValueStoreClient


@pytest.fixture
def configuration(tmp_path: Path) -> Configuration:
    """Temporary configuration for tests."""
    return Configuration(
        storage_dir=str(tmp_path),
    )


@pytest.fixture
async def kvs_client(
    configuration: Configuration,
) -> AsyncGenerator[SqlKeyValueStoreClient, None]:
    """A fixture for a SQL key-value store client."""
    async with SqlStorageClient() as storage_client:
        client = await storage_client.create_kvs_client(
            name='test-kvs',
            configuration=configuration,
        )
        yield client
        await client.drop()


# Helper function that allows you to use inspect with an asynchronous engine
def get_tables(sync_conn: Connection) -> list[str]:
    inspector = inspect(sync_conn)
    return inspector.get_table_names()


async def test_create_tables_with_connection_string(configuration: Configuration, tmp_path: Path) -> None:
    """Test that SQL key-value store client creates tables with a connection string."""
    storage_dir = tmp_path / 'test_table.db'

    async with SqlStorageClient(connection_string=f'sqlite+aiosqlite:///{storage_dir}') as storage_client:
        await storage_client.create_kvs_client(
            name='new-kvs',
            configuration=configuration,
        )

        async with storage_client.engine.begin() as conn:
            tables = await conn.run_sync(get_tables)
            assert 'key_value_stores' in tables
            assert 'key_value_store_records' in tables


async def test_create_tables_with_engine(configuration: Configuration, tmp_path: Path) -> None:
    """Test that SQL key-value store client creates tables with a pre-configured engine."""
    storage_dir = tmp_path / 'test_table.db'

    engine = create_async_engine(f'sqlite+aiosqlite:///{storage_dir}', future=True, echo=False)

    async with SqlStorageClient(engine=engine) as storage_client:
        await storage_client.create_kvs_client(
            name='new-kvs',
            configuration=configuration,
        )

        async with engine.begin() as conn:
            tables = await conn.run_sync(get_tables)
            assert 'key_value_stores' in tables
            assert 'key_value_store_records' in tables


async def test_tables_and_metadata_record(configuration: Configuration) -> None:
    """Test that SQL key-value store creates proper tables and metadata records."""
    async with SqlStorageClient() as storage_client:
        client = await storage_client.create_kvs_client(
            name='new-kvs',
            configuration=configuration,
        )

        client_metadata = await client.get_metadata()

        async with storage_client.engine.begin() as conn:
            tables = await conn.run_sync(get_tables)
            assert 'key_value_stores' in tables
            assert 'key_value_store_records' in tables

        async with client.get_session() as session:
            stmt = select(KeyValueStoreMetadataDb).where(KeyValueStoreMetadataDb.name == 'new-kvs')
            result = await session.execute(stmt)
            orm_metadata = result.scalar_one_or_none()
            metadata = KeyValueStoreMetadata.model_validate(orm_metadata)
            assert metadata.id == client_metadata.id
            assert metadata.name == 'new-kvs'

        await client.drop()


async def test_value_record_creation(kvs_client: SqlKeyValueStoreClient) -> None:
    """Test that SQL key-value store client can create a record."""
    test_key = 'test-key'
    test_value = 'Hello, world!'
    await kvs_client.set_value(key=test_key, value=test_value)
    async with kvs_client.get_session() as session:
        stmt = select(KeyValueStoreRecordDb).where(KeyValueStoreRecordDb.key == test_key)
        result = await session.execute(stmt)
        record = result.scalar_one_or_none()
        assert record is not None
        assert record.key == test_key
        assert record.content_type == 'text/plain; charset=utf-8'
        assert record.size == len(test_value.encode('utf-8'))
        assert record.value == test_value.encode('utf-8')


async def test_binary_data_persistence(kvs_client: SqlKeyValueStoreClient) -> None:
    """Test that binary data is stored correctly without corruption."""
    test_key = 'test-binary'
    test_value = b'\x00\x01\x02\x03\x04'
    await kvs_client.set_value(key=test_key, value=test_value)

    async with kvs_client.get_session() as session:
        stmt = select(KeyValueStoreRecordDb).where(KeyValueStoreRecordDb.key == test_key)
        result = await session.execute(stmt)
        record = result.scalar_one_or_none()
        assert record is not None
        assert record.key == test_key
        assert record.content_type == 'application/octet-stream'
        assert record.size == len(test_value)
        assert record.value == test_value

    verify_record = await kvs_client.get_value(key=test_key)
    assert verify_record is not None
    assert verify_record.value == test_value
    assert verify_record.content_type == 'application/octet-stream'


async def test_json_serialization_to_record(kvs_client: SqlKeyValueStoreClient) -> None:
    """Test that JSON objects are properly serialized to records."""
    test_key = 'test-json'
    test_value = {'name': 'John', 'age': 30, 'items': [1, 2, 3]}
    await kvs_client.set_value(key=test_key, value=test_value)

    async with kvs_client.get_session() as session:
        stmt = select(KeyValueStoreRecordDb).where(KeyValueStoreRecordDb.key == test_key)
        result = await session.execute(stmt)
        record = result.scalar_one_or_none()
        assert record is not None
        assert record.key == test_key
        assert json.loads(record.value.decode('utf-8')) == test_value


async def test_json_bytes_stored_unchanged(kvs_client: SqlKeyValueStoreClient) -> None:
    """Test that bytes with a JSON content type are stored as they are."""
    test_value = b'{"name": "John", "items": [1, 2, 3]}'
    await kvs_client.set_value(key='test-json-bytes', value=test_value, content_type='application/json')

    async with kvs_client.get_session() as session:
        stmt = select(KeyValueStoreRecordDb.value).where(KeyValueStoreRecordDb.key == 'test-json-bytes')
        assert (await session.execute(stmt)).scalar_one() == test_value

    record = await kvs_client.get_value(key='test-json-bytes')
    assert record is not None
    assert record.value == {'name': 'John', 'items': [1, 2, 3]}
    assert record.size == len(test_value)


async def test_record_deletion_on_value_delete(kvs_client: SqlKeyValueStoreClient) -> None:
    """Test that deleting a value removes its record from the database."""
    test_key = 'test-delete'
    test_value = 'Delete me'

    # Set a value
    await kvs_client.set_value(key=test_key, value=test_value)

    async with kvs_client.get_session() as session:
        stmt = select(KeyValueStoreRecordDb).where(KeyValueStoreRecordDb.key == test_key)
        result = await session.execute(stmt)
        record = result.scalar_one_or_none()
        assert record is not None
        assert record.key == test_key
        assert record.value == test_value.encode('utf-8')

    # Delete the value
    await kvs_client.delete_value(key=test_key)

    # Verify record was deleted
    async with kvs_client.get_session() as session:
        stmt = select(KeyValueStoreRecordDb).where(KeyValueStoreRecordDb.key == test_key)
        result = await session.execute(stmt)
        record = result.scalar_one_or_none()
        assert record is None


async def test_drop_removes_records(kvs_client: SqlKeyValueStoreClient) -> None:
    """Test that drop removes all records from the database."""
    await kvs_client.set_value(key='test', value='test-value')

    client_metadata = await kvs_client.get_metadata()

    async with kvs_client.get_session() as session:
        stmt = select(KeyValueStoreRecordDb).where(KeyValueStoreRecordDb.key == 'test')
        result = await session.execute(stmt)
        record = result.scalar_one_or_none()
        assert record is not None

    # Drop the store
    await kvs_client.drop()

    async with kvs_client.get_session() as session:
        stmt = select(KeyValueStoreRecordDb).where(KeyValueStoreRecordDb.key == 'test')
        result = await session.execute(stmt)
        record = result.scalar_one_or_none()
        assert record is None
        metadata = await session.get(KeyValueStoreMetadataDb, client_metadata.id)
        assert metadata is None


async def test_metadata_record_updates(kvs_client: SqlKeyValueStoreClient) -> None:
    """Test that read/write operations properly update metadata record timestamps."""
    # Record initial timestamps
    metadata = await kvs_client.get_metadata()
    initial_created = metadata.created_at
    initial_accessed = metadata.accessed_at
    initial_modified = metadata.modified_at

    # Wait a moment to ensure timestamps can change
    await asyncio.sleep(0.01)

    # Perform a read operation
    await kvs_client.get_value(key='nonexistent')

    # Verify accessed timestamp was updated
    metadata = await kvs_client.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at > initial_accessed
    assert metadata.modified_at == initial_modified

    accessed_after_read = metadata.accessed_at

    # Wait a moment to ensure timestamps can change
    await asyncio.sleep(0.01)

    # Perform a write operation
    await kvs_client.set_value(key='test', value='test-value')

    # Verify modified timestamp was updated
    metadata = await kvs_client.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.modified_at > initial_modified
    assert metadata.accessed_at > accessed_after_read

    async with kvs_client.get_session() as session:
        orm_metadata = await session.get(KeyValueStoreMetadataDb, metadata.id)
        assert orm_metadata is not None
        assert orm_metadata.created_at == metadata.created_at
        assert orm_metadata.accessed_at == metadata.accessed_at
        assert orm_metadata.modified_at == metadata.modified_at


async def test_data_persistence_across_reopens(configuration: Configuration) -> None:
    """Test that data persists correctly when reopening the same key-value store."""
    async with SqlStorageClient() as storage_client:
        original_client = await storage_client.create_kvs_client(
            name='persistence-test',
            configuration=configuration,
        )

        test_key = 'persistent-key'
        test_value = 'persistent-value'
        await original_client.set_value(key=test_key, value=test_value)

        kvs_id = (await original_client.get_metadata()).id

        # Reopen by ID and verify data persists
        reopened_client = await storage_client.create_kvs_client(
            id=kvs_id,
            configuration=configuration,
        )

        record = await reopened_client.get_value(key=test_key)
        assert record is not None
        assert record.value == test_value

        await reopened_client.drop()


async def test_error_handling_on_set_failure(kvs_client: SqlKeyValueStoreClient) -> None:
    """Test that set_value properly handles SQL errors and retries."""
    with patch(
        'crawlee.storage_clients._sql._key_value_store_client.SqlKeyValueStoreClient.get_session',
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
            await kvs_client.set_value(key='test', value='test-value')

    # Verify that retry logic was attempted
    assert mock_sleep.call_count == 2  # Assuming default max_attempts=3


async def test_set_value_does_not_retry_on_unexpected_exception(kvs_client: SqlKeyValueStoreClient) -> None:
    """Test that set_value does not retry on unexpected exceptions."""
    with patch(
        'crawlee.storage_clients._sql._key_value_store_client.SqlKeyValueStoreClient.get_session',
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
            await kvs_client.set_value(key='test', value='test-value')

    # Verify that retry logic was not attempted
    assert mock_sleep.call_count == 0


@pytest.fixture
def fetch_records(kvs_client: SqlKeyValueStoreClient) -> Iterator[AsyncMock]:
    """Wrap `_fetch_records` of the client in a mock that records the value batches while still fetching them."""
    with patch.object(kvs_client, '_fetch_records', wraps=kvs_client._fetch_records) as mock:
        yield mock


def fetched_keys(fetch_records: AsyncMock) -> list[list[str]]:
    return [[item.key for item in call.args[0]] for call in fetch_records.await_args_list]


async def test_iterate_entries_reads_values_in_batches(kvs_client: SqlKeyValueStoreClient) -> None:
    """Test that `iterate_entries` reads values in batches instead of calling `get_value` per key."""
    await kvs_client.set_value(key='a-json', value={'nested': [1, 2]})
    await kvs_client.set_value(key='b-text', value='plain text')
    await kvs_client.set_value(key='c-bytes', value=b'\x00\x01binary', content_type='application/octet-stream')
    await kvs_client.set_value(key='d-none', value=None)

    with patch.object(kvs_client, 'get_value', side_effect=AssertionError('get_value must not be called')):
        records = [record async for record in kvs_client.iterate_entries()]

    assert [record.key for record in records] == ['a-json', 'b-text', 'c-bytes', 'd-none']
    assert [record.value for record in records] == [{'nested': [1, 2]}, 'plain text', b'\x00\x01binary', None]
    assert records[0].content_type.startswith('application/json')
    assert records[1].content_type.startswith('text/plain')
    assert records[2].content_type == 'application/octet-stream'
    assert all(record.size is not None for record in records)


async def test_iterate_entries_with_exclusive_start_key_and_limit(kvs_client: SqlKeyValueStoreClient) -> None:
    """Test that `iterate_entries` applies `exclusive_start_key` and `limit` in the query."""
    for i in range(6):
        await kvs_client.set_value(key=f'key{i}', value=f'value{i}')

    with patch.object(kvs_client, 'get_value', side_effect=AssertionError('get_value must not be called')):
        records = [record async for record in kvs_client.iterate_entries(exclusive_start_key='key1', limit=3)]

    assert [(record.key, record.value) for record in records] == [
        ('key2', 'value2'),
        ('key3', 'value3'),
        ('key4', 'value4'),
    ]


async def test_iterate_entries_limit_spans_multiple_pages(
    kvs_client: SqlKeyValueStoreClient, fetch_records: AsyncMock
) -> None:
    """Test that `iterate_entries` stops at `limit` when it falls in the middle of a later metadata page."""
    for i in range(6):
        await kvs_client.set_value(key=f'key{i}', value=f'value{i}')

    with patch.object(type(kvs_client), '_ITERATE_ENTRIES_BATCH_MAX_KEYS', 2):
        records = [record async for record in kvs_client.iterate_entries(limit=3)]

    assert [(record.key, record.value) for record in records] == [(f'key{i}', f'value{i}') for i in range(3)]
    assert fetched_keys(fetch_records) == [['key0', 'key1'], ['key2']]


async def test_fetch_records_skips_record_deleted_after_listing(kvs_client: SqlKeyValueStoreClient) -> None:
    """Test that a record deleted between the metadata listing and its value fetch is skipped."""
    await kvs_client.set_value(key='kept', value='a')
    await kvs_client.set_value(key='removed', value='b')
    batch = [item async for item in kvs_client.iterate_keys()]
    await kvs_client.delete_value(key='removed')

    records = await kvs_client._fetch_records(batch)

    assert [(record.key, record.value) for record in records] == [('kept', 'a')]


async def test_iterate_entries_empty_store(kvs_client: SqlKeyValueStoreClient) -> None:
    """Test that `iterate_entries` on an empty store yields nothing."""
    records = [record async for record in kvs_client.iterate_entries()]

    assert records == []


async def test_iterate_entries_batches_are_bounded_by_key_count(
    kvs_client: SqlKeyValueStoreClient, fetch_records: AsyncMock
) -> None:
    """Test that `iterate_entries` splits the value queries when a batch reaches the maximum number of keys."""
    for i in range(5):
        await kvs_client.set_value(key=f'key{i}', value=f'value{i}')

    with patch.object(type(kvs_client), '_ITERATE_ENTRIES_BATCH_MAX_KEYS', 2):
        records = [record async for record in kvs_client.iterate_entries()]

    assert [(record.key, record.value) for record in records] == [(f'key{i}', f'value{i}') for i in range(5)]
    assert fetched_keys(fetch_records) == [['key0', 'key1'], ['key2', 'key3'], ['key4']]


async def test_iterate_entries_batches_are_bounded_by_size(
    kvs_client: SqlKeyValueStoreClient, fetch_records: AsyncMock
) -> None:
    """Test that `iterate_entries` splits the value queries by the record sizes.

    A record larger than the limit is still read, but alone in its batch.
    """
    await kvs_client.set_value(key='small1', value='ab')
    await kvs_client.set_value(key='small2', value='cd')
    await kvs_client.set_value(key='large', value='x' * 100)
    await kvs_client.set_value(key='small3', value='ef')

    with patch.object(type(kvs_client), '_ITERATE_ENTRIES_BATCH_MAX_BYTES', 10):
        records = [record async for record in kvs_client.iterate_entries()]

    assert [record.key for record in records] == ['large', 'small1', 'small2', 'small3']
    assert fetched_keys(fetch_records) == [['large'], ['small1', 'small2', 'small3']]
