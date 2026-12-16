from __future__ import annotations

import logging
from collections import UserString, deque
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import TYPE_CHECKING, Literal
from unittest.mock import AsyncMock, Mock

import pytest

from crawlee import service_locator
from crawlee.configuration import Configuration
from crawlee.storage_backends import FileSystemStorageBackend, MemoryStorageBackend
from crawlee.storage_backends._base import DatasetBackend
from crawlee.storage_backends.models import DatasetItemsListPage
from crawlee.storages import Dataset, KeyValueStore
from crawlee.storages._storage_instance_manager import StorageInstanceManager

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from pathlib import Path
    from typing import Any

    from crawlee.storage_backends import StorageBackend


def circular_dict() -> dict[str, Any]:
    value: dict[str, Any] = {}
    value['self'] = value
    return value


@pytest.fixture
async def dataset(
    storage_backend: StorageBackend,
) -> AsyncGenerator[Dataset, None]:
    """Fixture that provides a dataset instance for each test."""
    dataset = await Dataset.open(
        storage_backend=storage_backend,
    )

    yield dataset
    await dataset.drop()


async def test_open_creates_new_dataset(
    storage_backend: StorageBackend,
) -> None:
    """Test that open() creates a new dataset with proper metadata."""
    dataset = await Dataset.open(
        name='new-dataset',
        storage_backend=storage_backend,
    )

    # Verify dataset properties
    assert dataset.id is not None
    assert dataset.name == 'new-dataset'

    metadata = await dataset.get_metadata()
    assert metadata.item_count == 0

    await dataset.drop()


async def test_reopen_default(
    storage_backend: StorageBackend,
) -> None:
    """Test reopening a dataset with default parameters."""
    # Create a first dataset instance with default parameters
    dataset_1 = await Dataset.open(
        storage_backend=storage_backend,
    )

    # Verify default properties
    assert dataset_1.id is not None
    metadata_1 = await dataset_1.get_metadata()
    assert metadata_1.item_count == 0

    # Add an item
    await dataset_1.push_data({'key': 'value'})
    metadata_1 = await dataset_1.get_metadata()
    assert metadata_1.item_count == 1

    # Reopen the same dataset
    dataset_2 = await Dataset.open(
        storage_backend=storage_backend,
    )

    # Verify both instances reference the same dataset
    assert dataset_2.id == dataset_1.id
    assert dataset_2.name == dataset_1.name
    metadata_1 = await dataset_1.get_metadata()
    metadata_2 = await dataset_2.get_metadata()
    assert metadata_2.item_count == metadata_1.item_count == 1

    # Verify they are the same object (cached)
    assert id(dataset_1) == id(dataset_2)

    # Clean up
    await dataset_1.drop()


async def test_open_by_id(
    storage_backend: StorageBackend,
) -> None:
    """Test opening a dataset by its ID."""
    # First create a dataset by name
    dataset1 = await Dataset.open(
        name='dataset-by-id-test',
        storage_backend=storage_backend,
    )

    # Add some data to identify it
    test_item = {'test': 'opening_by_id', 'timestamp': 12345}
    await dataset1.push_data(test_item)

    # Open the dataset by ID
    dataset2 = await Dataset.open(
        id=dataset1.id,
        storage_backend=storage_backend,
    )

    # Verify it's the same dataset
    assert dataset2.id == dataset1.id
    assert dataset2.name == 'dataset-by-id-test'

    # Verify the data is still there
    data = await dataset2.get_data()
    assert data.count == 1
    assert data.items[0]['test'] == 'opening_by_id'
    assert data.items[0]['timestamp'] == 12345

    # Clean up
    await dataset2.drop()


async def test_open_existing_dataset(
    dataset: Dataset,
) -> None:
    """Test that open() loads an existing dataset correctly."""
    # Open the same dataset again
    reopened_dataset = await Dataset.open(
        name=dataset.name,
    )

    # Verify dataset properties
    assert dataset.id == reopened_dataset.id
    assert dataset.name == reopened_dataset.name
    metadata = await dataset.get_metadata()
    reopened_metadata = await reopened_dataset.get_metadata()
    assert metadata.item_count == reopened_metadata.item_count

    # Verify they are the same object (from cache)
    assert id(dataset) == id(reopened_dataset)


async def test_open_with_id_and_name(
    storage_backend: StorageBackend,
) -> None:
    """Test that open() raises an error when both id and name are provided."""
    with pytest.raises(
        ValueError,
        match=r'Only one of "id", "name", "alias" can be specified, but following arguments '
        r'were specified: "id", "name".',
    ):
        await Dataset.open(
            id='some-id',
            name='some-name',
            storage_backend=storage_backend,
        )


async def test_push_data_single_item(dataset: Dataset) -> None:
    """Test pushing a single item to the dataset."""
    item = {'key': 'value', 'number': 42}
    await dataset.push_data(item)

    # Verify item was stored
    result = await dataset.get_data()
    assert result.count == 1
    assert result.items[0] == item


async def test_push_data_multiple_items(dataset: Dataset) -> None:
    """Test pushing multiple items to the dataset."""
    items = [
        {'id': 1, 'name': 'Item 1'},
        {'id': 2, 'name': 'Item 2'},
        {'id': 3, 'name': 'Item 3'},
    ]
    await dataset.push_data(items)

    # Verify items were stored
    result = await dataset.get_data()
    assert result.count == 3
    assert result.items == items


async def test_get_data_empty_dataset(dataset: Dataset) -> None:
    """Test getting data from an empty dataset returns empty results."""
    result = await dataset.get_data()

    assert result.count == 0
    assert result.total == 0
    assert result.items == []


async def test_get_data_with_pagination(dataset: Dataset) -> None:
    """Test getting data with offset and limit parameters for pagination."""
    # Add some items
    items = [{'id': i} for i in range(1, 11)]  # 10 items
    await dataset.push_data(items)

    # Test offset
    result = await dataset.get_data(offset=3)
    assert result.count == 7
    assert result.offset == 3
    assert result.items[0]['id'] == 4

    # Test limit
    result = await dataset.get_data(limit=5)
    assert result.count == 5
    assert result.limit == 5
    assert result.items[-1]['id'] == 5

    # Test both offset and limit
    result = await dataset.get_data(offset=2, limit=3)
    assert result.count == 3
    assert result.offset == 2
    assert result.limit == 3
    assert result.items[0]['id'] == 3
    assert result.items[-1]['id'] == 5


@pytest.mark.parametrize(
    ('offset', 'desc', 'expected_ids'),
    [
        pytest.param(2, False, [3, 4, 5], id='ascending'),
        pytest.param(2, True, [3, 2, 1], id='descending'),
        pytest.param(0, True, [5, 4, 3, 2, 1], id='descending-from-the-last-item'),
        pytest.param(7, False, [], id='offset-past-the-end'),
    ],
)
async def test_get_data_without_limit(dataset: Dataset, *, offset: int, desc: bool, expected_ids: list[int]) -> None:
    """With `limit=None`, the page holds the items from `offset` to the end, and `limit` is their number."""
    await dataset.push_data([{'id': i} for i in range(1, 6)])

    page = await dataset.get_data(offset=offset, limit=None, desc=desc)

    assert [item['id'] for item in page.items] == expected_ids
    assert page.limit == len(expected_ids)


async def test_get_data_descending_order(dataset: Dataset) -> None:
    """Test getting data in descending order reverses the item order."""
    # Add some items
    items = [{'id': i} for i in range(1, 6)]  # 5 items
    await dataset.push_data(items)

    # Get items in descending order
    result = await dataset.get_data(desc=True)

    assert result.desc is True
    assert result.items[0]['id'] == 5
    assert result.items[-1]['id'] == 1


@pytest.mark.parametrize(
    ('offset', 'limit', 'expected_ids'),
    [
        pytest.param(1, 2, [4, 3], id='offset-and-limit'),
        pytest.param(0, 0, [], id='zero-limit'),
        pytest.param(4, 3, [1], id='page-past-the-first-item'),
        pytest.param(5, 2, [], id='offset-at-the-end'),
        pytest.param(7, 2, [], id='offset-past-the-end'),
    ],
)
async def test_get_data_descending_page(dataset: Dataset, offset: int, limit: int, expected_ids: list[int]) -> None:
    """A descending page counts the positions from the last item pushed."""
    await dataset.push_data([{'id': i} for i in range(1, 6)])

    page = await dataset.get_data(desc=True, offset=offset, limit=limit)

    assert [item['id'] for item in page.items] == expected_ids
    assert page.total == 5


@pytest.mark.parametrize(
    'options',
    [
        pytest.param({'skip_empty': True}, id='skip-empty'),
        pytest.param({'clean': True}, id='clean'),
    ],
)
async def test_skip_empty_after_paging(dataset: Dataset, options: dict[str, Any]) -> None:
    """With `skip_empty` or `clean`, `offset`, `limit` and `count` count the empty items too, as on Apify."""
    await dataset.push_data([{}, {'id': 1}, {}, {'id': 2}, {'id': 3}])

    page = await dataset.get_data(offset=1, limit=2, **options)
    assert page.items == [{'id': 1}]
    assert page.count == 2

    items = await dataset.list_items(offset=1, limit=2, **options)
    assert items == [{'id': 1}]


async def test_iterate_items(dataset: Dataset) -> None:
    """Test iterating over dataset items yields each item in the correct order."""
    # Add some items
    items = [{'id': i} for i in range(1, 6)]  # 5 items
    await dataset.push_data(items)

    # Iterate over all items
    collected_items = [item async for item in dataset.iterate_items()]

    assert len(collected_items) == 5
    assert collected_items[0]['id'] == 1
    assert collected_items[-1]['id'] == 5


async def test_async_iteration(dataset: Dataset) -> None:
    """Test that the dataset can be used directly in an `async for` loop."""
    items = [{'id': i} for i in range(1, 6)]  # 5 items
    await dataset.push_data(items)

    collected_items = [item async for item in dataset]

    assert collected_items == items


async def test_async_iteration_empty_dataset(dataset: Dataset) -> None:
    """Test that iterating over an empty dataset yields nothing."""
    collected_items = [item async for item in dataset]

    assert collected_items == []


@pytest.mark.parametrize(
    ('kwargs', 'expected_ids'),
    [
        pytest.param({}, [1, 2, 3, 4, 5], id='all-items'),
        pytest.param({'limit': None}, [1, 2, 3, 4, 5], id='no-limit'),
        pytest.param({'offset': 1, 'limit': 3}, [2, 3, 4], id='offset-and-limit'),
        pytest.param({'desc': True}, [5, 4, 3, 2, 1], id='descending'),
        pytest.param({'desc': True, 'offset': 1, 'limit': 3}, [4, 3, 2], id='descending-with-offset-and-limit'),
    ],
)
async def test_iterate_items_in_pages(
    dataset: Dataset,
    monkeypatch: pytest.MonkeyPatch,
    kwargs: dict[str, Any],
    expected_ids: list[int],
) -> None:
    """Iterating over more items than fit on one page reads them page by page and yields each item once, in order."""
    await dataset.push_data([{'id': i} for i in range(1, 6)])
    get_data_spy = AsyncMock(wraps=dataset._backend.get_data)
    monkeypatch.setattr(dataset._backend, 'get_data', get_data_spy)

    items = [item async for item in dataset.iterate_items(**kwargs, chunk_size=2)]

    assert [item['id'] for item in items] == expected_ids
    page_limits = [call.kwargs['limit'] for call in get_data_spy.call_args_list]
    assert max(page_limits) <= 2


async def test_list_items(dataset: Dataset) -> None:
    """Test that list_items returns all dataset items as a list."""
    # Add some items
    items = [{'id': i} for i in range(1, 6)]  # 5 items
    await dataset.push_data(items)

    # Get all items as a list
    collected_items = await dataset.list_items()

    assert len(collected_items) == 5
    assert collected_items[0]['id'] == 1
    assert collected_items[-1]['id'] == 5


async def test_list_items_with_options(dataset: Dataset) -> None:
    """Test that list_items respects filtering options."""
    # Add some items
    items: list[dict[str, Any]] = [
        {'id': 1, 'name': 'Item 1'},
        {'id': 2, 'name': 'Item 2'},
        {'id': 3},  # Item with missing 'name' field
        {},  # Empty item
        {'id': 5, 'name': 'Item 5'},
    ]
    await dataset.push_data(items)

    # Test with offset and limit
    collected_items = await dataset.list_items(offset=1, limit=2)
    assert len(collected_items) == 2
    assert collected_items[0]['id'] == 2
    assert collected_items[1]['id'] == 3

    # Test with descending order - skip empty items to avoid KeyError
    collected_items = await dataset.list_items(desc=True, skip_empty=True)

    id_values = [item['id'] for item in collected_items]
    assert id_values == [5, 3, 2, 1], f'IDs should be in descending order. Got {id_values}'

    # Test with skip_empty
    collected_items = await dataset.list_items(skip_empty=True)
    assert len(collected_items) == 4  # Should skip the empty item
    assert all(item != {} for item in collected_items)

    # Test with fields - manually filter since 'fields' parameter is not supported
    # Get all items first
    collected_items = await dataset.list_items()
    assert len(collected_items) == 5

    # Manually extract only the 'id' field from each item
    filtered_items = [{key: item[key] for key in ['id'] if key in item} for item in collected_items]

    # Verify 'name' field is not present in any item
    assert all('name' not in item for item in filtered_items)

    # Test clean functionality manually instead of using the clean parameter
    # Get all items
    collected_items = await dataset.list_items()

    # Manually filter out empty items as 'clean' would do
    clean_items = [item for item in collected_items if item != {}]

    assert len(clean_items) == 4  # Should have 4 non-empty items
    assert all(item != {} for item in clean_items)


async def test_drop(
    storage_backend: StorageBackend,
) -> None:
    """Test dropping a dataset removes it from cache and clears its data."""
    dataset = await Dataset.open(
        name='drop-test',
        storage_backend=storage_backend,
    )

    # Add some data
    await dataset.push_data({'test': 'data'})

    # Drop the dataset
    await dataset.drop()

    # Verify dataset is empty (by creating a new one with the same name)
    new_dataset = await Dataset.open(
        name='drop-test',
        storage_backend=storage_backend,
    )

    result = await new_dataset.get_data()
    assert result.count == 0
    await new_dataset.drop()


async def test_export_to_json(
    dataset: Dataset,
    storage_backend: StorageBackend,
) -> None:
    """Test exporting dataset to JSON format."""
    # Create a key-value store for export
    kvs = await KeyValueStore.open(
        name='export-kvs',
    )

    # Add some items to the dataset
    items = [
        {'id': 1, 'name': 'Item 1'},
        {'id': 2, 'name': 'Item 2'},
        {'id': 3, 'name': 'Item 3'},
    ]
    await dataset.push_data(items)

    # Export to JSON
    await dataset.export_to(
        key='dataset_export.json',
        content_type='json',
        to_kvs_name='export-kvs',
        to_kvs_storage_backend=storage_backend,
    )

    # Retrieve the exported file
    record = await kvs.get_value(key='dataset_export.json')
    assert record is not None

    # Verify content has all the items
    assert record == items

    await kvs.drop()


async def test_export_to_csv(
    dataset: Dataset,
    storage_backend: StorageBackend,
) -> None:
    """Test exporting dataset to CSV format."""
    # Create a key-value store for export
    kvs = await KeyValueStore.open(
        name='export-kvs',
        storage_backend=storage_backend,
    )

    # Add some items to the dataset
    items = [
        {'id': 1, 'name': 'Item 1'},
        {'id': 2, 'name': 'Item 2'},
        {'id': 3, 'name': 'Item 3'},
    ]
    await dataset.push_data(items)

    # Export to CSV
    await dataset.export_to(
        key='dataset_export.csv',
        content_type='csv',
        to_kvs_name='export-kvs',
        to_kvs_storage_backend=storage_backend,
    )

    # Retrieve the exported file
    record = await kvs.get_value(key='dataset_export.csv')
    assert record is not None

    # Verify content has all the items
    assert 'id,name' in record
    assert '1,Item 1' in record
    assert '2,Item 2' in record
    assert '3,Item 3' in record

    await kvs.drop()


async def test_export_to_csv_columns(
    dataset: Dataset,
    storage_backend: StorageBackend,
) -> None:
    """Test the CSV columns come from the first item by default, and from all items with `collect_all_keys`."""
    kvs = await KeyValueStore.open(
        name='export-kvs',
        storage_backend=storage_backend,
    )

    await dataset.push_data(
        [
            {'name': 'Alice', 'age': 30},
            {'name': 'Bob', 'city': 'NYC', 'age': 25},
            {'age': 40, 'name': 'Carol'},
        ]
    )

    await dataset.export_to(
        key='first_item_keys.csv',
        content_type='csv',
        to_kvs_name='export-kvs',
        to_kvs_storage_backend=storage_backend,
        lineterminator='\n',
    )
    await dataset.export_to(
        key='all_keys.csv',
        content_type='csv',
        to_kvs_name='export-kvs',
        to_kvs_storage_backend=storage_backend,
        collect_all_keys=True,
        lineterminator='\n',
    )

    assert await kvs.get_value(key='first_item_keys.csv') == 'name,age\nAlice,30\nBob,25\nCarol,40\n'
    assert await kvs.get_value(key='all_keys.csv') == 'name,age,city\nAlice,30,\nBob,25,NYC\nCarol,40,\n'

    await kvs.drop()


async def test_export_to_invalid_content_type(dataset: Dataset) -> None:
    """Test exporting dataset with invalid content type raises error."""
    with pytest.raises(ValueError, match=r'Unsupported content type'):
        await dataset.export_to(key='invalid_export', content_type='invalid')  # ty: ignore[no-matching-overload]


@pytest.mark.parametrize(
    ('content_type', 'expected_record'),
    [
        pytest.param('json', [{'id': 1, 'name': 'Item 1'}], id='json'),
        pytest.param('csv', 'id,name\n1,Item 1\n', id='csv'),
    ],
)
async def test_export_to_kvs_alias(
    dataset: Dataset,
    storage_backend: StorageBackend,
    content_type: Literal['json', 'csv'],
    expected_record: Any,
) -> None:
    """Test exporting dataset to a key-value store opened by alias."""
    await dataset.push_data([{'id': 1, 'name': 'Item 1'}])

    await dataset.export_to(
        key='dataset_export',
        content_type=content_type,
        to_kvs_alias='export-alias',
        to_kvs_storage_backend=storage_backend,
    )

    kvs = await KeyValueStore.open(alias='export-alias', storage_backend=storage_backend)
    default_kvs = await KeyValueStore.open(storage_backend=storage_backend)
    assert await kvs.get_value(key='dataset_export') == expected_record
    assert await default_kvs.get_value(key='dataset_export') is None

    await kvs.drop()


@pytest.mark.parametrize(
    ('to_kvs_id', 'to_kvs_name'),
    [
        pytest.param('some-id', None, id='id-and-alias'),
        pytest.param(None, 'some-name', id='name-and-alias'),
    ],
)
async def test_export_to_rejects_alias_with_id_or_name(
    dataset: Dataset,
    to_kvs_id: str | None,
    to_kvs_name: str | None,
) -> None:
    """Test exporting dataset fails when the alias is given together with an ID or a name."""
    with pytest.raises(ValueError, match=r'Only one of "id", "name", "alias" can be specified'):
        await dataset.export_to(
            key='dataset_export',
            content_type='json',
            to_kvs_id=to_kvs_id,
            to_kvs_name=to_kvs_name,
            to_kvs_alias='some-alias',
        )


async def test_export_with_multiple_kwargs(dataset: Dataset, tmp_path: Path) -> None:
    """Test exporting dataset using many optional arguments together."""
    target_kvs_name = 'some-kvs'
    target_storage_backend = FileSystemStorageBackend()
    export_key = 'exported_dataset'
    data = {'some key': 'some data'}

    # Prepare custom directory and configuration
    custom_dir_name = 'some_dir'
    custom_dir = tmp_path / custom_dir_name
    custom_dir.mkdir()
    target_configuration = Configuration(storage_dir=str(custom_dir))

    # Set expected values
    expected_exported_data = [{'some key': 'some data'}]
    expected_kvs_dir = custom_dir / 'key_value_stores' / target_kvs_name

    # Populate dataset and export
    await dataset.push_data(data)
    await dataset.export_to(
        key=export_key,
        content_type='json',
        to_kvs_name=target_kvs_name,
        to_kvs_storage_backend=target_storage_backend,
        to_kvs_configuration=target_configuration,
    )

    # Verify the directory was created
    assert expected_kvs_dir.is_dir()
    # Verify that kvs contains the exported data
    kvs = await KeyValueStore.open(
        name=target_kvs_name, storage_backend=target_storage_backend, configuration=target_configuration
    )

    assert await kvs.get_value(key=export_key) == expected_exported_data


async def test_large_dataset(dataset: Dataset) -> None:
    """Test handling a large dataset with many items."""
    items = [{'id': i, 'value': f'value-{i}'} for i in range(100)]
    await dataset.push_data(items)

    # Test that all items are retrieved
    result = await dataset.get_data(limit=None)
    assert result.count == 100
    assert result.total == 100

    # Test pagination with large datasets
    result = await dataset.get_data(offset=50, limit=25)
    assert result.count == 25
    assert result.offset == 50
    assert result.items[0]['id'] == 50
    assert result.items[-1]['id'] == 74


async def test_purge(
    storage_backend: StorageBackend,
) -> None:
    """Test purging a dataset removes all data but keeps the dataset itself."""
    # First create a dataset
    dataset = await Dataset.open(
        name='purge-test-dataset',
        storage_backend=storage_backend,
    )

    # Add some data
    initial_items = [
        {'id': 1, 'name': 'Item 1'},
        {'id': 2, 'name': 'Item 2'},
        {'id': 3, 'name': 'Item 3'},
    ]
    await dataset.push_data(initial_items)

    # Verify data was added
    data = await dataset.get_data()
    assert data.count == 3
    assert data.total == 3
    metadata = await dataset.get_metadata()
    assert metadata.item_count == 3

    # Record the dataset ID
    dataset_id = dataset.id

    # Purge the dataset
    await dataset.purge()

    # Verify the dataset still exists but is empty
    assert dataset.id == dataset_id  # Same ID preserved
    assert dataset.name == 'purge-test-dataset'  # Same name preserved

    # Dataset should be empty now
    data = await dataset.get_data()
    assert data.count == 0
    assert data.total == 0
    metadata = await dataset.get_metadata()
    assert metadata.item_count == 0

    # Verify we can add new data after purging
    new_item = {'id': 4, 'name': 'New Item After Purge'}
    await dataset.push_data(new_item)

    data = await dataset.get_data()
    assert data.count == 1
    assert data.items[0]['name'] == 'New Item After Purge'

    # Clean up
    await dataset.drop()


async def test_purge_updates_timestamps_at_once(storage_backend: StorageBackend, metadata_clock: Mock) -> None:
    """A purge updates both timestamps at once, also on an empty dataset right after another purge."""
    dataset = await Dataset.open(name='purge-timestamps', storage_backend=storage_backend)
    start = metadata_clock.now.return_value
    await dataset.push_data({'id': 1})

    metadata_clock.now.return_value = start + timedelta(seconds=1)
    await dataset.purge()

    # The second purge finds the dataset empty, so it changes no count.
    purge_time = start + timedelta(seconds=2)
    metadata_clock.now.return_value = purge_time
    await dataset.purge()

    metadata = await dataset.get_metadata()
    assert metadata.accessed_at == purge_time
    assert metadata.modified_at == purge_time


async def test_open_with_alias(
    storage_backend: StorageBackend,
) -> None:
    """Test opening datasets with alias parameter for NDU functionality."""
    # Create datasets with different aliases
    dataset_1 = await Dataset.open(
        alias='test_alias_1',
        storage_backend=storage_backend,
    )
    dataset_2 = await Dataset.open(
        alias='test_alias_2',
        storage_backend=storage_backend,
    )

    # Verify they have different IDs but no names (unnamed)
    assert dataset_1.id != dataset_2.id
    assert dataset_1.name is None
    assert dataset_2.name is None

    # Add different data to each
    await dataset_1.push_data({'source': 'alias_1', 'value': 1})
    await dataset_2.push_data({'source': 'alias_2', 'value': 2})

    # Verify data isolation
    data_1 = await dataset_1.get_data()
    data_2 = await dataset_2.get_data()

    assert data_1.count == 1
    assert data_2.count == 1
    assert data_1.items[0]['source'] == 'alias_1'
    assert data_2.items[0]['source'] == 'alias_2'

    # Clean up
    await dataset_1.drop()
    await dataset_2.drop()


async def test_alias_caching(
    storage_backend: StorageBackend,
) -> None:
    """Test that datasets with same alias return same instance (cached)."""
    # Open dataset with alias
    dataset_1 = await Dataset.open(
        alias='cache_test',
        storage_backend=storage_backend,
    )

    # Open again with same alias
    dataset_2 = await Dataset.open(
        alias='cache_test',
        storage_backend=storage_backend,
    )

    # Should be same instance
    assert dataset_1 is dataset_2
    assert dataset_1.id == dataset_2.id

    # Clean up
    await dataset_1.drop()


async def test_alias_with_id_error(
    storage_backend: StorageBackend,
) -> None:
    """Test that providing both alias and id raises error."""
    with pytest.raises(
        ValueError,
        match=r'Only one of "id", "name", "alias" can be specified, but following arguments '
        r'were specified: "id", "alias".',
    ):
        await Dataset.open(
            id='some-id',
            alias='some-alias',
            storage_backend=storage_backend,
        )


async def test_alias_with_name_error(
    storage_backend: StorageBackend,
) -> None:
    """Test that providing both alias and name raises error."""
    with pytest.raises(
        ValueError,
        match=r'Only one of "id", "name", "alias" can be specified, but following arguments '
        r'were specified: "name", "alias".',
    ):
        await Dataset.open(
            name='some-name',
            alias='some-alias',
            storage_backend=storage_backend,
        )


async def test_alias_with_all_parameters_error(
    storage_backend: StorageBackend,
) -> None:
    """Test that providing id, name, and alias raises error."""
    with pytest.raises(
        ValueError,
        match=r'Only one of "id", "name", "alias" can be specified, but following arguments '
        r'were specified: "id", "name", "alias".',
    ):
        await Dataset.open(
            id='some-id',
            name='some-name',
            alias='some-alias',
            storage_backend=storage_backend,
        )


async def test_alias_with_special_characters(
    storage_backend: StorageBackend,
) -> None:
    """Test alias functionality with special characters."""
    special_aliases = [
        'alias-with-dashes',
        'alias_with_underscores',
        'alias.with.dots',
        'alias123with456numbers',
        'CamelCaseAlias',
    ]

    datasets = []
    for alias in special_aliases:
        dataset = await Dataset.open(
            alias=alias,
            storage_backend=storage_backend,
        )
        datasets.append(dataset)

        # Add data with the alias as identifier
        await dataset.push_data({'alias_used': alias, 'test': 'special_chars'})

    # Verify all work correctly
    for i, dataset in enumerate(datasets):
        data = await dataset.get_data()
        assert data.count == 1
        assert data.items[0]['alias_used'] == special_aliases[i]

    # Clean up
    for dataset in datasets:
        await dataset.drop()


async def test_named_vs_alias_conflict_detection(
    storage_backend: StorageBackend,
) -> None:
    """Test that conflicts between named and alias storages are detected."""
    # Test 1: Create named storage first, then try alias with same name
    named_dataset = await Dataset.open(name='conflict-test', storage_backend=storage_backend)
    assert named_dataset.name == 'conflict-test'

    # Try to create alias with same name - should raise error
    with pytest.raises(ValueError, match=r'Cannot create alias storage "conflict-test".*already exists'):
        await Dataset.open(alias='conflict-test', storage_backend=storage_backend)

    # Clean up
    await named_dataset.drop()

    # Test 2: Create alias first, then try named with same name
    alias_dataset = await Dataset.open(alias='conflict-test2', storage_backend=storage_backend)
    assert alias_dataset.name is None  # Alias storages have no name

    # Try to create named with same name - should raise error
    with pytest.raises(ValueError, match=r'Cannot create named storage "conflict-test2".*already exists'):
        await Dataset.open(name='conflict-test2', storage_backend=storage_backend)

    # Clean up
    await alias_dataset.drop()


async def test_alias_parameter(
    storage_backend: StorageBackend,
) -> None:
    """Test dataset creation and operations with alias parameter."""
    # Create dataset with alias
    alias_dataset = await Dataset.open(
        alias='test_alias',
        storage_backend=storage_backend,
    )

    # Verify alias dataset properties
    assert alias_dataset.id is not None
    assert alias_dataset.name is None  # Alias storages should be unnamed

    # Test data operations
    await alias_dataset.push_data({'type': 'alias', 'value': 1})
    data = await alias_dataset.get_data()
    assert data.count == 1
    assert data.items[0]['type'] == 'alias'

    await alias_dataset.drop()


async def test_alias_vs_named_isolation(
    storage_backend: StorageBackend,
) -> None:
    """Test that alias and named datasets with same identifier are isolated."""
    # Create named dataset
    named_dataset = await Dataset.open(
        name='test-identifier',
        storage_backend=storage_backend,
    )

    # Verify named dataset
    assert named_dataset.name == 'test-identifier'
    await named_dataset.push_data({'type': 'named'})

    # Clean up named dataset first
    await named_dataset.drop()

    # Now create alias dataset with same identifier (should work after cleanup)
    alias_dataset = await Dataset.open(
        alias='test_identifier',
        storage_backend=storage_backend,
    )

    # Should be different instance
    assert alias_dataset.name is None
    await alias_dataset.push_data({'type': 'alias'})

    # Verify alias data
    alias_data = await alias_dataset.get_data()
    assert alias_data.items[0]['type'] == 'alias'

    await alias_dataset.drop()


async def test_default_vs_alias_default_equivalence(
    storage_backend: StorageBackend,
) -> None:
    """Test that default dataset and alias='default' are equivalent."""
    # Open default dataset
    default_dataset = await Dataset.open(
        storage_backend=storage_backend,
    )

    alias_default_dataset = await Dataset.open(
        alias=StorageInstanceManager._DEFAULT_STORAGE_ALIAS,
        storage_backend=storage_backend,
    )

    # Should be the same
    assert default_dataset.id == alias_default_dataset.id
    assert default_dataset.name is None
    assert alias_default_dataset.name is None

    # Data should be shared
    await default_dataset.push_data({'source': 'default'})
    data = await alias_default_dataset.get_data()
    assert data.items[0]['source'] == 'default'

    await default_dataset.drop()


async def test_multiple_alias_isolation(
    storage_backend: StorageBackend,
) -> None:
    """Test that different aliases create separate datasets."""
    datasets = []

    for i in range(3):
        dataset = await Dataset.open(
            alias=f'alias_{i}',
            storage_backend=storage_backend,
        )
        await dataset.push_data({'alias': f'alias_{i}', 'index': i})
        datasets.append(dataset)

    # All should be different
    for i in range(3):
        for j in range(i + 1, 3):
            assert datasets[i].id != datasets[j].id

    # Verify data isolation
    for i, dataset in enumerate(datasets):
        data = await dataset.get_data()
        assert data.items[0]['alias'] == f'alias_{i}'
        await dataset.drop()


async def test_purge_on_start_enabled(
    storage_backend: StorageBackend,
    next_run_storage_backend: StorageBackend,
) -> None:
    """Test purge behavior when purge_on_start=True: named storages retain data, unnamed storages are purged."""

    # Skip this test for memory storage since it doesn't persist data between backend instances.
    if isinstance(storage_backend, MemoryStorageBackend):
        raise pytest.skip.Exception('Memory storage does not persist data between backend instances.')

    configuration = Configuration(purge_on_start=True)

    # First, create all storage types with purge enabled and add data.
    default_dataset = await Dataset.open(
        storage_backend=storage_backend,
        configuration=configuration,
    )

    alias_dataset = await Dataset.open(
        alias='purge-test-alias',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    named_dataset = await Dataset.open(
        name='purge-test-named',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    await default_dataset.push_data({'type': 'default', 'data': 'should_be_purged'})
    await alias_dataset.push_data({'type': 'alias', 'data': 'should_be_purged'})
    await named_dataset.push_data({'type': 'named', 'data': 'should_persist'})

    # Verify data was added
    default_data = await default_dataset.get_data()
    alias_data = await alias_dataset.get_data()
    named_data = await named_dataset.get_data()

    assert len(default_data.items) == 1
    assert len(alias_data.items) == 1
    assert len(named_data.items) == 1

    # Verify that default and alias storages are unnamed
    default_metadata = await default_dataset.get_metadata()
    alias_metadata = await alias_dataset.get_metadata()
    named_metadata = await named_dataset.get_metadata()

    assert default_metadata.name is None
    assert alias_metadata.name is None
    assert named_metadata.name == 'purge-test-named'

    # Clear the storage cache and reopen the storages through a new storage backend to simulate the next run.
    service_locator.storage_instance_manager.clear_cache()

    # Now "reopen" all storages
    default_dataset_2 = await Dataset.open(
        storage_backend=next_run_storage_backend,
        configuration=configuration,
    )
    alias_dataset_2 = await Dataset.open(
        alias='purge-test-alias',
        storage_backend=next_run_storage_backend,
        configuration=configuration,
    )
    named_dataset_2 = await Dataset.open(
        name='purge-test-named',
        storage_backend=next_run_storage_backend,
        configuration=configuration,
    )

    # Check the data after purge
    default_data_after = await default_dataset_2.get_data()
    alias_data_after = await alias_dataset_2.get_data()
    named_data_after = await named_dataset_2.get_data()

    # Unnamed storages (alias and default) should be purged (data removed)
    assert len(default_data_after.items) == 0
    assert len(alias_data_after.items) == 0

    # Named storage should retain data (not purged)
    assert len(named_data_after.items) == 1

    # Clean up
    await named_dataset_2.drop()
    await alias_dataset_2.drop()
    await default_dataset_2.drop()


async def test_purge_on_start_disabled(storage_backend: StorageBackend) -> None:
    """Test purge behavior when purge_on_start=False: all storages retain data regardless of type."""

    # Skip this test for memory storage since it doesn't persist data between backend instances.
    if isinstance(storage_backend, MemoryStorageBackend):
        raise pytest.skip.Exception('Memory storage does not persist data between backend instances.')

    configuration = Configuration(purge_on_start=False)

    # First, create all storage types with purge disabled and add data.
    default_dataset = await Dataset.open(
        storage_backend=storage_backend,
        configuration=configuration,
    )

    alias_dataset = await Dataset.open(
        alias='purge-test-alias',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    named_dataset = await Dataset.open(
        name='purge-test-named',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    await default_dataset.push_data({'type': 'default', 'data': 'should_persist'})
    await alias_dataset.push_data({'type': 'alias', 'data': 'should_persist'})
    await named_dataset.push_data({'type': 'named', 'data': 'should_persist'})

    # Verify data was added
    default_data = await default_dataset.get_data()
    alias_data = await alias_dataset.get_data()
    named_data = await named_dataset.get_data()

    assert len(default_data.items) == 1
    assert len(alias_data.items) == 1
    assert len(named_data.items) == 1

    # Verify that default and alias storages are unnamed
    default_metadata = await default_dataset.get_metadata()
    alias_metadata = await alias_dataset.get_metadata()
    named_metadata = await named_dataset.get_metadata()

    assert default_metadata.name is None
    assert alias_metadata.name is None
    assert named_metadata.name == 'purge-test-named'

    # Clear storage cache to simulate "reopening" storages
    service_locator.storage_instance_manager.clear_cache()

    # Now "reopen" all storages
    default_dataset_2 = await Dataset.open(
        storage_backend=storage_backend,
        configuration=configuration,
    )
    alias_dataset_2 = await Dataset.open(
        alias='purge-test-alias',
        storage_backend=storage_backend,
        configuration=configuration,
    )
    named_dataset_2 = await Dataset.open(
        name='purge-test-named',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    # Check the data after purge
    default_data_after = await default_dataset_2.get_data()
    alias_data_after = await alias_dataset_2.get_data()
    named_data_after = await named_dataset_2.get_data()

    # All storages should retain data (not purged)
    assert len(default_data_after.items) == 1
    assert len(alias_data_after.items) == 1
    assert len(named_data_after.items) == 1

    assert default_data_after.items[0]['data'] == 'should_persist'
    assert alias_data_after.items[0]['data'] == 'should_persist'
    assert named_data_after.items[0]['data'] == 'should_persist'

    # Clean up
    await default_dataset_2.drop()
    await alias_dataset_2.drop()
    await named_dataset_2.drop()


async def test_name_default_not_allowed(storage_backend: StorageBackend) -> None:
    """Test that storage can't have default alias as name, to prevent collisions with unnamed storage alias."""
    with pytest.raises(
        ValueError,
        match=f'Storage name cannot be "{StorageInstanceManager._DEFAULT_STORAGE_ALIAS}" as '
        f'it is reserved for default alias.',
    ):
        await Dataset.open(name=StorageInstanceManager._DEFAULT_STORAGE_ALIAS, storage_backend=storage_backend)


@pytest.mark.parametrize(
    ('name', 'is_valid'),
    [
        pytest.param('F', True, id='single-char'),
        pytest.param('7', True, id='single-digit'),
        pytest.param('FtghdfseySds', True, id='mixed-case'),
        pytest.param('125673450', True, id='all-digits'),
        pytest.param('Ft2134Sfe0O1hf', True, id='mixed-alphanumeric'),
        pytest.param('name-with-dashes', True, id='dashes'),
        pytest.param('1-value', True, id='number-start'),
        pytest.param('value-1', True, id='number-end'),
        pytest.param('test-1-value', True, id='number-middle'),
        pytest.param('test-------value', True, id='multiple-dashes'),
        pytest.param('test-VALUES-test', True, id='multiple-cases'),
        pytest.param('name_with_underscores', False, id='underscores'),
        pytest.param('name with spaces', False, id='spaces'),
        pytest.param('-test', False, id='dashes-start'),
        pytest.param('test-', False, id='dashes-end'),
        pytest.param('../outside', False, id='parent-ref'),
        pytest.param('with/slash', False, id='slash'),
    ],
)
async def test_validate_name(storage_backend: StorageBackend, name: str, *, is_valid: bool) -> None:
    """Test name validation logic."""
    if is_valid:
        # Should not raise
        dataset = await Dataset.open(name=name, storage_backend=storage_backend)
        assert dataset.name == name
        await dataset.drop()
    else:
        with pytest.raises(ValueError, match=rf'Invalid storage name "{name}".*'):
            await Dataset.open(name=name, storage_backend=storage_backend)


@pytest.mark.parametrize(
    ('alias', 'is_valid'),
    [
        pytest.param('valid-alias', True, id='dashes'),
        pytest.param('alias_with_underscores', True, id='underscores'),
        pytest.param('alias.with.dots', True, id='dots'),
        pytest.param('CamelCaseAlias', True, id='mixed-case'),
        pytest.param('../outside', False, id='parent-ref'),
        pytest.param('..', False, id='bare-parent'),
        pytest.param('.', False, id='bare-current'),
        pytest.param('nested/alias', False, id='slash'),
        pytest.param('back\\slash', False, id='backslash'),
    ],
)
async def test_validate_alias(storage_backend: StorageBackend, alias: str, *, is_valid: bool) -> None:
    """Test alias validation logic, including rejection of values that would resolve outside the storage dir."""
    if is_valid:
        # Should not raise.
        dataset = await Dataset.open(alias=alias, storage_backend=storage_backend)
        await dataset.drop()
    else:
        with pytest.raises(ValueError, match=r'Invalid storage alias'):
            await Dataset.open(alias=alias, storage_backend=storage_backend)


async def test_record_with_noascii_chars(dataset: Dataset) -> None:
    """Test handling record with non-ASCII characters."""
    init_value = {
        'record_1': 'Supermaxi El Jardín',
        'record_2': 'záznam dva',
        'record_3': '記録三',
    }

    # Save the record to the dataset
    await dataset.push_data(init_value)

    # Get the record and verify
    value = await dataset.get_data()
    assert value is not None
    assert value.items[0] == init_value


async def test_push_data_stores_snapshot(dataset: Dataset) -> None:
    """Mutating an item after pushing it doesn't change the stored item."""
    item: dict[str, Any] = {'key': 'value', 'nested': {'list': [1, 2]}}
    await dataset.push_data(item)

    item['key'] = 'changed'
    item['nested']['list'].append(3)

    result = await dataset.get_data()
    assert result.items == [{'key': 'value', 'nested': {'list': [1, 2]}}]


async def test_push_same_object_twice_stores_independent_items(dataset: Dataset) -> None:
    """Pushing one object twice, mutating it in between, stores two independent items."""
    item = {'count': 1}
    await dataset.push_data(item)
    item['count'] = 2
    await dataset.push_data(item)

    result = await dataset.get_data()
    assert result.items == [{'count': 1}, {'count': 2}]


async def test_mutating_read_item_does_not_change_stored_item(dataset: Dataset) -> None:
    """Mutating an item returned by `get_data` or `iterate_items` doesn't change the stored item."""
    await dataset.push_data({'key': {'nested': 'value'}})

    result = await dataset.get_data()
    result.items[0]['key']['nested'] = 'changed by get_data'  # ty: ignore[invalid-assignment]
    async for item in dataset.iterate_items():
        item['key']['nested'] = 'changed by iterate_items'  # ty: ignore[invalid-assignment]

    result = await dataset.get_data()
    assert result.items == [{'key': {'nested': 'value'}}]


@pytest.mark.parametrize(
    ('item', 'error_type'),
    [
        pytest.param(circular_dict(), ValueError, id='circular-reference'),
        pytest.param({'nested': {(1, 2): 'tuple key'}}, TypeError, id='tuple-key'),
        pytest.param(['not', 'a', 'dict'], TypeError, id='not-a-dict'),
        pytest.param({'text': 'cut emoji \ud83d'}, UnicodeEncodeError, id='unpaired-surrogate'),
        pytest.param({'created_at': datetime(2026, 1, 1, tzinfo=UTC)}, TypeError, id='datetime'),
        pytest.param({'tags': {'single'}}, TypeError, id='set'),
        pytest.param({'nested': {'raw': b'bytes'}}, TypeError, id='bytes'),
    ],
)
async def test_push_data_rejects_invalid_item(dataset: Dataset, item: Any, error_type: type[Exception]) -> None:
    """An invalid item raises an error naming its index, and nothing of the batch is stored."""
    with pytest.raises(error_type, match='Data item at index 1'):
        await dataset.push_data([{'valid': True}, item])

    metadata = await dataset.get_metadata()
    assert metadata.item_count == 0
    assert (await dataset.get_data()).items == []


@pytest.mark.parametrize(
    ('item', 'expected'),
    [
        pytest.param({1: 'int key', None: 'none key'}, {'1': 'int key', 'null': 'none key'}, id='non-string-keys'),
        # The same as `JSON.stringify` in JavaScript.
        pytest.param(
            {'nan': float('nan'), 'inf': float('inf'), 'negative_inf': float('-inf')},
            {'nan': None, 'inf': None, 'negative_inf': None},
            id='nan-and-infinity',
        ),
        pytest.param(
            MappingProxyType({'key': 'value', 'nested': MappingProxyType({'inner': 1})}),
            {'key': 'value', 'nested': {'inner': 1}},
            id='mapping',
        ),
        pytest.param(
            {'range': range(3), 'deque': deque([1, deque([2])])},
            {'range': [0, 1, 2], 'deque': [1, [2]]},
            id='sequence',
        ),
        pytest.param({'name': UserString('abc')}, {'name': 'abc'}, id='userstring'),
    ],
)
async def test_push_data_converts_to_json(
    dataset: Dataset,
    monkeypatch: pytest.MonkeyPatch,
    item: Any,
    expected: dict[str, Any],
) -> None:
    """A pushed item is passed to the storage backend and stored as its JSON form."""
    push_data_spy = AsyncMock(wraps=dataset._backend.push_data)
    monkeypatch.setattr(dataset._backend, 'push_data', push_data_spy)

    await dataset.push_data(item)

    push_data_spy.assert_awaited_once_with([expected])
    result = await dataset.get_data()
    assert result.items == [expected]


@pytest.mark.parametrize(
    'data',
    [
        pytest.param('', id='empty-string'),
        pytest.param('text', id='string'),
        pytest.param(b'bytes', id='bytes'),
        pytest.param(5, id='number'),
    ],
)
async def test_push_data_rejects_non_dict_data(dataset: Dataset, data: Any) -> None:
    """Data that is neither a dict nor a sequence of dicts raises an error without an index, and stores nothing."""
    with pytest.raises(TypeError, match='Data item is not a dict'):
        await dataset.push_data(data)

    metadata = await dataset.get_metadata()
    assert metadata.item_count == 0


async def test_push_data_empty_list(dataset: Dataset, monkeypatch: pytest.MonkeyPatch) -> None:
    """Pushing an empty list doesn't call the storage backend."""
    push_data_spy = AsyncMock(wraps=dataset._backend.push_data)
    monkeypatch.setattr(dataset._backend, 'push_data', push_data_spy)

    await dataset.push_data([])

    push_data_spy.assert_not_awaited()


async def test_unsupported_options_warn_once(caplog: pytest.LogCaptureFixture) -> None:
    """An option the storage backend doesn't support logs a warning naming it and the backend, once per dataset."""
    storage_backend = MemoryStorageBackend()
    dataset = await Dataset.open(storage_backend=storage_backend)
    other_dataset = await Dataset.open(name='other', storage_backend=storage_backend)
    await dataset.push_data([{'id': i} for i in range(1, 6)])

    with caplog.at_level(logging.WARNING):
        await dataset.get_data(fields=['id'])
        await dataset.list_items(fields=['id'], chunk_size=2)
        await dataset.list_items(skip_hidden=True)
        await other_dataset.get_data(fields=['id'])

    messages = [record.getMessage() for record in caplog.records if 'not supported' in record.getMessage()]
    assert messages == [
        "The arguments ['fields'] of get_data are not supported by MemoryDatasetBackend.",
        "The arguments ['skip_hidden'] of get_data are not supported by MemoryDatasetBackend.",
        "The arguments ['fields'] of get_data are not supported by MemoryDatasetBackend.",
    ]


async def test_list_options_reach_backend() -> None:
    """`get_data` and the iteration pass the list options to the storage backend, on every page."""
    backend = AsyncMock(spec=DatasetBackend)
    backend.get_data.side_effect = [
        DatasetItemsListPage(count=0, offset=0, limit=10, total=0, items=[]),
        DatasetItemsListPage(count=2, offset=0, limit=2, total=3, items=[{'id': 1}, {'id': 2}]),
        DatasetItemsListPage(count=1, offset=2, limit=2, total=3, items=[{'id': 3}]),
    ]
    dataset = Dataset(backend, id='dataset-id', name=None)
    options: dict[str, Any] = {
        'clean': True,
        'fields': ['id'],
        'omit': ['secret'],
        'unwind': ['tags'],
        'skip_empty': True,
        'skip_hidden': True,
    }

    await dataset.get_data(limit=10, flatten=['nested'], view='overview', **options)
    await dataset.list_items(chunk_size=2, **options)

    first_call, *page_calls = backend.get_data.call_args_list
    expected_kwargs = {'offset': 0, 'limit': 10, 'desc': False, 'flatten': ['nested'], 'view': 'overview', **options}
    assert first_call.kwargs == expected_kwargs
    assert len(page_calls) == 2
    for call in page_calls:
        assert options.items() <= call.kwargs.items()


@pytest.mark.parametrize(
    'chunk_size',
    [
        pytest.param(0, id='zero'),
        pytest.param(-1, id='negative'),
    ],
)
async def test_chunk_size_below_one_raises(dataset: Dataset, chunk_size: int) -> None:
    """`iterate_items` and `list_items` raise for a `chunk_size` below 1."""
    with pytest.raises(ValueError, match='at least 1'):
        _ = [item async for item in dataset.iterate_items(chunk_size=chunk_size)]

    with pytest.raises(ValueError, match='at least 1'):
        await dataset.list_items(chunk_size=chunk_size)


@pytest.mark.parametrize(
    ('offset', 'limit', 'message'),
    [
        pytest.param(-1, None, '`offset` must be at least 0', id='negative-offset'),
        pytest.param(0, -1, '`limit` must be at least 0', id='negative-limit'),
    ],
)
async def test_negative_offset_or_limit_raises(dataset: Dataset, offset: int, limit: int | None, message: str) -> None:
    """`get_data`, `iterate_items` and `list_items` raise for a negative `offset` or `limit`."""
    with pytest.raises(ValueError, match=message):
        await dataset.get_data(offset=offset, limit=limit)

    with pytest.raises(ValueError, match=message):
        _ = [item async for item in dataset.iterate_items(offset=offset, limit=limit)]

    with pytest.raises(ValueError, match=message):
        await dataset.list_items(offset=offset, limit=limit)


@pytest.mark.parametrize(
    ('pages', 'expected_ids'),
    [
        pytest.param(
            [
                DatasetItemsListPage(count=2, offset=0, limit=2, total=5, items=[{'id': 1}]),
                DatasetItemsListPage(count=2, offset=2, limit=2, total=5, items=[{'id': 3}, {'id': 4}]),
                DatasetItemsListPage(count=1, offset=4, limit=2, total=5, items=[{'id': 5}]),
            ],
            [1, 3, 4, 5],
            id='page-shortened-by-a-skipped-item',
        ),
        pytest.param(
            [
                DatasetItemsListPage(count=2, offset=0, limit=2, total=0, items=[{'id': 1}, {'id': 2}]),
                DatasetItemsListPage(count=1, offset=2, limit=2, total=0, items=[{'id': 3}]),
            ],
            [1, 2, 3],
            id='total-lower-than-the-items-read',
        ),
    ],
)
async def test_iterate_items_reads_to_the_end(pages: list[DatasetItemsListPage], expected_ids: list[int]) -> None:
    """A short page before `total`, or a full page past a stale `total`, doesn't end the iteration."""
    backend = AsyncMock(spec=DatasetBackend)
    backend.get_data.side_effect = pages
    dataset = Dataset(backend, id='dataset-id', name=None)

    items = [item async for item in dataset.iterate_items(chunk_size=2)]

    assert [item['id'] for item in items] == expected_ids
    assert [call.kwargs['offset'] for call in backend.get_data.call_args_list] == [page.offset for page in pages]


async def test_iterate_items_ends_on_drop(dataset: Dataset) -> None:
    """Dropping the dataset while iterating over it ends the iteration after the page that was already read."""
    await dataset.push_data([{'id': i} for i in range(1, 6)])

    items = []
    async for item in dataset.iterate_items(chunk_size=2):
        items.append(item)
        if len(items) == 1:
            await dataset.drop()

    assert items == [{'id': 1}, {'id': 2}]
