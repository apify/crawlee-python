from __future__ import annotations

import asyncio
import json
import shutil
from pathlib import Path
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest

from crawlee._consts import METADATA_FILENAME
from crawlee.configuration import Configuration
from crawlee.storage_backends import FileSystemStorageBackend

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from crawlee.storage_backends._file_system import FileSystemDatasetBackend


@pytest.fixture
def configuration(tmp_path: Path) -> Configuration:
    return Configuration(
        storage_dir=str(tmp_path),
    )


@pytest.fixture
async def dataset_backend(configuration: Configuration) -> AsyncGenerator[FileSystemDatasetBackend, None]:
    """A fixture for a file system dataset backend."""
    backend = await FileSystemStorageBackend().create_dataset_backend(name='test-dataset', configuration=configuration)
    yield backend
    await backend.drop()


async def test_file_and_directory_creation(configuration: Configuration) -> None:
    """Test that file system dataset creates proper files and directories."""
    backend = await FileSystemStorageBackend().create_dataset_backend(name='new-dataset', configuration=configuration)

    # Verify files were created
    assert backend.path_to_dataset.exists()
    assert backend.path_to_metadata.exists()

    # Verify metadata file structure
    with backend.path_to_metadata.open() as f:
        metadata = json.load(f)
        backend_metadata = await backend.get_metadata()
        assert metadata['id'] == backend_metadata.id
        assert metadata['name'] == 'new-dataset'
        assert metadata['itemCount'] == 0

    await backend.drop()


@pytest.mark.parametrize(
    'invalid_value',
    [
        pytest.param('../outside', id='parent-ref'),
        pytest.param('..', id='bare-parent'),
        pytest.param('/abs/outside', id='absolute-path'),
    ],
)
async def test_open_rejects_invalid_name_or_alias(
    configuration: Configuration, tmp_path: Path, invalid_value: str
) -> None:
    """The low-level backend must reject names/aliases that resolve outside the storage directory.

    This covers direct usage of the storage backend, which bypasses the high-level validation.
    """
    storage_backend = FileSystemStorageBackend()

    with pytest.raises(ValueError, match='Invalid storage name or alias'):
        await storage_backend.create_dataset_backend(alias=invalid_value, configuration=configuration)

    with pytest.raises(ValueError, match='Invalid storage name or alias'):
        await storage_backend.create_dataset_backend(name=invalid_value, configuration=configuration)

    # Nothing should have been written outside the configured storage directory.
    assert not (tmp_path / 'outside').exists()


async def test_file_persistence_and_content_verification(dataset_backend: FileSystemDatasetBackend) -> None:
    """Test that data is properly persisted to files with correct content."""
    item = {'key': 'value', 'number': 42}
    await dataset_backend.push_data(item)

    # Verify files are created on disk
    all_files = list(dataset_backend.path_to_dataset.glob('*.json'))
    assert len(all_files) == 2  # 1 data file + 1 metadata file

    # Verify actual file content
    data_files = [item for item in all_files if item.name != METADATA_FILENAME]
    assert len(data_files) == 1

    with Path(data_files[0]).open() as f:
        saved_item = json.load(f)
        assert saved_item == item

    # Test multiple items file creation
    items = [{'id': 1, 'name': 'Item 1'}, {'id': 2, 'name': 'Item 2'}, {'id': 3, 'name': 'Item 3'}]
    await dataset_backend.push_data(items)

    all_files = list(dataset_backend.path_to_dataset.glob('*.json'))
    assert len(all_files) == 5  # 4 data files + 1 metadata file

    data_files = [f for f in all_files if f.name != METADATA_FILENAME]
    assert len(data_files) == 4  # Original item + 3 new items


async def test_drop_removes_files_from_disk(dataset_backend: FileSystemDatasetBackend) -> None:
    """Test that dropping a dataset removes the entire dataset directory from disk."""
    await dataset_backend.push_data({'test': 'data'})

    assert dataset_backend.path_to_dataset.exists()

    # Drop the dataset
    await dataset_backend.drop()

    assert not dataset_backend.path_to_dataset.exists()


async def test_metadata_file_updates(dataset_backend: FileSystemDatasetBackend) -> None:
    """Test that metadata file is updated correctly after operations."""
    # Record initial timestamps
    metadata = await dataset_backend.get_metadata()
    initial_created = metadata.created_at
    initial_accessed = metadata.accessed_at
    initial_modified = metadata.modified_at

    # Wait a moment to ensure timestamps can change
    await asyncio.sleep(0.01)

    # Perform an operation that updates accessed_at
    await dataset_backend.get_data()

    # Verify timestamps
    metadata = await dataset_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at > initial_accessed
    assert metadata.modified_at == initial_modified

    accessed_after_get = metadata.accessed_at

    # Wait a moment to ensure timestamps can change
    await asyncio.sleep(0.01)

    # Perform an operation that updates modified_at
    await dataset_backend.push_data({'new': 'item'})

    # Verify timestamps again
    metadata = await dataset_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.modified_at > initial_modified
    assert metadata.accessed_at > accessed_after_get

    # Verify metadata file is updated on disk
    with dataset_backend.path_to_metadata.open() as f:
        metadata_json = json.load(f)
        assert metadata_json['itemCount'] == 1


async def test_data_persistence_across_reopens() -> None:
    """Test that data persists correctly when reopening the same dataset."""
    storage_backend = FileSystemStorageBackend()

    # Create dataset and add data
    original_backend = await storage_backend.create_dataset_backend(name='persistence-test')

    test_data = {'test_item': 'test_value', 'id': 123}
    await original_backend.push_data(test_data)

    dataset_id = (await original_backend.get_metadata()).id

    # Reopen by ID and verify data persists
    reopened_backend = await storage_backend.create_dataset_backend(id=dataset_id)

    data = await reopened_backend.get_data()
    assert len(data.items) == 1
    assert data.items[0] == test_data

    await reopened_backend.drop()


@pytest.mark.parametrize(
    'item_content',
    [
        pytest.param(b'invalid json', id='invalid-json'),
        pytest.param(b'\xff', id='invalid-utf-8'),
    ],
)
async def test_get_data_and_iterate_items_skip_invalid_item_file(
    dataset_backend: FileSystemDatasetBackend, item_content: bytes, caplog: pytest.LogCaptureFixture
) -> None:
    """An item file that cannot be parsed is logged and skipped by `get_data` and `iterate_items`."""
    await dataset_backend.push_data({'id': 1})
    (dataset_backend.path_to_dataset / '000000002.json').write_bytes(item_content)

    assert (await dataset_backend.get_data()).items == [{'id': 1}]
    assert [item async for item in dataset_backend.iterate_items()] == [{'id': 1}]
    assert 'Corrupt JSON in' in caplog.text


async def test_get_data_and_iterate_items_skip_directories(dataset_backend: FileSystemDatasetBackend) -> None:
    """A directory named like an item file is skipped by `get_data` and `iterate_items`."""
    await dataset_backend.push_data({'id': 1})
    (dataset_backend.path_to_dataset / '000000002.json').mkdir()

    page = await dataset_backend.get_data()
    assert page.items == [{'id': 1}]
    assert page.total == 1
    assert [item async for item in dataset_backend.iterate_items()] == [{'id': 1}]


@pytest.mark.parametrize(
    'metadata_content',
    [
        pytest.param(b'invalid json', id='invalid-json'),
        pytest.param(b'\xff', id='invalid-utf-8'),
    ],
)
async def test_open_by_id_skips_dataset_with_invalid_metadata(
    configuration: Configuration, metadata_content: bytes
) -> None:
    """Opening a dataset by ID skips other dataset directories whose metadata file cannot be parsed."""
    storage_backend = FileSystemStorageBackend()
    backend = await storage_backend.create_dataset_backend(name='valid', configuration=configuration)
    broken_backend = await storage_backend.create_dataset_backend(name='broken', configuration=configuration)
    broken_backend.path_to_metadata.write_bytes(metadata_content)
    dataset_id = (await backend.get_metadata()).id

    reopened_backend = await storage_backend.create_dataset_backend(id=dataset_id, configuration=configuration)
    assert (await reopened_backend.get_metadata()).id == dataset_id

    with pytest.raises(ValueError, match='not found'):
        await storage_backend.create_dataset_backend(id='unknown', configuration=configuration)


async def test_open_by_id_skips_broken_dataset_directories(configuration: Configuration) -> None:
    """Opening by ID skips stray files, directories without metadata, and directories with invalid metadata."""
    storage_backend = FileSystemStorageBackend()
    backend = await storage_backend.create_dataset_backend(name='valid-dataset', configuration=configuration)
    dataset_id = (await backend.get_metadata()).id

    base_path = backend.path_to_dataset.parent
    (base_path / 'stray-file').write_text('not a dataset', encoding='utf-8')
    (base_path / 'no-metadata').mkdir()
    (base_path / 'invalid-json').mkdir()
    (base_path / 'invalid-json' / METADATA_FILENAME).write_text('{', encoding='utf-8')
    (base_path / 'invalid-schema').mkdir()
    (base_path / 'invalid-schema' / METADATA_FILENAME).write_text('{}', encoding='utf-8')

    reopened_backend = await storage_backend.create_dataset_backend(id=dataset_id, configuration=configuration)
    assert (await reopened_backend.get_metadata()).id == dataset_id

    with pytest.raises(ValueError, match='Dataset with ID "missing-id" not found'):
        await storage_backend.create_dataset_backend(id='missing-id', configuration=configuration)


@pytest.mark.parametrize(
    ('metadata_content', 'error_message'),
    [
        pytest.param('{', 'Expecting property name', id='invalid-json'),
        pytest.param('{}', 'Invalid metadata file for dataset "broken-dataset"', id='invalid-schema'),
    ],
)
async def test_open_by_name_raises_on_invalid_metadata(
    configuration: Configuration, metadata_content: str, error_message: str
) -> None:
    """Opening by name raises `ValueError` when the dataset metadata file is not valid JSON or has a wrong schema."""
    storage_backend = FileSystemStorageBackend()
    backend = await storage_backend.create_dataset_backend(name='broken-dataset', configuration=configuration)
    backend.path_to_metadata.write_text(metadata_content, encoding='utf-8')

    with pytest.raises(ValueError, match=error_message):
        await storage_backend.create_dataset_backend(name='broken-dataset', configuration=configuration)


async def test_unsupported_arguments_log_warning(
    dataset_backend: FileSystemDatasetBackend, caplog: pytest.LogCaptureFixture
) -> None:
    """`get_data` and `iterate_items` ignore the arguments the backend does not support and log a warning."""
    await dataset_backend.push_data({'a': 1, 'b': 2})

    page = await dataset_backend.get_data(clean=True, fields=['a'])
    items = [item async for item in dataset_backend.iterate_items(omit=['b'])]

    assert page.items == [{'a': 1, 'b': 2}]
    assert items == [{'a': 1, 'b': 2}]
    assert "The arguments ['clean', 'fields'] of get_data are not supported" in caplog.text
    assert "The arguments ['omit'] of iterate are not supported" in caplog.text


async def test_read_from_missing_directory(
    dataset_backend: FileSystemDatasetBackend, caplog: pytest.LogCaptureFixture
) -> None:
    """Reading a dataset whose directory was removed returns no items and logs a warning."""
    await dataset_backend.push_data({'a': 1})
    shutil.rmtree(dataset_backend.path_to_dataset)

    page = await dataset_backend.get_data()
    items = [item async for item in dataset_backend.iterate_items()]

    assert page.items == []
    assert page.total == 0
    assert items == []
    assert caplog.text.count('Dataset directory not found') == 2


async def test_read_skips_disappeared_item_file(
    dataset_backend: FileSystemDatasetBackend, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An item file that disappears after the directory listing is logged and omitted from the read items."""
    await dataset_backend.push_data({'a': 1})
    item_file = next(path for path in dataset_backend.path_to_dataset.glob('*.json') if path.name != METADATA_FILENAME)
    missing_file = dataset_backend.path_to_dataset / 'missing.json'
    monkeypatch.setattr(dataset_backend, '_get_sorted_data_files', AsyncMock(return_value=[missing_file, item_file]))

    page = await dataset_backend.get_data()
    items = [item async for item in dataset_backend.iterate_items()]

    assert page.items == [{'a': 1}]
    assert items == [{'a': 1}]
    assert caplog.text.count(f'File disappeared during iterate_items(): {missing_file}, skipping') == 2


async def test_read_skips_corrupt_item_file(
    dataset_backend: FileSystemDatasetBackend, caplog: pytest.LogCaptureFixture
) -> None:
    """An item file with invalid JSON is logged and omitted from the read items."""
    await dataset_backend.push_data([{'a': 1}, {'a': 2}])
    json_files = dataset_backend.path_to_dataset.glob('*.json')
    item_files = sorted(path for path in json_files if path.name != METADATA_FILENAME)
    item_files[0].write_text('{', encoding='utf-8')

    page = await dataset_backend.get_data()
    items = [item async for item in dataset_backend.iterate_items()]

    assert page.items == [{'a': 2}]
    assert items == [{'a': 2}]
    assert caplog.text.count(f'Corrupt JSON in {item_files[0]}, skipping') == 2
