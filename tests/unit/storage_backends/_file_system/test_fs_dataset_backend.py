from __future__ import annotations

import asyncio
import json
import threading
from pathlib import Path
from typing import TYPE_CHECKING
from unittest.mock import Mock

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
    await dataset_backend.push_data([item])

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


@pytest.mark.parametrize(
    ('content', 'warning'),
    [
        pytest.param(b'{corrupt', 'Corrupt JSON in', id='invalid JSON'),
        pytest.param(b'{"text": "\xff"}', 'Corrupt JSON in', id='invalid UTF-8'),
        pytest.param(b'"not a dict"', 'is not a dict, skipping', id='not a dict'),
        pytest.param(None, 'File disappeared during get_data()', id='missing file'),
    ],
)
async def test_get_data_skips_unreadable_file(
    dataset_backend: FileSystemDatasetBackend,
    caplog: pytest.LogCaptureFixture,
    content: bytes | None,
    warning: str,
) -> None:
    """An item file that can't be read is left out of the page with a warning, and `count` and `total` count it."""
    await dataset_backend.push_data([{'id': 1}, {'id': 2}, {'id': 3}])
    item_file = dataset_backend.path_to_dataset / '000000002.json'
    if content is None:
        item_file.unlink()
    else:
        item_file.write_bytes(content)

    page = await dataset_backend.get_data()

    assert page.items == [{'id': 1}, {'id': 3}]
    assert page.count == 3
    assert page.total == 3
    assert warning in caplog.text


async def test_drop_removes_files_from_disk(dataset_backend: FileSystemDatasetBackend) -> None:
    """Test that dropping a dataset removes the entire dataset directory from disk."""
    await dataset_backend.push_data([{'test': 'data'}])

    assert dataset_backend.path_to_dataset.exists()

    # Drop the dataset
    await dataset_backend.drop()

    assert not dataset_backend.path_to_dataset.exists()


async def test_push_after_drop_starts_from_one(
    dataset_backend: FileSystemDatasetBackend, caplog: pytest.LogCaptureFixture
) -> None:
    """Items pushed after a drop are numbered from 1, so `total` counts only them."""
    await dataset_backend.push_data([{'id': 1}, {'id': 2}, {'id': 3}])
    await dataset_backend.drop()

    await dataset_backend.push_data([{'id': 4}])
    page = await dataset_backend.get_data()

    assert (dataset_backend.path_to_dataset / '000000001.json').exists()
    assert page.total == 1
    assert 'File disappeared' not in caplog.text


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
    await dataset_backend.push_data([{'new': 'item'}])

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
    await original_backend.push_data([test_data])

    dataset_id = (await original_backend.get_metadata()).id

    # Reopen by ID and verify data persists
    reopened_backend = await storage_backend.create_dataset_backend(id=dataset_id)

    data = await reopened_backend.get_data()
    assert len(data.items) == 1
    assert data.items[0] == test_data

    await reopened_backend.drop()


async def test_open_counts_files_without_metadata(configuration: Configuration) -> None:
    """Item files in a dataset directory without a metadata file are read, and a push appends after them."""
    dataset_dir = Path(configuration.storage_dir) / 'datasets' / 'from-js'
    dataset_dir.mkdir(parents=True)
    for item_id in range(1, 4):
        (dataset_dir / f'00000000{item_id}.json').write_text(json.dumps({'id': item_id}))

    backend = await FileSystemStorageBackend().create_dataset_backend(name='from-js', configuration=configuration)

    assert (await backend.get_data()).items == [{'id': 1}, {'id': 2}, {'id': 3}]

    await backend.push_data([{'id': 4}])

    assert (await backend.get_data()).items == [{'id': 1}, {'id': 2}, {'id': 3}, {'id': 4}]


async def test_get_data_ignores_uncounted_file(dataset_backend: FileSystemDatasetBackend) -> None:
    """A page is read by the item numbers up to the item count, so an item file beyond the count isn't on it."""
    await dataset_backend.push_data([{'id': 1}, {'id': 2}])
    (dataset_backend.path_to_dataset / '000000003.json').write_text('{"id": 3}')

    page = await dataset_backend.get_data(desc=True)

    assert page.items == [{'id': 2}, {'id': 1}]
    assert page.total == 2


async def test_drop_waits_for_page_read(
    dataset_backend: FileSystemDatasetBackend,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A drop during a page read waits for the read, so the read doesn't write the dropped dataset's metadata again."""
    await dataset_backend.push_data([{'id': 1}])
    reading = threading.Event()
    proceed = threading.Event()
    read_items = dataset_backend._read_items

    def read_items_after_drop_started(files: list[Path]) -> list:
        reading.set()
        proceed.wait(timeout=5)
        return read_items(files)

    monkeypatch.setattr(dataset_backend, '_read_items', Mock(side_effect=read_items_after_drop_started))

    read_task = asyncio.create_task(dataset_backend.get_data())
    await asyncio.to_thread(reading.wait, 5)
    drop_task = asyncio.create_task(dataset_backend.drop())
    await asyncio.sleep(0.1)
    proceed.set()
    page = await read_task
    await drop_task

    assert page.items == [{'id': 1}]
    assert not dataset_backend.path_to_dataset.exists()
