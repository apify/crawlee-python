from __future__ import annotations

import asyncio
import json
import shutil
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING
from unittest.mock import DEFAULT, AsyncMock, Mock, patch

import pytest

from crawlee._consts import METADATA_FILENAME
from crawlee._utils.file import atomic_write
from crawlee.configuration import Configuration
from crawlee.storage_backends import FileSystemStorageBackend
from crawlee.storage_backends._file_system import _key_value_store_backend
from crawlee.storage_backends.models import KeyValueStoreMetadata, KeyValueStoreRecordMetadata

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from crawlee.storage_backends._file_system import FileSystemKeyValueStoreBackend

_BACKEND_MODULE = 'crawlee.storage_backends._file_system._key_value_store_backend'


@pytest.fixture
def configuration(tmp_path: Path) -> Configuration:
    return Configuration(
        storage_dir=str(tmp_path),
    )


@pytest.fixture
async def kvs_backend(configuration: Configuration) -> AsyncGenerator[FileSystemKeyValueStoreBackend, None]:
    """A fixture for a file system key-value store backend."""
    backend = await FileSystemStorageBackend().create_kvs_backend(name='test-kvs', configuration=configuration)
    yield backend
    await backend.drop()


async def test_file_and_directory_creation(configuration: Configuration) -> None:
    """Test that file system KVS creates proper files and directories."""
    backend = await FileSystemStorageBackend().create_kvs_backend(name='new-kvs', configuration=configuration)

    # Verify files were created
    assert backend.path_to_kvs.exists()
    assert backend.path_to_metadata.exists()

    # Verify metadata file structure
    with backend.path_to_metadata.open() as f:
        metadata = json.load(f)
        assert metadata['id'] == (await backend.get_metadata()).id
        assert metadata['name'] == 'new-kvs'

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
        await storage_backend.create_kvs_backend(alias=invalid_value, configuration=configuration)

    with pytest.raises(ValueError, match='Invalid storage name or alias'):
        await storage_backend.create_kvs_backend(name=invalid_value, configuration=configuration)

    # Nothing should have been written outside the configured storage directory.
    assert not (tmp_path / 'outside').exists()


async def test_value_file_creation_and_content(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """Test that values are properly persisted to files with correct content and metadata."""
    test_key = 'test-key'
    test_value = b'Hello, world!'
    await kvs_backend.set_value(key=test_key, value=test_value, content_type='text/plain; charset=utf-8')

    # Check if the files were created
    key_path = kvs_backend.path_to_kvs / test_key
    key_metadata_path = kvs_backend.path_to_kvs / f'{test_key}.{METADATA_FILENAME}'
    assert key_path.exists()
    assert key_metadata_path.exists()

    # Check file content
    content = key_path.read_bytes()
    assert content == test_value

    # Check record metadata file
    with key_metadata_path.open() as f:
        metadata = json.load(f)
        assert metadata['key'] == test_key
        assert metadata['contentType'] == 'text/plain; charset=utf-8'
        assert metadata['size'] == len(test_value)


async def test_binary_data_persistence(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """Test that binary data is stored correctly without corruption."""
    test_key = 'test-binary'
    test_value = b'\x00\x01\x02\x03\x04'
    await kvs_backend.set_value(key=test_key, value=test_value, content_type='application/octet-stream')

    # Verify binary file exists
    key_path = kvs_backend.path_to_kvs / test_key
    assert key_path.exists()

    # Verify binary content is preserved
    content = key_path.read_bytes()
    assert content == test_value

    # Verify retrieval works correctly
    record = await kvs_backend.get_value(key=test_key)
    assert record is not None
    assert record.value == test_value
    assert record.content_type == 'application/octet-stream'


@pytest.mark.parametrize(
    'key',
    [
        pytest.param(METADATA_FILENAME, id='store-metadata'),
        pytest.param(METADATA_FILENAME.upper(), id='store-metadata-upper-case'),
        pytest.param(f'a.{METADATA_FILENAME}', id='record-metadata'),
        pytest.param(f'a.{METADATA_FILENAME.upper()}', id='record-metadata-upper-case'),
    ],
)
async def test_key_named_like_metadata_file(kvs_backend: FileSystemKeyValueStoreBackend, key: str) -> None:
    """A key named like a metadata file, in any letter case, leaves the store and record metadata intact."""
    await kvs_backend.set_value(key='a', value=b'value of a', content_type='text/plain')
    await kvs_backend.set_value(key=key, value=b'record value', content_type='text/plain')

    record_a = await kvs_backend.get_value(key='a')
    assert record_a is not None
    assert record_a.value == b'value of a'
    record = await kvs_backend.get_value(key=key)
    assert record is not None
    assert record.value == b'record value'
    KeyValueStoreMetadata.model_validate_json(kvs_backend.path_to_metadata.read_text())
    page = await kvs_backend.list_keys()
    assert sorted(item.key for item in page.items) == sorted(['a', key])

    # A case-insensitive file system maps names that differ only in letter case to one file.
    file_names = [path.name.lower() for path in kvs_backend.path_to_kvs.iterdir()]
    assert len(set(file_names)) == len(file_names)


async def test_file_deletion_on_value_delete(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """Test that deleting a value removes its files from disk."""
    test_key = 'test-delete'
    test_value = b'Delete me'

    # Set a value
    await kvs_backend.set_value(key=test_key, value=test_value, content_type='text/plain')

    # Verify files exist
    key_path = kvs_backend.path_to_kvs / test_key
    metadata_path = kvs_backend.path_to_kvs / f'{test_key}.{METADATA_FILENAME}'
    assert key_path.exists()
    assert metadata_path.exists()

    # Delete the value
    await kvs_backend.delete_value(key=test_key)

    # Verify files were deleted
    assert not key_path.exists()
    assert not metadata_path.exists()


async def test_drop_removes_directory(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """Test that drop removes the entire store directory from disk."""
    await kvs_backend.set_value(key='test', value=b'test-value', content_type='text/plain')

    assert kvs_backend.path_to_kvs.exists()

    # Drop the store
    await kvs_backend.drop()

    assert not kvs_backend.path_to_kvs.exists()


async def test_write_after_drop_writes_metadata(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """A write right after `drop()` creates the metadata file again."""
    await kvs_backend.set_value(key='first', value=b'first-value', content_type='text/plain')
    await kvs_backend.drop()

    await kvs_backend.set_value(key='second', value=b'second-value', content_type='text/plain')

    assert kvs_backend.path_to_metadata.exists()


async def test_metadata_file_updates(
    kvs_backend: FileSystemKeyValueStoreBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read writes `accessed_at` to the metadata file at most every 5 s, and a write both times at most every 5 s."""
    metadata = await kvs_backend.get_metadata()
    initial_created = metadata.created_at
    initial_modified = metadata.modified_at

    clock = Mock()
    monkeypatch.setattr(_key_value_store_backend, 'datetime', clock)
    write_spy = AsyncMock(wraps=atomic_write)
    monkeypatch.setattr(_key_value_store_backend, 'atomic_write', write_spy)

    read_time = metadata.accessed_at + timedelta(seconds=1)
    clock.now.return_value = read_time
    await kvs_backend.get_value(key='nonexistent')

    write_spy.reset_mock()
    clock.now.return_value = read_time + timedelta(seconds=4)
    await kvs_backend.get_value(key='nonexistent')
    write_spy.assert_not_awaited()

    metadata = await kvs_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at == read_time
    assert metadata.modified_at == initial_modified

    write_time = read_time + timedelta(seconds=4)
    clock.now.return_value = write_time
    await kvs_backend.set_value(key='test', value=b'test-value', content_type='text/plain')

    write_spy.reset_mock()
    clock.now.return_value = write_time + timedelta(seconds=1)
    await kvs_backend.set_value(key='test', value=b'new-value', content_type='text/plain')
    written_paths = [write_call.args[0] for write_call in write_spy.await_args_list]
    assert kvs_backend.path_to_metadata not in written_paths

    metadata = await kvs_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at == write_time
    assert metadata.modified_at == write_time


async def test_read_after_failed_write_writes_metadata(
    kvs_backend: FileSystemKeyValueStoreBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read right after a failed metadata file write writes the file with the timestamps of both."""
    metadata = await kvs_backend.get_metadata()

    clock = Mock()
    monkeypatch.setattr(_key_value_store_backend, 'datetime', clock)

    def fail_metadata_write(path: Path, _data: str | bytes) -> object:
        if path == kvs_backend.path_to_metadata:
            raise OSError('No space left on device')
        return DEFAULT

    write_spy = AsyncMock(wraps=atomic_write, side_effect=fail_metadata_write)
    monkeypatch.setattr(_key_value_store_backend, 'atomic_write', write_spy)

    write_time = metadata.accessed_at + timedelta(seconds=1)
    clock.now.return_value = write_time
    with pytest.raises(OSError, match='No space left on device'):
        await kvs_backend.set_value(key='test', value=b'test-value', content_type='text/plain')

    write_spy.side_effect = None
    read_time = write_time + timedelta(seconds=1)
    clock.now.return_value = read_time
    await kvs_backend.get_value(key='test')

    metadata = KeyValueStoreMetadata.model_validate_json(kvs_backend.path_to_metadata.read_text())
    assert metadata.accessed_at == read_time
    assert metadata.modified_at == write_time


async def test_data_persistence_across_reopens(configuration: Configuration) -> None:
    """Test that data persists correctly when reopening the same KVS."""
    storage_backend = FileSystemStorageBackend()

    # Create KVS and add data
    original_backend = await storage_backend.create_kvs_backend(name='persistence-test', configuration=configuration)

    test_key = 'persistent-key'
    test_value = b'persistent-value'
    await original_backend.set_value(key=test_key, value=test_value, content_type='text/plain')

    kvs_id = (await original_backend.get_metadata()).id

    # Reopen by ID and verify data persists
    reopened_backend = await storage_backend.create_kvs_backend(
        id=kvs_id,
    )

    record = await reopened_backend.get_value(key=test_key)
    assert record is not None
    assert record.value == test_value

    await reopened_backend.drop()


async def test_list_keys_uses_metadata_key(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """Record metadata supplies the logical key, and cursor pages visit each record once."""
    await kvs_backend.set_value(key='INPUT.json', value=b'{"record": "input"}', content_type='application/json')
    await kvs_backend.set_value(key='INPUT-1', value=b'another record', content_type='text/plain')
    metadata_path = kvs_backend.path_to_kvs / f'INPUT.json.{METADATA_FILENAME}'
    metadata = json.loads(metadata_path.read_text(encoding='utf-8'))
    metadata['key'] = 'INPUT'
    metadata_path.write_text(json.dumps(metadata), encoding='utf-8')

    first_page = await kvs_backend.list_keys(limit=1)
    assert first_page.next_exclusive_start_key is not None
    second_page = await kvs_backend.list_keys(exclusive_start_key=first_page.next_exclusive_start_key, limit=1)

    assert sorted(item.key for item in [*first_page.items, *second_page.items]) == ['INPUT', 'INPUT-1']
    assert second_page.next_exclusive_start_key is None


@pytest.mark.parametrize(
    'metadata_content',
    [
        pytest.param(b'invalid json', id='invalid-json'),
        pytest.param(b'{}', id='invalid-schema'),
        pytest.param(b'\xff', id='invalid-utf-8'),
    ],
)
async def test_list_keys_skips_invalid_metadata(
    kvs_backend: FileSystemKeyValueStoreBackend, metadata_content: bytes, caplog: pytest.LogCaptureFixture
) -> None:
    """Invalid record metadata is logged and omitted from the listing."""
    metadata_path = kvs_backend.path_to_kvs / f'invalid.{METADATA_FILENAME}'
    metadata_path.write_bytes(metadata_content)
    await kvs_backend.set_value(key='valid', value=b'record', content_type='text/plain')

    page = await kvs_backend.list_keys()
    assert [item.key for item in page.items] == ['valid']
    assert 'for key "invalid", skipping it.' in caplog.text


async def test_list_keys_skips_metadata_directory(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """A directory named like a record metadata file is omitted from the listing."""
    (kvs_backend.path_to_kvs / f'invalid.{METADATA_FILENAME}').mkdir()
    await kvs_backend.set_value(key='valid', value=b'record', content_type='text/plain')

    assert [item.key for item in (await kvs_backend.list_keys()).items] == ['valid']


@pytest.mark.parametrize(
    'metadata_content',
    [
        pytest.param(b'invalid json', id='invalid-json'),
        pytest.param(b'\xff', id='invalid-utf-8'),
    ],
)
async def test_get_value_returns_none_for_invalid_metadata(
    kvs_backend: FileSystemKeyValueStoreBackend, metadata_content: bytes, caplog: pytest.LogCaptureFixture
) -> None:
    """A record whose metadata file cannot be parsed is logged and reported as missing."""
    await kvs_backend.set_value(key='key', value=b'record', content_type='text/plain')
    (kvs_backend.path_to_kvs / f'key.{METADATA_FILENAME}').write_bytes(metadata_content)

    assert await kvs_backend.get_value(key='key') is None
    assert 'Invalid metadata file for key "key"' in caplog.text


@pytest.mark.parametrize(
    'metadata_content',
    [
        pytest.param(b'invalid json', id='invalid-json'),
        pytest.param(b'\xff', id='invalid-utf-8'),
    ],
)
async def test_open_by_id_skips_store_with_invalid_metadata(
    configuration: Configuration, metadata_content: bytes
) -> None:
    """Opening a KVS by ID skips other store directories whose metadata file cannot be parsed."""
    storage_backend = FileSystemStorageBackend()
    backend = await storage_backend.create_kvs_backend(name='valid', configuration=configuration)
    broken_backend = await storage_backend.create_kvs_backend(name='broken', configuration=configuration)
    broken_backend.path_to_metadata.write_bytes(metadata_content)
    kvs_id = (await backend.get_metadata()).id

    reopened_backend = await storage_backend.create_kvs_backend(id=kvs_id, configuration=configuration)
    assert (await reopened_backend.get_metadata()).id == kvs_id

    with pytest.raises(ValueError, match='not found'):
        await storage_backend.create_kvs_backend(id='unknown', configuration=configuration)


async def test_open_by_id_skips_broken_store_directories(configuration: Configuration) -> None:
    """Opening by ID skips stray files, directories without metadata, and directories with invalid metadata."""
    storage_backend = FileSystemStorageBackend()
    backend = await storage_backend.create_kvs_backend(name='valid-kvs', configuration=configuration)
    kvs_id = (await backend.get_metadata()).id

    base_path = backend.path_to_kvs.parent
    (base_path / 'stray-file').write_text('not a store', encoding='utf-8')
    (base_path / 'no-metadata').mkdir()
    (base_path / 'invalid-json').mkdir()
    (base_path / 'invalid-json' / METADATA_FILENAME).write_text('{', encoding='utf-8')
    (base_path / 'invalid-schema').mkdir()
    (base_path / 'invalid-schema' / METADATA_FILENAME).write_text('{}', encoding='utf-8')

    reopened_backend = await storage_backend.create_kvs_backend(id=kvs_id, configuration=configuration)
    assert (await reopened_backend.get_metadata()).id == kvs_id

    with pytest.raises(ValueError, match='Key-value store with ID "missing-id" not found'):
        await storage_backend.create_kvs_backend(id='missing-id', configuration=configuration)


@pytest.mark.parametrize(
    ('metadata_content', 'error_message'),
    [
        pytest.param('{', 'Expecting property name', id='invalid-json'),
        pytest.param('{}', 'Invalid metadata file for key-value store "broken-kvs"', id='invalid-schema'),
    ],
)
async def test_open_by_name_raises_on_invalid_metadata(
    configuration: Configuration, metadata_content: str, error_message: str
) -> None:
    """Opening by name raises `ValueError` when the store metadata file is not valid JSON or has a wrong schema."""
    storage_backend = FileSystemStorageBackend()
    backend = await storage_backend.create_kvs_backend(name='broken-kvs', configuration=configuration)
    backend.path_to_metadata.write_text(metadata_content, encoding='utf-8')

    with pytest.raises(ValueError, match=error_message):
        await storage_backend.create_kvs_backend(name='broken-kvs', configuration=configuration)


async def test_get_value_returns_none_without_record_metadata(
    kvs_backend: FileSystemKeyValueStoreBackend, caplog: pytest.LogCaptureFixture
) -> None:
    """A value file without its record metadata file is read as a missing record and logged."""
    await kvs_backend.set_value(key='key', value=b'value', content_type='text/plain')
    (kvs_backend.path_to_kvs / f'key.{METADATA_FILENAME}').unlink()

    assert await kvs_backend.get_value(key='key') is None
    assert 'Found value file for key "key" but no metadata file.' in caplog.text


@pytest.mark.parametrize(
    ('metadata_content', 'expected_warning'),
    [
        pytest.param('{', 'Invalid metadata file for key "key"', id='invalid-json'),
        pytest.param('{}', 'Invalid metadata schema for key "key"', id='invalid-schema'),
    ],
)
async def test_get_value_returns_none_on_invalid_record_metadata(
    kvs_backend: FileSystemKeyValueStoreBackend,
    caplog: pytest.LogCaptureFixture,
    metadata_content: str,
    expected_warning: str,
) -> None:
    """A record whose metadata file is not valid JSON or has a wrong schema is read as missing and logged."""
    await kvs_backend.set_value(key='key', value=b'value', content_type='text/plain')
    (kvs_backend.path_to_kvs / f'key.{METADATA_FILENAME}').write_text(metadata_content, encoding='utf-8')

    assert await kvs_backend.get_value(key='key') is None
    assert expected_warning in caplog.text


async def test_get_value_returns_none_when_metadata_file_disappears(
    kvs_backend: FileSystemKeyValueStoreBackend, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A record metadata file that disappears before it is read is read as a missing record and logged."""
    await kvs_backend.set_value(key='key', value=b'value', content_type='text/plain')

    with monkeypatch.context() as m:
        m.setattr(Path, 'read_text', Mock(side_effect=FileNotFoundError))
        record = await kvs_backend.get_value(key='key')

    assert record is None
    assert 'Metadata file disappeared for key "key", aborting get_value' in caplog.text


async def test_get_value_returns_none_when_value_file_disappears(
    kvs_backend: FileSystemKeyValueStoreBackend, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A value file that disappears after its metadata is read is read as a missing record and logged."""
    await kvs_backend.set_value(key='key', value=b'value', content_type='text/plain')

    with monkeypatch.context() as m:
        m.setattr(Path, 'read_bytes', Mock(side_effect=FileNotFoundError))
        record = await kvs_backend.get_value(key='key')

    assert record is None
    assert 'Value file disappeared for key "key"' in caplog.text


async def test_delete_value_without_record_metadata(
    kvs_backend: FileSystemKeyValueStoreBackend, caplog: pytest.LogCaptureFixture
) -> None:
    """Deleting a value file without its record metadata file removes the value and logs a warning."""
    await kvs_backend.set_value(key='key', value=b'value', content_type='text/plain')
    (kvs_backend.path_to_kvs / f'key.{METADATA_FILENAME}').unlink()

    await kvs_backend.delete_value(key='key')

    assert not (kvs_backend.path_to_kvs / 'key').exists()
    assert 'Found value file for key "key" but no metadata file when trying to delete it.' in caplog.text


async def test_list_keys_on_missing_directory(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """Listing keys of a store whose directory was removed returns nothing and does not recreate the directory."""
    await kvs_backend.set_value(key='key', value=b'value', content_type='text/plain')
    shutil.rmtree(kvs_backend.path_to_kvs)

    assert (await kvs_backend.list_keys()).items == []
    assert not kvs_backend.path_to_kvs.exists()


async def test_list_keys_skips_disappeared_metadata(
    kvs_backend: FileSystemKeyValueStoreBackend, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A record metadata file that disappears after the directory listing is logged and omitted from the listing."""
    await kvs_backend.set_value(key='key', value=b'value', content_type='text/plain')

    with monkeypatch.context() as m:
        m.setattr(Path, 'read_text', Mock(side_effect=FileNotFoundError))
        keys = [item.key for item in (await kvs_backend.list_keys()).items]

    assert keys == []
    assert 'Metadata file disappeared for key "key", skipping it.' in caplog.text


async def test_get_public_url_returns_file_uri(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """The public URL is the `file://` URI of the record file, whose name is the encoded key."""
    url = await kvs_backend.get_public_url(key='dir/key')

    assert url.startswith('file://')
    assert url.endswith('/dir%252Fkey')


async def test_snake_case_files_from_v1_are_still_read(configuration: Configuration) -> None:
    """Store and record metadata files with snake_case keys, as Crawlee v1 wrote them, still load."""
    storage_backend = FileSystemStorageBackend()
    backend = await storage_backend.create_kvs_backend(name='snake-case-kvs', configuration=configuration)
    await backend.set_value(key='key', value=b'value', content_type='text/plain; charset=utf-8')
    kvs_id = (await backend.get_metadata()).id

    # Rewrite every metadata file the way v1 serialized it, without aliases.
    for path in backend.path_to_kvs.glob(f'*{METADATA_FILENAME}'):
        model = KeyValueStoreMetadata if path == backend.path_to_metadata else KeyValueStoreRecordMetadata
        snake_case_data = model.model_validate_json(path.read_text()).model_dump(mode='json', by_alias=False)
        path.write_text(json.dumps(snake_case_data))

    reopened_backend = await storage_backend.create_kvs_backend(id=kvs_id, configuration=configuration)
    assert (await reopened_backend.get_metadata()).id == kvs_id

    record = await reopened_backend.get_value(key='key')
    assert record is not None
    assert record.value == b'value'
    assert record.content_type == 'text/plain; charset=utf-8'
    assert [item.key for item in (await reopened_backend.list_keys()).items] == ['key']

    await reopened_backend.drop()


async def test_list_keys_pages_follow_key_order(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """The pages follow the order of the keys, which differs from the order of their encoded file names."""
    for key in ['ab', 'a{', 'a b']:
        await kvs_backend.set_value(key=key, value=b'value', content_type='text/plain')

    listed_keys = list[str]()
    exclusive_start_key = None
    while True:
        page = await kvs_backend.list_keys(exclusive_start_key=exclusive_start_key, limit=1)
        listed_keys.extend(item.key for item in page.items)
        if page.next_exclusive_start_key is None:
            break
        exclusive_start_key = page.next_exclusive_start_key

    assert listed_keys == ['a b', 'ab', 'a{']


@pytest.mark.parametrize(
    'metadata_content',
    [
        pytest.param('{not json', id='invalid-json'),
        pytest.param('{}', id='invalid-schema'),
    ],
)
async def test_list_keys_skips_record_with_invalid_metadata(
    kvs_backend: FileSystemKeyValueStoreBackend, metadata_content: str
) -> None:
    """A record whose metadata file doesn't hold valid record metadata is left out of the listing."""
    await kvs_backend.set_value(key='broken', value=b'value', content_type='text/plain')
    await kvs_backend.set_value(key='valid', value=b'value', content_type='text/plain')
    broken_metadata_path = kvs_backend.path_to_kvs / f'broken.{METADATA_FILENAME}'
    broken_metadata_path.write_text(metadata_content, encoding='utf-8')

    page = await kvs_backend.list_keys()

    assert [item.key for item in page.items] == ['valid']
    assert page.count == 1
    assert page.next_exclusive_start_key is None


async def test_list_keys_continues_without_reading_directory_again(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """A listing that continues from the last page reads the directory once and still sees the backend's own writes."""
    for key in ['a', 'b', 'c']:
        await kvs_backend.set_value(key=key, value=b'value', content_type='text/plain')

    with patch.object(kvs_backend, '_read_sorted_keys', wraps=kvs_backend._read_sorted_keys) as read_sorted_keys:
        first_page = await kvs_backend.list_keys(limit=1)
        await kvs_backend.set_value(key='d', value=b'value', content_type='text/plain')
        await kvs_backend.delete_value(key='b')
        second_page = await kvs_backend.list_keys(exclusive_start_key=first_page.next_exclusive_start_key, limit=2)

    assert [item.key for item in first_page.items] == ['a']
    assert [item.key for item in second_page.items] == ['c', 'd']
    assert second_page.next_exclusive_start_key is None
    assert read_sorted_keys.call_count == 1


@pytest.mark.parametrize(
    'exclusive_start_key',
    [
        pytest.param(None, id='from-the-first-key'),
        pytest.param('0', id='from-a-key-other-than-the-last-cursor'),
    ],
)
async def test_list_keys_sees_files_written_outside_the_backend(
    kvs_backend: FileSystemKeyValueStoreBackend, exclusive_start_key: str | None
) -> None:
    """A new listing reads the directory again, so it sees a record written there by something else."""
    for key in ['a', 'c']:
        await kvs_backend.set_value(key=key, value=b'value', content_type='text/plain')
    # A listing abandoned before its last page keeps the keys it read.
    await kvs_backend.list_keys(limit=1)

    (kvs_backend.path_to_kvs / 'b').write_bytes(b'value')
    metadata = KeyValueStoreRecordMetadata(key='b', content_type='text/plain', size=5)
    (kvs_backend.path_to_kvs / f'b.{METADATA_FILENAME}').write_text(metadata.model_dump_json(by_alias=True))

    page = await kvs_backend.list_keys(exclusive_start_key=exclusive_start_key)

    assert [item.key for item in page.items] == ['a', 'b', 'c']


async def test_purge_empties_the_listing(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """A listing that continues after a purge lists no keys and has no next page."""
    for key in ['a', 'b', 'c']:
        await kvs_backend.set_value(key=key, value=b'value', content_type='text/plain')
    first_page = await kvs_backend.list_keys(limit=1)

    await kvs_backend.purge()

    page = await kvs_backend.list_keys(exclusive_start_key=first_page.next_exclusive_start_key, limit=1)
    assert page.items == []
    assert page.next_exclusive_start_key is None


async def test_list_keys_sees_record_of_cancelled_write(
    kvs_backend: FileSystemKeyValueStoreBackend,
) -> None:
    """A listing that continues after a cancelled `set_value` lists the record its thread still wrote."""
    for key in ['a', 'b']:
        await kvs_backend.set_value(key=key, value=b'value', content_type='text/plain')
    first_page = await kvs_backend.list_keys(limit=1)

    with (
        patch(f'{_BACKEND_MODULE}.atomic_write', AsyncMock(side_effect=asyncio.CancelledError)),
        pytest.raises(asyncio.CancelledError),
    ):
        await kvs_backend.set_value(key='c', value=b'value', content_type='text/plain')
    (kvs_backend.path_to_kvs / 'c').write_bytes(b'value')
    metadata = KeyValueStoreRecordMetadata(key='c', content_type='text/plain', size=5)
    (kvs_backend.path_to_kvs / f'c.{METADATA_FILENAME}').write_text(metadata.model_dump_json(by_alias=True))

    page = await kvs_backend.list_keys(exclusive_start_key=first_page.next_exclusive_start_key)

    assert [item.key for item in page.items] == ['b', 'c']


async def test_list_keys_skips_record_of_cancelled_delete(
    kvs_backend: FileSystemKeyValueStoreBackend,
) -> None:
    """A listing that continues after a cancelled `delete_value` leaves out the record its thread still deleted."""
    for key in ['a', 'b', 'c']:
        await kvs_backend.set_value(key=key, value=b'value', content_type='text/plain')
    first_page = await kvs_backend.list_keys(limit=1)

    with (
        patch('asyncio.to_thread', AsyncMock(side_effect=asyncio.CancelledError)),
        pytest.raises(asyncio.CancelledError),
    ):
        await kvs_backend.delete_value(key='b')
    (kvs_backend.path_to_kvs / 'b').unlink()
    (kvs_backend.path_to_kvs / f'b.{METADATA_FILENAME}').unlink()

    page = await kvs_backend.list_keys(exclusive_start_key=first_page.next_exclusive_start_key, limit=1)

    assert [item.key for item in page.items] == ['c']
    assert page.next_exclusive_start_key is None


async def test_list_keys_waiting_for_drop_lists_no_keys(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """A listing that waits for a concurrent `drop` to finish lists no keys."""
    await kvs_backend.set_value(key='key', value=b'value', content_type='text/plain')

    async with kvs_backend._lock:
        drop_task = asyncio.create_task(kvs_backend.drop())
        list_keys_task = asyncio.create_task(kvs_backend.list_keys())
        await asyncio.sleep(0)

    await drop_task
    page = await list_keys_task

    assert page.items == []


async def test_list_keys_without_directory_returns_empty_page(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """A listing of a store without a directory returns an empty last page with the `limit` and start key it got."""
    await kvs_backend.drop()

    page = await kvs_backend.list_keys(exclusive_start_key='key', limit=10)

    assert page.items == []
    assert page.count == 0
    assert page.limit == 10
    assert page.exclusive_start_key == 'key'
    assert page.next_exclusive_start_key is None


async def test_get_values_reads_records_in_one_pass(kvs_backend: FileSystemKeyValueStoreBackend) -> None:
    """`get_values` reads the records of the keys that have one, and updates the store metadata once."""
    await kvs_backend.set_value(key='first', value=b'a', content_type='text/plain')
    await kvs_backend.set_value(key='second', value=b'b', content_type='application/octet-stream')

    with patch.object(kvs_backend, '_update_metadata', wraps=kvs_backend._update_metadata) as update_metadata:
        records = await kvs_backend.get_values(keys=['second', 'nonexistent', 'first'])

    assert {key: (record.value, record.content_type) for key, record in records.items()} == {
        'second': (b'b', 'application/octet-stream'),
        'first': (b'a', 'text/plain'),
    }
    assert update_metadata.call_count == 1
