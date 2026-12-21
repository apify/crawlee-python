from __future__ import annotations

import json
import logging
from datetime import timedelta
from typing import TYPE_CHECKING
from unittest.mock import DEFAULT, AsyncMock, Mock, patch

import pytest

from crawlee import CrawlingRequest, Request, service_locator
from crawlee._consts import METADATA_FILENAME
from crawlee._utils.file import atomic_write
from crawlee.configuration import Configuration
from crawlee.storage_backends import FileSystemStorageBackend, MemoryStorageBackend
from crawlee.storage_backends._file_system import _request_queue_backend
from crawlee.storage_backends.models import RequestQueueMetadata
from crawlee.storages import KeyValueStore

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from pathlib import Path

    from crawlee.storage_backends._file_system import FileSystemRequestQueueBackend


@pytest.fixture
def configuration(tmp_path: Path) -> Configuration:
    return Configuration(
        storage_dir=str(tmp_path),
    )


@pytest.fixture
async def rq_backend() -> AsyncGenerator[FileSystemRequestQueueBackend, None]:
    """A fixture for a file system request queue backend."""
    backend = await FileSystemStorageBackend().create_rq_backend(
        name='test-request-queue',
    )
    yield backend
    await backend.drop()


async def test_file_and_directory_creation() -> None:
    """Test that file system RQ creates proper files and directories."""
    backend = await FileSystemStorageBackend().create_rq_backend(name='new-request-queue')

    # Verify files were created
    assert backend.path_to_rq.exists()
    assert backend.path_to_metadata.exists()

    # Verify metadata file structure
    with backend.path_to_metadata.open() as f:
        metadata = json.load(f)
        assert metadata['id'] == (await backend.get_metadata()).id
        assert metadata['name'] == 'new-request-queue'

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
        await storage_backend.create_rq_backend(alias=invalid_value, configuration=configuration)

    with pytest.raises(ValueError, match='Invalid storage name or alias'):
        await storage_backend.create_rq_backend(name=invalid_value, configuration=configuration)

    # Nothing should have been written outside the configured storage directory.
    assert not (tmp_path / 'outside').exists()


async def test_request_file_persistence(rq_backend: FileSystemRequestQueueBackend) -> None:
    """Test that requests are properly persisted to files."""
    requests = [
        Request.from_url('https://example.com/1'),
        Request.from_url('https://example.com/2'),
        Request.from_url('https://example.com/3'),
    ]

    await rq_backend.add_batch_of_requests(requests)

    # Verify request files are created
    request_files = list(rq_backend.path_to_rq.glob('*.json'))
    # Should have 3 request files + 1 metadata file
    assert len(request_files) == 4
    assert rq_backend.path_to_metadata in request_files

    # Verify actual request file content
    data_files = [f for f in request_files if f != rq_backend.path_to_metadata]
    assert len(data_files) == 3

    for req_file in data_files:
        with req_file.open() as f:
            request_data = json.load(f)
            assert 'url' in request_data
            assert request_data['url'].startswith('https://example.com/')
            assert 'uniqueKey' in request_data


async def test_opening_rq_does_not_have_side_effect_on_service_locator(configuration: Configuration) -> None:
    """Opening request queue backend should cause setting storage backend in the global service locator."""
    await FileSystemStorageBackend().create_rq_backend(name='test_request_queue', configuration=configuration)

    # Set some specific storage backend in the service locator. There should be no `ServiceConflictError`.
    service_locator.set_storage_backend(MemoryStorageBackend())


async def test_drop_removes_directory(rq_backend: FileSystemRequestQueueBackend) -> None:
    """Test that drop removes the entire RQ directory from disk."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])

    rq_path = rq_backend.path_to_rq
    assert rq_path.exists()

    # Drop the request queue
    await rq_backend.drop()

    assert not rq_path.exists()


async def test_metadata_file_updates(
    rq_backend: FileSystemRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read writes `accessed_at` at most every 5 s, and an add both times, at once when it changes the counts."""
    metadata = await rq_backend.get_metadata()
    initial_created = metadata.created_at
    initial_modified = metadata.modified_at

    clock = Mock()
    monkeypatch.setattr(_request_queue_backend, 'datetime', clock)
    write_spy = AsyncMock(wraps=atomic_write)
    monkeypatch.setattr(_request_queue_backend, 'atomic_write', write_spy)

    read_time = metadata.accessed_at + timedelta(seconds=1)
    clock.now.return_value = read_time
    await rq_backend.is_empty()
    metadata = await rq_backend.get_metadata()
    assert metadata.modified_at == initial_modified

    add_time = read_time + timedelta(seconds=1)
    clock.now.return_value = add_time
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])

    write_spy.reset_mock()
    clock.now.return_value = add_time + timedelta(seconds=1)
    await rq_backend.get_request('https://example.com/1')
    write_spy.assert_not_awaited()

    metadata = await rq_backend.get_metadata()
    assert metadata.accessed_at == add_time

    second_add_time = add_time + timedelta(seconds=2)
    clock.now.return_value = second_add_time
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/2')])

    # An add of a known request leaves the counts as they are.
    write_spy.reset_mock()
    clock.now.return_value = add_time + timedelta(seconds=3)
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    write_spy.assert_not_awaited()

    metadata = await rq_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at == second_add_time
    assert metadata.modified_at == second_add_time

    with rq_backend.path_to_metadata.open() as f:
        metadata_json = json.load(f)
        assert metadata_json['totalRequestCount'] == 2


async def test_read_after_failed_write_writes_metadata(
    rq_backend: FileSystemRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read right after a failed metadata file write writes the file with the timestamps of both."""
    metadata = await rq_backend.get_metadata()

    clock = Mock()
    monkeypatch.setattr(_request_queue_backend, 'datetime', clock)

    def fail_metadata_write(path: Path, _data: str | bytes) -> object:
        if path == rq_backend.path_to_metadata:
            raise OSError('No space left on device')
        return DEFAULT

    write_spy = AsyncMock(wraps=atomic_write, side_effect=fail_metadata_write)
    monkeypatch.setattr(_request_queue_backend, 'atomic_write', write_spy)

    write_time = metadata.accessed_at + timedelta(seconds=1)
    clock.now.return_value = write_time
    with pytest.raises(OSError, match='No space left on device'):
        await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])

    write_spy.side_effect = None
    read_time = write_time + timedelta(seconds=1)
    clock.now.return_value = read_time
    await rq_backend.is_empty()

    metadata = RequestQueueMetadata.model_validate_json(rq_backend.path_to_metadata.read_text())
    assert metadata.accessed_at == read_time
    assert metadata.modified_at == write_time


async def test_data_persistence_across_reopens() -> None:
    """Test that requests persist correctly when reopening the same RQ."""
    storage_backend = FileSystemStorageBackend()

    # Create RQ and add requests
    original_backend = await storage_backend.create_rq_backend(
        name='persistence-test',
    )

    test_requests = [
        Request.from_url('https://example.com/1'),
        Request.from_url('https://example.com/2'),
    ]
    await original_backend.add_batch_of_requests(test_requests)

    rq_id = (await original_backend.get_metadata()).id

    # Reopen by ID and verify requests persist
    reopened_backend = await storage_backend.create_rq_backend(
        id=rq_id,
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


async def test_snake_case_files_from_v1_are_still_read() -> None:
    """Metadata and request files with snake_case keys, as Crawlee v1 wrote them, still load."""
    storage_backend = FileSystemStorageBackend()
    backend = await storage_backend.create_rq_backend(name='snake-case-rq')
    request = CrawlingRequest.from_url('https://example.com/1', label='detail')
    request.crawl_depth = 2
    await backend.add_batch_of_requests([request])
    rq_id = (await backend.get_metadata()).id

    # Rewrite every file the way v1 serialized it, without aliases.
    for path in backend.path_to_rq.glob('*.json'):
        data = json.loads(path.read_text())
        model = RequestQueueMetadata if path == backend.path_to_metadata else Request
        snake_case_data = model.model_validate(data).model_dump(mode='json', by_alias=False)
        path.write_text(json.dumps(snake_case_data))

    reopened_backend = await storage_backend.create_rq_backend(id=rq_id)
    assert (await reopened_backend.get_metadata()).total_request_count == 1

    fetched = await reopened_backend.fetch_next_request()
    assert fetched is not None
    assert fetched.unique_key == request.unique_key
    assert fetched.label == 'detail'
    assert CrawlingRequest.from_request(fetched).crawl_depth == 2

    await reopened_backend.drop()


async def test_in_progress_requests_recovered_after_crash() -> None:
    """Test that requests left in-progress at crash time are recovered as pending on reopen.

    Simulates a crash: requests are added, one is fetched (in-progress), state is persisted,
    then the queue is reopened. The in-progress request should be available for fetching again.
    """
    storage_backend = FileSystemStorageBackend()

    # Create RQ and add requests.
    original_backend = await storage_backend.create_rq_backend(name='crash-recovery-test')

    test_requests = [
        Request.from_url('https://example.com/1'),
        Request.from_url('https://example.com/2'),
        Request.from_url('https://example.com/3'),
    ]
    await original_backend.add_batch_of_requests(test_requests)

    # Fetch one request, putting it in-progress (simulating work before crash).
    fetched = await original_backend.fetch_next_request()
    assert fetched is not None

    # Persist state explicitly (simulating what happens periodically or at crash boundary).
    await original_backend._state.persist_state()

    rq_id = (await original_backend.get_metadata()).id

    # Simulate crash: reopen the queue without calling mark_request_as_handled or reclaim_request.
    reopened_backend = await storage_backend.create_rq_backend(id=rq_id)

    # All 3 requests should be fetchable (the in-progress one should have been reclaimed).
    fetched_urls = set()
    for _ in range(3):
        req = await reopened_backend.fetch_next_request()
        assert req is not None, f'Expected 3 fetchable requests, only got {len(fetched_urls)}'
        fetched_urls.add(req.url)

    assert fetched_urls == {'https://example.com/1', 'https://example.com/2', 'https://example.com/3'}

    # No more requests should be available.
    assert await reopened_backend.fetch_next_request() is None

    await reopened_backend.drop()


async def test_state_persisted_under_rq_id(rq_backend: FileSystemRequestQueueBackend) -> None:
    """The queue state is persisted in the default key-value store under a key derived from the queue ID."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/1')])
    await rq_backend._state.persist_state()

    rq_id = (await rq_backend.get_metadata()).id
    kvs = await KeyValueStore.open(storage_backend=FileSystemStorageBackend())

    assert await kvs.get_value(f'CRAWLEE_REQUEST_QUEUE_STATE_{rq_id}') is not None


async def test_get_request_does_not_mark_in_progress(rq_backend: FileSystemRequestQueueBackend) -> None:
    """Test that get_request does not block a request from being fetched."""
    request = Request.from_url('https://example.com/blocked')
    await rq_backend.add_batch_of_requests([request])

    fetched = await rq_backend.get_request(request.unique_key)
    assert fetched is not None
    assert fetched.unique_key == request.unique_key

    next_request = await rq_backend.fetch_next_request()
    assert next_request is not None
    assert next_request.unique_key == request.unique_key


async def test_forefront_add_fetch_handle_parses_linear_number_of_files(
    rq_backend: FileSystemRequestQueueBackend,
) -> None:
    """Test that per-request forefront adds (the `RequestManagerTandem` pattern) do not rescan all request files."""
    with patch.object(rq_backend, '_parse_request_file', wraps=rq_backend._parse_request_file) as parse_spy:
        n = 25
        for i in range(n):
            await rq_backend.add_batch_of_requests([Request.from_url(f'https://example.com/{i}')], forefront=True)
            request = await rq_backend.fetch_next_request()
            assert request is not None
            await rq_backend.mark_request_as_handled(request)

    # Before the fix, each forefront add invalidated the cache and each fetch re-parsed every request file
    # ever written, giving n * (n + 1) / 2 parses in total. With the fix, new forefront requests go straight
    # to the cache, so only the initial refresh parses anything.
    assert parse_spy.call_count <= 5


async def test_cache_refresh_skips_handled_request_files(
    rq_backend: FileSystemRequestQueueBackend,
) -> None:
    """Test that a cache refresh reads only pending request files, not files of already handled requests."""
    await rq_backend.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(5)])
    for _ in range(5):
        request = await rq_backend.fetch_next_request()
        assert request is not None
        await rq_backend.mark_request_as_handled(request)

    # The 5 handled request files stay on disk. Add 5 new requests; fetching the next one refreshes
    # the cache, which must not parse the handled files again.
    await rq_backend.add_batch_of_requests([Request.from_url(f'https://example.com/new/{i}') for i in range(5)])

    with patch.object(rq_backend, '_parse_request_file', wraps=rq_backend._parse_request_file) as parse_spy:
        request = await rq_backend.fetch_next_request()

    assert request is not None
    assert parse_spy.call_count == 5


async def test_handled_requests_pruned_from_pending_state(rq_backend: FileSystemRequestQueueBackend) -> None:
    """Test that handling a request removes it from the pending state mappings so the state stays bounded."""
    await rq_backend.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(3)])

    handled_keys = set()
    for _ in range(3):
        request = await rq_backend.fetch_next_request()
        assert request is not None
        await rq_backend.mark_request_as_handled(request)
        handled_keys.add(request.unique_key)

    state = rq_backend._state.current_value
    assert not state.regular_requests
    assert not state.forefront_requests
    assert not state.in_progress_requests
    assert state.handled_requests == handled_keys


async def test_handled_requests_deduplicated_after_reopen() -> None:
    """Test that requests handled before a reopen are not served again and still deduplicate re-adds."""
    storage_backend = FileSystemStorageBackend()
    backend = await storage_backend.create_rq_backend(name='handled-reopen-test')

    request = Request.from_url('https://example.com/handled')
    await backend.add_batch_of_requests([request])
    fetched = await backend.fetch_next_request()
    assert fetched is not None
    await backend.mark_request_as_handled(fetched)
    await backend._state.persist_state()

    rq_id = (await backend.get_metadata()).id
    reopened = await storage_backend.create_rq_backend(id=rq_id)

    response = await reopened.add_batch_of_requests([request])
    assert response.processed_requests[0].was_already_handled is True
    assert await reopened.fetch_next_request() is None

    await reopened.drop()


@pytest.mark.parametrize(
    'request_content',
    [
        pytest.param(b'invalid json', id='invalid-json'),
        pytest.param(b'\xff', id='invalid-utf-8'),
    ],
)
async def test_get_request_and_fetch_next_request_skip_invalid_request_file(
    rq_backend: FileSystemRequestQueueBackend, request_content: bytes, caplog: pytest.LogCaptureFixture
) -> None:
    """A request file that cannot be parsed is logged and skipped by `get_request` and `fetch_next_request`."""
    request = Request.from_url('https://example.com/broken')
    await rq_backend.add_batch_of_requests([request])
    rq_backend._get_request_path(request.unique_key).write_bytes(request_content)

    assert await rq_backend.get_request(request.unique_key) is None
    assert await rq_backend.fetch_next_request() is None
    assert 'Failed to parse request file' in caplog.text


@pytest.mark.parametrize(
    'request_content',
    [
        pytest.param(b'invalid json', id='invalid-json'),
        pytest.param(b'\xff', id='invalid-utf-8'),
    ],
)
async def test_reopen_skips_invalid_request_file(configuration: Configuration, request_content: bytes) -> None:
    """Reopening an RQ skips a request file that cannot be parsed and keeps the other requests."""
    storage_backend = FileSystemStorageBackend()
    backend = await storage_backend.create_rq_backend(name='reopen-test', configuration=configuration)
    broken_request = Request.from_url('https://example.com/broken')
    valid_request = Request.from_url('https://example.com/valid')
    await backend.add_batch_of_requests([broken_request, valid_request])
    backend._get_request_path(broken_request.unique_key).write_bytes(request_content)

    reopened_backend = await storage_backend.create_rq_backend(name='reopen-test', configuration=configuration)
    request = await reopened_backend.fetch_next_request()
    assert request is not None
    assert request.unique_key == valid_request.unique_key
    assert await reopened_backend.fetch_next_request() is None


@pytest.mark.parametrize(
    'metadata_content',
    [
        pytest.param(b'invalid json', id='invalid-json'),
        pytest.param(b'\xff', id='invalid-utf-8'),
    ],
)
async def test_open_by_id_skips_rq_with_invalid_metadata(configuration: Configuration, metadata_content: bytes) -> None:
    """Opening an RQ by ID skips other RQ directories whose metadata file cannot be parsed."""
    storage_backend = FileSystemStorageBackend()
    backend = await storage_backend.create_rq_backend(name='valid', configuration=configuration)
    broken_backend = await storage_backend.create_rq_backend(name='broken', configuration=configuration)
    broken_backend.path_to_metadata.write_bytes(metadata_content)
    rq_id = (await backend.get_metadata()).id

    reopened_backend = await storage_backend.create_rq_backend(id=rq_id, configuration=configuration)
    assert (await reopened_backend.get_metadata()).id == rq_id

    with pytest.raises(ValueError, match='not found'):
        await storage_backend.create_rq_backend(id='unknown', configuration=configuration)


async def test_open_by_id_skips_broken_rq_directories(configuration: Configuration) -> None:
    """Opening by ID skips stray files, directories without metadata, and directories with invalid metadata."""
    storage_backend = FileSystemStorageBackend()
    backend = await storage_backend.create_rq_backend(name='valid-rq', configuration=configuration)
    rq_id = (await backend.get_metadata()).id

    base_path = backend.path_to_rq.parent
    (base_path / 'stray-file').write_text('not a request queue', encoding='utf-8')
    (base_path / 'no-metadata').mkdir()
    (base_path / 'invalid-json').mkdir()
    (base_path / 'invalid-json' / METADATA_FILENAME).write_text('{', encoding='utf-8')
    (base_path / 'invalid-schema').mkdir()
    (base_path / 'invalid-schema' / METADATA_FILENAME).write_text('{}', encoding='utf-8')

    reopened_backend = await storage_backend.create_rq_backend(id=rq_id, configuration=configuration)
    assert (await reopened_backend.get_metadata()).id == rq_id

    with pytest.raises(ValueError, match='Request queue with ID "missing-id" not found'):
        await storage_backend.create_rq_backend(id='missing-id', configuration=configuration)


@pytest.mark.parametrize(
    ('metadata_content', 'error_message'),
    [
        pytest.param('{', 'Expecting property name', id='invalid-json'),
        pytest.param('{}', 'Invalid metadata file for request queue "broken-rq"', id='invalid-schema'),
    ],
)
async def test_open_by_name_raises_on_invalid_metadata(
    configuration: Configuration, metadata_content: str, error_message: str
) -> None:
    """Opening by name raises `ValueError` when the RQ metadata file is not valid JSON or has a wrong schema."""
    storage_backend = FileSystemStorageBackend()
    backend = await storage_backend.create_rq_backend(name='broken-rq', configuration=configuration)
    backend.path_to_metadata.write_text(metadata_content, encoding='utf-8')

    with pytest.raises(ValueError, match=error_message):
        await storage_backend.create_rq_backend(name='broken-rq', configuration=configuration)


async def test_capped_cache_keeps_queue_order(
    rq_backend: FileSystemRequestQueueBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A capped request cache still serves forefront requests first and regular requests in FIFO order."""
    await rq_backend.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(3)])
    first_request = await rq_backend.fetch_next_request()
    assert first_request is not None
    assert first_request.url == 'https://example.com/0'

    # The cache now holds the two remaining regular requests, so a forefront request does not fit into it.
    monkeypatch.setattr(rq_backend, '_MAX_REQUESTS_IN_CACHE', 2)
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/forefront')], forefront=True)

    fetched_urls = []
    while (request := await rq_backend.fetch_next_request()) is not None:
        fetched_urls.append(request.url)

    assert fetched_urls == ['https://example.com/forefront', 'https://example.com/1', 'https://example.com/2']


async def test_mark_request_as_handled_without_request_file(
    rq_backend: FileSystemRequestQueueBackend, caplog: pytest.LogCaptureFixture
) -> None:
    """Marking a request as handled after its file was removed returns `None` and logs a warning."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])
    request = await rq_backend.fetch_next_request()
    assert request is not None
    rq_backend._get_request_path(request.unique_key).unlink()

    assert await rq_backend.mark_request_as_handled(request) is None
    assert (await rq_backend.get_metadata()).handled_request_count == 0
    assert f'Request file for {request.unique_key} does not exist, cannot mark as handled.' in caplog.text


async def test_reclaim_request_without_request_file(
    rq_backend: FileSystemRequestQueueBackend, caplog: pytest.LogCaptureFixture
) -> None:
    """Reclaiming a request after its file was removed returns `None` and logs a warning."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])
    request = await rq_backend.fetch_next_request()
    assert request is not None
    rq_backend._get_request_path(request.unique_key).unlink()

    assert await rq_backend.reclaim_request(request) is None
    assert await rq_backend.fetch_next_request() is None
    assert f'Request file for {request.unique_key} does not exist, cannot reclaim.' in caplog.text


@pytest.mark.parametrize(
    ('request_file_content', 'expected_warning'),
    [
        pytest.param(None, 'Request file "{path}" not found.', id='missing-file'),
        pytest.param('{', 'Failed to parse request file {path}', id='invalid-json'),
        pytest.param('{}', 'Failed to validate request file {path}', id='invalid-schema'),
    ],
)
async def test_broken_request_file_is_skipped(
    rq_backend: FileSystemRequestQueueBackend,
    caplog: pytest.LogCaptureFixture,
    request_file_content: str | None,
    expected_warning: str,
) -> None:
    """A missing or invalid request file is logged and skipped by `fetch_next_request` and `get_request`."""
    caplog.set_level(logging.DEBUG)
    broken_request = Request.from_url('https://example.com/broken')
    valid_request = Request.from_url('https://example.com/valid')
    await rq_backend.add_batch_of_requests([broken_request, valid_request])

    request_path = rq_backend._get_request_path(broken_request.unique_key)
    if request_file_content is None:
        request_path.unlink()
    else:
        request_path.write_text(request_file_content, encoding='utf-8')

    fetched_request = await rq_backend.fetch_next_request()
    assert fetched_request is not None
    assert fetched_request.unique_key == valid_request.unique_key
    assert await rq_backend.get_request(broken_request.unique_key) is None

    assert expected_warning.format(path=request_path) in caplog.text
    assert f'Request file for "{broken_request.unique_key}" is missing or invalid, skipping.' in caplog.text
    assert f'Request with unique key "{broken_request.unique_key}" not found in the queue.' in caplog.text


async def test_reopen_skips_broken_request_files(
    rq_backend: FileSystemRequestQueueBackend, caplog: pytest.LogCaptureFixture
) -> None:
    """Reopening an RQ skips invalid request files and directories named like request files."""
    request = Request.from_url('https://example.com')
    await rq_backend.add_batch_of_requests([request])
    (rq_backend.path_to_rq / 'broken.json').write_text('{', encoding='utf-8')
    (rq_backend.path_to_rq / 'directory.json').mkdir()

    reopened_backend = await FileSystemStorageBackend().create_rq_backend(name='test-request-queue')

    fetched_request = await reopened_backend.fetch_next_request()
    assert fetched_request is not None
    assert fetched_request.unique_key == request.unique_key
    assert await reopened_backend.fetch_next_request() is None
    assert 'Failed to parse request file' in caplog.text

    await reopened_backend.drop()
