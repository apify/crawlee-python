from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from typing import TYPE_CHECKING
from unittest.mock import DEFAULT, AsyncMock, patch

import pytest

from crawlee import Request, service_locator
from crawlee._consts import METADATA_FILENAME
from crawlee._utils.file import atomic_write
from crawlee.configuration import Configuration
from crawlee.storage_clients import FileSystemStorageClient, MemoryStorageClient
from crawlee.storage_clients._file_system import _request_queue_client

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from pathlib import Path

    from crawlee.storage_clients._file_system import FileSystemRequestQueueClient


@pytest.fixture
def configuration(tmp_path: Path) -> Configuration:
    return Configuration(
        storage_dir=str(tmp_path),
    )


@pytest.fixture
async def rq_client() -> AsyncGenerator[FileSystemRequestQueueClient, None]:
    """A fixture for a file system request queue client."""
    client = await FileSystemStorageClient().create_rq_client(
        name='test-request-queue',
    )
    yield client
    await client.drop()


async def test_file_and_directory_creation() -> None:
    """Test that file system RQ creates proper files and directories."""
    client = await FileSystemStorageClient().create_rq_client(name='new-request-queue')

    # Verify files were created
    assert client.path_to_rq.exists()
    assert client.path_to_metadata.exists()

    # Verify metadata file structure
    with client.path_to_metadata.open() as f:
        metadata = json.load(f)
        assert metadata['id'] == (await client.get_metadata()).id
        assert metadata['name'] == 'new-request-queue'

    await client.drop()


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
    """The low-level client must reject names/aliases that resolve outside the storage directory.

    This covers direct usage of the storage client, which bypasses the high-level validation.
    """
    storage_client = FileSystemStorageClient()

    with pytest.raises(ValueError, match='Invalid storage name or alias'):
        await storage_client.create_rq_client(alias=invalid_value, configuration=configuration)

    with pytest.raises(ValueError, match='Invalid storage name or alias'):
        await storage_client.create_rq_client(name=invalid_value, configuration=configuration)

    # Nothing should have been written outside the configured storage directory.
    assert not (tmp_path / 'outside').exists()


async def test_request_file_persistence(rq_client: FileSystemRequestQueueClient) -> None:
    """Test that requests are properly persisted to files."""
    requests = [
        Request.from_url('https://example.com/1'),
        Request.from_url('https://example.com/2'),
        Request.from_url('https://example.com/3'),
    ]

    await rq_client.add_batch_of_requests(requests)

    # Verify request files are created
    request_files = list(rq_client.path_to_rq.glob('*.json'))
    # Should have 3 request files + 1 metadata file
    assert len(request_files) == 4
    assert rq_client.path_to_metadata in request_files

    # Verify actual request file content
    data_files = [f for f in request_files if f != rq_client.path_to_metadata]
    assert len(data_files) == 3

    for req_file in data_files:
        with req_file.open() as f:
            request_data = json.load(f)
            assert 'url' in request_data
            assert request_data['url'].startswith('https://example.com/')


async def test_opening_rq_does_not_have_side_effect_on_service_locator(configuration: Configuration) -> None:
    """Opening request queue client should cause setting storage client in the global service locator."""
    await FileSystemStorageClient().create_rq_client(name='test_request_queue', configuration=configuration)

    # Set some specific storage client in the service locator. There should be no `ServiceConflictError`.
    service_locator.set_storage_client(MemoryStorageClient())


async def test_drop_removes_directory(rq_client: FileSystemRequestQueueClient) -> None:
    """Test that drop removes the entire RQ directory from disk."""
    await rq_client.add_batch_of_requests([Request.from_url('https://example.com')])

    rq_path = rq_client.path_to_rq
    assert rq_path.exists()

    # Drop the request queue
    await rq_client.drop()

    assert not rq_path.exists()


async def test_metadata_file_updates(rq_client: FileSystemRequestQueueClient) -> None:
    """Test that metadata file is updated correctly after operations."""
    # Record initial timestamps
    metadata = await rq_client.get_metadata()
    initial_created = metadata.created_at
    initial_accessed = metadata.accessed_at
    initial_modified = metadata.modified_at

    # Wait a moment to ensure timestamps can change
    await asyncio.sleep(0.01)

    # Perform a read operation
    await rq_client.is_empty()

    # Verify accessed timestamp was updated
    metadata = await rq_client.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at > initial_accessed
    assert metadata.modified_at == initial_modified

    accessed_after_read = metadata.accessed_at

    # Wait a moment to ensure timestamps can change
    await asyncio.sleep(0.01)

    # Perform a write operation
    await rq_client.add_batch_of_requests([Request.from_url('https://example.com')])

    # Verify modified timestamp was updated
    metadata = await rq_client.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.modified_at > initial_modified
    assert metadata.accessed_at > accessed_after_read

    # Verify metadata file is updated on disk
    with rq_client.path_to_metadata.open() as f:
        metadata_json = json.load(f)
        assert metadata_json['total_request_count'] == 1


async def test_data_persistence_across_reopens() -> None:
    """Test that requests persist correctly when reopening the same RQ."""
    storage_client = FileSystemStorageClient()

    # Create RQ and add requests
    original_client = await storage_client.create_rq_client(
        name='persistence-test',
    )

    test_requests = [
        Request.from_url('https://example.com/1'),
        Request.from_url('https://example.com/2'),
    ]
    await original_client.add_batch_of_requests(test_requests)

    rq_id = (await original_client.get_metadata()).id

    # Reopen by ID and verify requests persist
    reopened_client = await storage_client.create_rq_client(
        id=rq_id,
    )

    metadata = await reopened_client.get_metadata()
    assert metadata.total_request_count == 2

    # Fetch requests to verify they're still there
    request1 = await reopened_client.fetch_next_request()
    request2 = await reopened_client.fetch_next_request()

    assert request1 is not None
    assert request2 is not None
    assert {request1.url, request2.url} == {'https://example.com/1', 'https://example.com/2'}

    await reopened_client.drop()


async def test_in_progress_requests_recovered_after_crash() -> None:
    """Test that requests left in-progress at crash time are recovered as pending on reopen.

    Simulates a crash: requests are added, one is fetched (in-progress), state is persisted,
    then the queue is reopened. The in-progress request should be available for fetching again.
    """
    storage_client = FileSystemStorageClient()

    # Create RQ and add requests.
    original_client = await storage_client.create_rq_client(name='crash-recovery-test')

    test_requests = [
        Request.from_url('https://example.com/1'),
        Request.from_url('https://example.com/2'),
        Request.from_url('https://example.com/3'),
    ]
    await original_client.add_batch_of_requests(test_requests)

    # Fetch one request, putting it in-progress (simulating work before crash).
    fetched = await original_client.fetch_next_request()
    assert fetched is not None

    # Persist state explicitly (simulating what happens periodically or at crash boundary).
    await original_client._state.persist_state()

    rq_id = (await original_client.get_metadata()).id

    # Simulate crash: reopen the queue without calling mark_request_as_handled or reclaim_request.
    reopened_client = await storage_client.create_rq_client(id=rq_id)

    # All 3 requests should be fetchable (the in-progress one should have been reclaimed).
    fetched_urls = set()
    for _ in range(3):
        req = await reopened_client.fetch_next_request()
        assert req is not None, f'Expected 3 fetchable requests, only got {len(fetched_urls)}'
        fetched_urls.add(req.url)

    assert fetched_urls == {'https://example.com/1', 'https://example.com/2', 'https://example.com/3'}

    # No more requests should be available.
    assert await reopened_client.fetch_next_request() is None

    await reopened_client.drop()


async def test_get_request_does_not_mark_in_progress(rq_client: FileSystemRequestQueueClient) -> None:
    """Test that get_request does not block a request from being fetched."""
    request = Request.from_url('https://example.com/blocked')
    await rq_client.add_batch_of_requests([request])

    fetched = await rq_client.get_request(request.unique_key)
    assert fetched is not None
    assert fetched.unique_key == request.unique_key

    next_request = await rq_client.fetch_next_request()
    assert next_request is not None
    assert next_request.unique_key == request.unique_key


async def test_forefront_add_fetch_handle_parses_linear_number_of_files(
    rq_client: FileSystemRequestQueueClient,
) -> None:
    """Test that per-request forefront adds (the `RequestManagerTandem` pattern) do not rescan all request files."""
    with patch.object(rq_client, '_parse_request_file', wraps=rq_client._parse_request_file) as parse_spy:
        n = 25
        for i in range(n):
            await rq_client.add_batch_of_requests([Request.from_url(f'https://example.com/{i}')], forefront=True)
            request = await rq_client.fetch_next_request()
            assert request is not None
            await rq_client.mark_request_as_handled(request)

    # Before the fix, each forefront add invalidated the cache and each fetch re-parsed every request file
    # ever written, giving n * (n + 1) / 2 parses in total. With the fix, new forefront requests go straight
    # to the cache, so only the initial refresh parses anything.
    assert parse_spy.call_count <= 5


async def test_cache_refresh_skips_handled_request_files(
    rq_client: FileSystemRequestQueueClient,
) -> None:
    """Test that a cache refresh reads only pending request files, not files of already handled requests."""
    await rq_client.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(5)])
    for _ in range(5):
        request = await rq_client.fetch_next_request()
        assert request is not None
        await rq_client.mark_request_as_handled(request)

    # The 5 handled request files stay on disk. Add 5 new requests; fetching the next one refreshes
    # the cache, which must not parse the handled files again.
    await rq_client.add_batch_of_requests([Request.from_url(f'https://example.com/new/{i}') for i in range(5)])

    with patch.object(rq_client, '_parse_request_file', wraps=rq_client._parse_request_file) as parse_spy:
        request = await rq_client.fetch_next_request()

    assert request is not None
    assert parse_spy.call_count == 5


async def test_handled_requests_pruned_from_pending_state(rq_client: FileSystemRequestQueueClient) -> None:
    """Test that handling a request removes it from the pending state mappings so the state stays bounded."""
    await rq_client.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(3)])

    handled_keys = set()
    for _ in range(3):
        request = await rq_client.fetch_next_request()
        assert request is not None
        await rq_client.mark_request_as_handled(request)
        handled_keys.add(request.unique_key)

    state = rq_client._state.current_value
    assert not state.regular_requests
    assert not state.forefront_requests
    assert not state.in_progress_requests
    assert state.handled_requests == handled_keys


async def test_handled_requests_deduplicated_after_reopen() -> None:
    """Test that requests handled before a reopen are not served again and still deduplicate re-adds."""
    storage_client = FileSystemStorageClient()
    client = await storage_client.create_rq_client(name='handled-reopen-test')

    request = Request.from_url('https://example.com/handled')
    await client.add_batch_of_requests([request])
    fetched = await client.fetch_next_request()
    assert fetched is not None
    await client.mark_request_as_handled(fetched)
    await client._state.persist_state()

    rq_id = (await client.get_metadata()).id
    reopened = await storage_client.create_rq_client(id=rq_id)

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
    rq_client: FileSystemRequestQueueClient, request_content: bytes, caplog: pytest.LogCaptureFixture
) -> None:
    """A request file that cannot be parsed is logged and skipped by `get_request` and `fetch_next_request`."""
    request = Request.from_url('https://example.com/broken')
    await rq_client.add_batch_of_requests([request])
    rq_client._get_request_path(request.unique_key).write_bytes(request_content)

    assert await rq_client.get_request(request.unique_key) is None
    assert await rq_client.fetch_next_request() is None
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
    storage_client = FileSystemStorageClient()
    client = await storage_client.create_rq_client(name='reopen-test', configuration=configuration)
    broken_request = Request.from_url('https://example.com/broken')
    valid_request = Request.from_url('https://example.com/valid')
    await client.add_batch_of_requests([broken_request, valid_request])
    client._get_request_path(broken_request.unique_key).write_bytes(request_content)

    reopened_client = await storage_client.create_rq_client(name='reopen-test', configuration=configuration)
    request = await reopened_client.fetch_next_request()
    assert request is not None
    assert request.unique_key == valid_request.unique_key
    assert await reopened_client.fetch_next_request() is None


@pytest.mark.parametrize(
    'metadata_content',
    [
        pytest.param(b'invalid json', id='invalid-json'),
        pytest.param(b'\xff', id='invalid-utf-8'),
    ],
)
async def test_open_by_id_skips_rq_with_invalid_metadata(configuration: Configuration, metadata_content: bytes) -> None:
    """Opening an RQ by ID skips other RQ directories whose metadata file cannot be parsed."""
    storage_client = FileSystemStorageClient()
    client = await storage_client.create_rq_client(name='valid', configuration=configuration)
    broken_client = await storage_client.create_rq_client(name='broken', configuration=configuration)
    broken_client.path_to_metadata.write_bytes(metadata_content)
    rq_id = (await client.get_metadata()).id

    reopened_client = await storage_client.create_rq_client(id=rq_id, configuration=configuration)
    assert (await reopened_client.get_metadata()).id == rq_id

    with pytest.raises(ValueError, match='not found'):
        await storage_client.create_rq_client(id='unknown', configuration=configuration)


async def test_open_by_id_skips_broken_rq_directories(configuration: Configuration) -> None:
    """Opening by ID skips stray files, directories without metadata, and directories with invalid metadata."""
    storage_client = FileSystemStorageClient()
    client = await storage_client.create_rq_client(name='valid-rq', configuration=configuration)
    rq_id = (await client.get_metadata()).id

    base_path = client.path_to_rq.parent
    (base_path / 'stray-file').write_text('not a request queue', encoding='utf-8')
    (base_path / 'no-metadata').mkdir()
    (base_path / 'invalid-json').mkdir()
    (base_path / 'invalid-json' / METADATA_FILENAME).write_text('{', encoding='utf-8')
    (base_path / 'invalid-schema').mkdir()
    (base_path / 'invalid-schema' / METADATA_FILENAME).write_text('{}', encoding='utf-8')

    reopened_client = await storage_client.create_rq_client(id=rq_id, configuration=configuration)
    assert (await reopened_client.get_metadata()).id == rq_id

    with pytest.raises(ValueError, match='Request queue with ID "missing-id" not found'):
        await storage_client.create_rq_client(id='missing-id', configuration=configuration)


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
    storage_client = FileSystemStorageClient()
    client = await storage_client.create_rq_client(name='broken-rq', configuration=configuration)
    client.path_to_metadata.write_text(metadata_content, encoding='utf-8')

    with pytest.raises(ValueError, match=error_message):
        await storage_client.create_rq_client(name='broken-rq', configuration=configuration)


async def test_capped_cache_keeps_queue_order(
    rq_client: FileSystemRequestQueueClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A capped request cache still serves forefront requests first and regular requests in FIFO order."""
    await rq_client.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(3)])
    first_request = await rq_client.fetch_next_request()
    assert first_request is not None
    assert first_request.url == 'https://example.com/0'

    # The cache now holds the two remaining regular requests, so a forefront request does not fit into it.
    monkeypatch.setattr(rq_client, '_MAX_REQUESTS_IN_CACHE', 2)
    await rq_client.add_batch_of_requests([Request.from_url('https://example.com/forefront')], forefront=True)

    fetched_urls = []
    while (request := await rq_client.fetch_next_request()) is not None:
        fetched_urls.append(request.url)

    assert fetched_urls == ['https://example.com/forefront', 'https://example.com/1', 'https://example.com/2']


async def test_mark_request_as_handled_without_request_file(
    rq_client: FileSystemRequestQueueClient, caplog: pytest.LogCaptureFixture
) -> None:
    """Marking a request as handled after its file was removed returns `None` and logs a warning."""
    await rq_client.add_batch_of_requests([Request.from_url('https://example.com')])
    request = await rq_client.fetch_next_request()
    assert request is not None
    rq_client._get_request_path(request.unique_key).unlink()

    assert await rq_client.mark_request_as_handled(request) is None
    assert (await rq_client.get_metadata()).handled_request_count == 0
    assert f'Request file for {request.unique_key} does not exist, cannot mark as handled.' in caplog.text


async def test_reclaim_request_without_request_file(
    rq_client: FileSystemRequestQueueClient, caplog: pytest.LogCaptureFixture
) -> None:
    """Reclaiming a request after its file was removed returns `None` and logs a warning."""
    await rq_client.add_batch_of_requests([Request.from_url('https://example.com')])
    request = await rq_client.fetch_next_request()
    assert request is not None
    rq_client._get_request_path(request.unique_key).unlink()

    assert await rq_client.reclaim_request(request) is None
    assert await rq_client.fetch_next_request() is None
    assert f'Request file for {request.unique_key} does not exist, cannot reclaim.' in caplog.text


@pytest.mark.parametrize(
    ('request_file_content', 'expected_warning'),
    [
        pytest.param(None, 'Request file "{path}" not found.', id='missing-file'),
        pytest.param('{', 'Failed to parse request file {path}', id='invalid-json'),
        pytest.param('{}', 'Failed to validate request file {path}', id='invalid-schema'),
        pytest.param(
            '{"url": "https://example.com/broken", "uniqueKey": "broken", "headers": {"x-page": 1}}',
            'Failed to validate request file {path}',
            id='non-string-header',
        ),
    ],
)
async def test_broken_request_file_is_skipped(
    rq_client: FileSystemRequestQueueClient,
    caplog: pytest.LogCaptureFixture,
    request_file_content: str | None,
    expected_warning: str,
) -> None:
    """A missing or invalid request file is logged and skipped, and doesn't keep the queue from finishing."""
    broken_request = Request.from_url('https://example.com/broken')
    valid_request = Request.from_url('https://example.com/valid')
    await rq_client.add_batch_of_requests([broken_request, valid_request])

    request_path = rq_client._get_request_path(broken_request.unique_key)
    if request_file_content is None:
        request_path.unlink()
    else:
        request_path.write_text(request_file_content, encoding='utf-8')

    fetched_request = await rq_client.fetch_next_request()
    assert fetched_request is not None
    assert fetched_request.unique_key == valid_request.unique_key
    assert await rq_client.get_request(broken_request.unique_key) is None
    await rq_client.mark_request_as_handled(fetched_request)
    assert await rq_client.is_finished() is True

    assert expected_warning.format(path=request_path) in caplog.text
    assert f'Request file for "{broken_request.unique_key}" is missing or invalid, skipping.' in caplog.text
    assert f'Request with unique key "{broken_request.unique_key}" not found in the queue.' in caplog.text


async def test_reopen_skips_broken_request_files(
    rq_client: FileSystemRequestQueueClient, caplog: pytest.LogCaptureFixture
) -> None:
    """Reopening an RQ skips invalid request files and directories named like request files."""
    request = Request.from_url('https://example.com')
    await rq_client.add_batch_of_requests([request])
    (rq_client.path_to_rq / 'broken.json').write_text('{', encoding='utf-8')
    (rq_client.path_to_rq / 'directory.json').mkdir()

    reopened_client = await FileSystemStorageClient().create_rq_client(name='test-request-queue')

    fetched_request = await reopened_client.fetch_next_request()
    assert fetched_request is not None
    assert fetched_request.unique_key == request.unique_key
    assert await reopened_client.fetch_next_request() is None
    assert 'Failed to parse request file' in caplog.text

    await reopened_client.drop()


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(OSError('No space left on device'), id='write-error'),
        pytest.param(asyncio.CancelledError(), id='cancelled'),
    ],
)
@pytest.mark.parametrize('forefront', [pytest.param(False, id='regular'), pytest.param(True, id='forefront')])
async def test_failed_add_keeps_request_out(
    rq_client: FileSystemRequestQueueClient,
    monkeypatch: pytest.MonkeyPatch,
    error: BaseException,
    *,
    forefront: bool,
) -> None:
    """A request whose file isn't written isn't counted and can be added again."""
    written_request = Request.from_url('https://example.com/written')
    failed_request = Request.from_url('https://example.com/failed')

    with monkeypatch.context() as patched:
        failing_write = AsyncMock(wraps=atomic_write, side_effect=[DEFAULT, error])
        patched.setattr(_request_queue_client, 'atomic_write', failing_write)
        with pytest.raises(type(error)):
            await rq_client.add_batch_of_requests([written_request, failed_request], forefront=forefront)

    metadata = await rq_client.get_metadata()
    assert metadata.total_request_count == 1
    assert metadata.pending_request_count == 1

    response = await rq_client.add_batch_of_requests([failed_request], forefront=forefront)
    assert response.processed_requests[0].was_already_present is False

    fetched_keys = set()
    while (request := await rq_client.fetch_next_request()) is not None:
        fetched_keys.add(request.unique_key)
    assert fetched_keys == {written_request.unique_key, failed_request.unique_key}


@pytest.mark.parametrize('forefront', [pytest.param(False, id='regular'), pytest.param(True, id='forefront')])
async def test_fetch_drops_request_without_file(rq_client: FileSystemRequestQueueClient, *, forefront: bool) -> None:
    """A pending request without a file isn't counted, doesn't keep the queue from finishing and can be added again."""
    request = Request.from_url('https://example.com')
    await rq_client.add_batch_of_requests([request], forefront=forefront)
    rq_client._get_request_path(request.unique_key).unlink()

    # This check caches the `is_empty` result, which the drop has to invalidate.
    assert await rq_client.is_finished() is False
    assert await rq_client.fetch_next_request() is None
    assert await rq_client.is_finished() is True
    metadata = await rq_client.get_metadata()
    assert metadata.pending_request_count == 0
    assert metadata.total_request_count == 0

    response = await rq_client.add_batch_of_requests([request], forefront=forefront)
    assert response.processed_requests[0].was_already_present is False
    fetched_request = await rq_client.fetch_next_request()
    assert fetched_request is not None
    assert fetched_request.unique_key == request.unique_key


@pytest.mark.parametrize(
    ('forefront', 'expected_order'),
    [
        pytest.param(False, ['0', '2', '1'], id='regular'),
        pytest.param(True, ['1', '2', '0'], id='forefront'),
    ],
)
async def test_reopen_drops_request_without_file(
    configuration: Configuration, caplog: pytest.LogCaptureFixture, expected_order: list[str], *, forefront: bool
) -> None:
    """Reopening an RQ logs and drops only the pending request without a file, so it can be added before a fetch."""
    storage_client = FileSystemStorageClient()
    client = await storage_client.create_rq_client(name='missing-file', configuration=configuration)
    requests = [Request.from_url(f'https://example.com/{i}', unique_key=str(i)) for i in range(3)]
    await client.add_batch_of_requests(requests, forefront=forefront)
    await client._state.persist_state()
    client._get_request_path('1').unlink()

    reopened_client = await storage_client.create_rq_client(name='missing-file', configuration=configuration)
    assert 'Request file for "1" is missing or invalid, skipping.' in caplog.text
    metadata = await reopened_client.get_metadata()
    assert metadata.pending_request_count == 2
    assert metadata.total_request_count == 2

    response = await reopened_client.add_batch_of_requests([requests[1]], forefront=forefront)
    assert response.processed_requests[0].was_already_present is False

    fetched_keys = []
    while (request := await reopened_client.fetch_next_request()) is not None:
        fetched_keys.append(request.unique_key)
    assert fetched_keys == expected_order


async def test_reopen_keeps_unlisted_request(configuration: Configuration, monkeypatch: pytest.MonkeyPatch) -> None:
    """Reopening an RQ keeps a pending request whose file is left out of the directory listing."""
    storage_client = FileSystemStorageClient()
    client = await storage_client.create_rq_client(name='unlisted-file', configuration=configuration)
    request = Request.from_url('https://example.com')
    await client.add_batch_of_requests([request])
    await client._state.persist_state()

    monkeypatch.setattr(type(client), '_get_request_files', AsyncMock(return_value=[]))
    reopened_client = await storage_client.create_rq_client(name='unlisted-file', configuration=configuration)

    fetched_request = await reopened_client.fetch_next_request()
    assert fetched_request is not None
    assert fetched_request.unique_key == request.unique_key


async def test_open_by_id_with_relative_storage_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Opening an RQ by ID finds its requests when the storage directory is a relative path."""
    monkeypatch.chdir(tmp_path)
    configuration = Configuration(storage_dir='./storage')
    storage_client = FileSystemStorageClient()
    client = await storage_client.create_rq_client(name='relative', configuration=configuration)
    request = Request.from_url('https://example.com')
    await client.add_batch_of_requests([request])

    rq_id = (await client.get_metadata()).id
    reopened_client = await storage_client.create_rq_client(id=rq_id, configuration=configuration)

    fetched_request = await reopened_client.fetch_next_request()
    assert fetched_request is not None
    assert fetched_request.unique_key == request.unique_key


@pytest.mark.parametrize(
    ('open_by', 'legacy_id', 'expected_counts'),
    [
        pytest.param('id', None, (1, 2, 3), id='by-id'),
        pytest.param('id', 'other-rq', (1, 1, 2), id='by-id-other-rq'),
        pytest.param('name', None, (1, 1, 2), id='by-name'),
    ],
)
async def test_open_with_requests_in_legacy_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    open_by: str,
    legacy_id: str | None,
    expected_counts: tuple[int, int, int],
) -> None:
    """Only opening an RQ by ID takes over its requests from the legacy path, and a handled copy always wins."""
    monkeypatch.chdir(tmp_path)
    configuration = Configuration(storage_dir='./storage')
    storage_client = FileSystemStorageClient()
    client = await storage_client.create_rq_client(name='relative', configuration=configuration)
    rq_id = (await client.get_metadata()).id
    legacy_path = client.path_to_rq.parent / client.path_to_rq
    legacy_path.mkdir(parents=True)
    (legacy_path / METADATA_FILENAME).write_text(json.dumps({'id': legacy_id or rq_id}), encoding='utf-8')

    # Each file is a request key, its directory and whether the request is handled there.
    for unique_key, directory, is_handled in [
        ('crawled-by-id', client.path_to_rq, False),
        ('crawled-by-id', legacy_path, True),
        ('crawled-by-name', client.path_to_rq, True),
        ('crawled-by-name', legacy_path, False),
        ('legacy', legacy_path, False),
    ]:
        request = Request.from_url('https://example.com', unique_key=unique_key)
        request.handled_at = datetime.now(timezone.utc) if is_handled else None
        file_name = client._get_request_path(unique_key).name
        (directory / file_name).write_text(request.model_dump_json(), encoding='utf-8')

    open_kwargs = {'id': rq_id} if open_by == 'id' else {'name': 'relative'}
    reopened_client = await storage_client.create_rq_client(**open_kwargs, configuration=configuration)

    metadata = await reopened_client.get_metadata()
    counts = (metadata.pending_request_count, metadata.handled_request_count, metadata.total_request_count)
    assert counts == expected_counts


async def test_reopen_after_crash_counts_handled_request_once(configuration: Configuration) -> None:
    """A request handled after the last state save isn't counted as pending when the RQ is reopened."""
    storage_client = FileSystemStorageClient()
    client = await storage_client.create_rq_client(name='crashed', configuration=configuration)
    await client.add_batch_of_requests([Request.from_url(f'https://example.com/{i}') for i in range(2)])
    await client._state.persist_state()
    request = await client.fetch_next_request()
    assert request is not None
    await client.mark_request_as_handled(request)

    reopened_client = await storage_client.create_rq_client(name='crashed', configuration=configuration)
    metadata = await reopened_client.get_metadata()
    assert metadata.pending_request_count == 1
    assert metadata.total_request_count == 2
