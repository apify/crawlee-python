from __future__ import annotations

import asyncio
import logging
import sys
from contextlib import nullcontext, suppress
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, Mock, call, create_autospec, patch

import pytest

from crawlee import Request, service_locator
from crawlee.configuration import Configuration
from crawlee.request_loaders import RateLimitedSignal
from crawlee.storage_backends import MemoryStorageBackend
from crawlee.storage_backends._base import RequestQueueBackend
from crawlee.storage_backends.models import AddRequestsResponse, ProcessedRequest, UnprocessedRequest
from crawlee.storages import RequestQueue
from crawlee.storages._storage_instance_manager import StorageInstanceManager
from crawlee.storages._transaction import StorageTransaction
from tests._utils import poll_until_condition

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Sequence

    from crawlee.storage_backends import StorageBackend


@pytest.fixture
async def rq(
    storage_backend: StorageBackend,
) -> AsyncGenerator[RequestQueue, None]:
    """Fixture that provides a request queue instance for each test."""
    rq = await RequestQueue.open(
        storage_backend=storage_backend,
    )

    yield rq
    await rq.drop()


async def test_open_creates_new_rq(
    storage_backend: StorageBackend,
) -> None:
    """Test that open() creates a new request queue with proper metadata."""
    rq = await RequestQueue.open(
        name='new-request-queue',
        storage_backend=storage_backend,
    )

    # Verify request queue properties
    assert rq.id is not None
    assert rq.name == 'new-request-queue'
    metadata = await rq.get_metadata()
    assert metadata.pending_request_count == 0
    assert metadata.handled_request_count == 0
    assert metadata.total_request_count == 0

    await rq.drop()


async def test_open_existing_rq(
    rq: RequestQueue,
    storage_backend: StorageBackend,
) -> None:
    """Test that open() loads an existing request queue correctly."""
    # Open the same request queue again
    reopened_rq = await RequestQueue.open(
        name=rq.name,
        storage_backend=storage_backend,
    )

    # Verify request queue properties
    assert rq.id == reopened_rq.id
    assert rq.name == reopened_rq.name

    # Verify they are the same object (from cache)
    assert id(rq) == id(reopened_rq)


async def test_open_with_id_and_name(
    storage_backend: StorageBackend,
) -> None:
    """Test that open() raises an error when both id and name are provided."""
    with pytest.raises(
        ValueError,
        match=r'Only one of "id", "name", "alias" can be specified, but following arguments '
        r'were specified: "id", "name".',
    ):
        await RequestQueue.open(
            id='some-id',
            name='some-name',
            storage_backend=storage_backend,
        )


async def test_open_by_id(
    storage_backend: StorageBackend,
) -> None:
    """Test opening a request queue by its ID."""
    # First create a request queue by name
    rq1 = await RequestQueue.open(
        name='rq-by-id-test',
        storage_backend=storage_backend,
    )

    # Add a request to identify it
    await rq1.add_request('https://example.com/open-by-id-test')

    # Open the request queue by ID
    rq2 = await RequestQueue.open(
        id=rq1.id,
        storage_backend=storage_backend,
    )

    # Verify it's the same request queue
    assert rq2.id == rq1.id
    assert rq2.name == 'rq-by-id-test'

    # Verify the request is still there
    request = await rq2.fetch_next_request()
    assert request is not None
    assert request.url == 'https://example.com/open-by-id-test'

    # Clean up
    await rq2.drop()


async def test_add_request_string_url(rq: RequestQueue) -> None:
    """Test adding a request with a string URL."""
    # Add a request with a string URL
    url = 'https://example.com'
    result = await rq.add_request(url)

    # Verify request was added
    assert result is not None
    assert result.unique_key is not None
    assert result.was_already_present is False
    assert result.was_already_handled is False

    # Verify the queue stats were updated
    metadata = await rq.get_metadata()
    assert metadata.total_request_count == 1
    assert metadata.pending_request_count == 1


async def test_add_request_object(rq: RequestQueue) -> None:
    """Test adding a request object."""
    # Create and add a request object
    request = Request.from_url(url='https://example.com', user_data={'key': 'value'})
    result = await rq.add_request(request)

    # Verify request was added
    assert result is not None
    assert result.unique_key is not None
    assert result.was_already_present is False
    assert result.was_already_handled is False

    # Verify the queue stats were updated
    metadata = await rq.get_metadata()
    assert metadata.total_request_count == 1
    assert metadata.pending_request_count == 1


async def test_add_duplicate_request(rq: RequestQueue) -> None:
    """Test adding a duplicate request to the queue."""
    # Add a request
    url = 'https://example.com'
    first_result = await rq.add_request(url)

    assert first_result is not None

    # Add the same request again from a queue that doesn't know it, so the storage backend finds the duplicate
    second_result = await RequestQueue(rq._backend, id=rq.id, name=rq.name).add_request(url)

    # Verify the second request was detected as duplicate
    assert second_result is not None
    assert second_result.was_already_present is True
    assert second_result.unique_key == first_result.unique_key

    # Verify the queue stats weren't incremented twice
    metadata = await rq.get_metadata()
    assert metadata.total_request_count == 1
    assert metadata.pending_request_count == 1


async def test_add_requests_batch(rq: RequestQueue) -> None:
    """Test adding multiple requests in a batch."""
    # Create a batch of requests
    urls = [
        'https://example.com/page1',
        'https://example.com/page2',
        'https://example.com/page3',
    ]

    # Add the requests
    await rq.add_requests(urls)

    # Verify the queue stats
    metadata = await rq.get_metadata()
    assert metadata.total_request_count == 3
    assert metadata.pending_request_count == 3


async def test_add_requests_batch_with_forefront(rq: RequestQueue) -> None:
    """Test adding multiple requests in a batch with forefront option."""
    # Add some initial requests
    await rq.add_request('https://example.com/page1')
    await rq.add_request('https://example.com/page2')

    # Add a batch of priority requests at the forefront

    await rq.add_requests(
        [
            'https://example.com/priority1',
            'https://example.com/priority2',
            'https://example.com/priority3',
        ],
        forefront=True,
    )

    # Fetch requests - they should come out in priority order first
    next_request1 = await rq.fetch_next_request()
    assert next_request1 is not None
    assert next_request1.url.startswith('https://example.com/priority')

    next_request2 = await rq.fetch_next_request()
    assert next_request2 is not None
    assert next_request2.url.startswith('https://example.com/priority')

    next_request3 = await rq.fetch_next_request()
    assert next_request3 is not None
    assert next_request3.url.startswith('https://example.com/priority')

    # Now we should get the original requests
    next_request4 = await rq.fetch_next_request()
    assert next_request4 is not None
    assert next_request4.url == 'https://example.com/page1'

    next_request5 = await rq.fetch_next_request()
    assert next_request5 is not None
    assert next_request5.url == 'https://example.com/page2'

    # Queue should be empty now
    next_request6 = await rq.fetch_next_request()
    assert next_request6 is None


async def test_add_requests_with_forefront(rq: RequestQueue) -> None:
    """Test adding requests to the front of the queue."""
    # Add some initial requests
    await rq.add_request('https://example.com/page1')
    await rq.add_request('https://example.com/page2')

    # Add a priority request at the forefront
    await rq.add_request('https://example.com/priority', forefront=True)

    # Fetch the next request - should be the priority one
    next_request = await rq.fetch_next_request()
    assert next_request is not None
    assert next_request.url == 'https://example.com/priority'


async def test_add_request_unprocessed_warns(caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a request the storage backend didn't add is logged as a warning and not added again."""
    rq = await RequestQueue.open(storage_backend=MemoryStorageBackend())
    request = Request.from_url('https://example.com')
    add_batch = AsyncMock(
        return_value=AddRequestsResponse(
            processed_requests=[],
            unprocessed_requests=[UnprocessedRequest(unique_key=request.unique_key, url=request.url)],
        )
    )
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', add_batch)

    try:
        with caplog.at_level(logging.WARNING, logger='crawlee.storages._request_queue'):
            result = await rq.add_request(request)
    finally:
        await rq.drop()

    assert result is None
    add_batch.assert_awaited_once()
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert warnings[0].startswith('Following requests were not added to the request queue:')


async def test_add_requests_mixed_forefront(rq: RequestQueue) -> None:
    """Test the ordering when adding requests with mixed forefront values."""
    # Add normal requests
    await rq.add_request('https://example.com/normal1')
    await rq.add_request('https://example.com/normal2')

    # Add a batch with forefront=True
    await rq.add_requests(
        ['https://example.com/priority1', 'https://example.com/priority2'],
        forefront=True,
    )

    # Add another normal request
    await rq.add_request('https://example.com/normal3')

    # Add another priority request
    await rq.add_request('https://example.com/priority3', forefront=True)

    # The expected order should be:
    # 1. priority3 (most recent forefront)
    # 2. priority1 (from batch, forefront)
    # 3. priority2 (from batch, forefront)
    # 4. normal1 (oldest normal)
    # 5. normal2
    # 6. normal3 (newest normal)

    requests = []
    while True:
        req = await rq.fetch_next_request()
        if req is None:
            break
        requests.append(req)
        await rq.mark_request_as_handled(req)

    assert len(requests) == 6
    assert requests[0].url == 'https://example.com/priority3'

    # The next two should be from the forefront batch (exact order within batch may vary)
    batch_urls = {requests[1].url, requests[2].url}
    assert 'https://example.com/priority1' in batch_urls
    assert 'https://example.com/priority2' in batch_urls

    # Then the normal requests in order
    assert requests[3].url == 'https://example.com/normal1'
    assert requests[4].url == 'https://example.com/normal2'
    assert requests[5].url == 'https://example.com/normal3'


@pytest.mark.parametrize(
    ('forefront', 'expected_order'),
    [
        pytest.param(False, list(range(8)), id='regular'),
        pytest.param(True, list(reversed(range(8))), id='forefront'),
    ],
)
async def test_batch_fetched_in_order_added(rq: RequestQueue, *, forefront: bool, expected_order: list[int]) -> None:
    """Test that a batch is fetched in the order it was added, and a forefront batch in reverse order."""
    await rq.add_requests([f'https://example.com/{i}' for i in range(8)], forefront=forefront)

    fetched_urls = []
    while (request := await rq.fetch_next_request()) is not None:
        fetched_urls.append(request.url)
        await rq.mark_request_as_handled(request)

    assert fetched_urls == [f'https://example.com/{i}' for i in expected_order]


async def test_forefront_readd_moves_to_front(rq: RequestQueue) -> None:
    """Test that a forefront add of queued requests moves them to the front without queuing them twice."""
    await rq.add_requests([f'https://example.com/{i}' for i in range(3)])

    await rq.add_requests(['https://example.com/0', 'https://example.com/1'], forefront=True)

    fetched_urls = []
    while (request := await rq.fetch_next_request()) is not None:
        fetched_urls.append(request.url)
        await rq.mark_request_as_handled(request)

    assert fetched_urls == ['https://example.com/1', 'https://example.com/0', 'https://example.com/2']


@pytest.mark.parametrize(
    'forefront',
    [
        pytest.param(False, id='regular'),
        pytest.param(True, id='forefront'),
    ],
)
async def test_readd_keeps_queued_request_data(rq: RequestQueue, *, forefront: bool) -> None:
    """Test that adding a queued request again keeps the data it was queued with."""
    await rq.add_request(Request.from_url('https://example.com/page', user_data={'version': 1}))

    # This queue doesn't know the request, so the storage backend gets the second add.
    other_rq = RequestQueue(rq._backend, id=rq.id, name=rq.name)
    changed_request = Request.from_url('https://example.com/page', user_data={'version': 2})
    await other_rq.add_request(changed_request, forefront=forefront)

    fetched = await rq.fetch_next_request()
    assert fetched is not None
    assert fetched.user_data['version'] == 1


async def test_readd_sends_only_new_requests(rq: RequestQueue, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that known requests are left out before batching, so a new one is in the first batch."""
    known_urls = ['https://example.com/1', 'https://example.com/2']
    await rq.add_requests(known_urls)
    add_batch = AsyncMock(wraps=rq._backend.add_batch_of_requests)
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', add_batch)
    new_request = Request.from_url('https://example.com/new')

    await rq.add_requests([*known_urls, new_request], batch_size=1)

    add_batch.assert_awaited_once_with([new_request], forefront=False)


@pytest.mark.parametrize(
    'handled',
    [
        pytest.param(False, id='new'),
        pytest.param(True, id='handled-before'),
    ],
)
async def test_readd_returns_known_request(*, handled: bool) -> None:
    """Test that adding a known request returns its ID and state without calling the backend again."""
    request = Request.from_url('https://example.com')
    added = ProcessedRequest(
        id='request-id', unique_key=request.unique_key, was_already_present=handled, was_already_handled=handled
    )
    backend = create_autospec(RequestQueueBackend, instance=True, spec_set=True)
    backend.add_batch_of_requests.return_value = AddRequestsResponse(
        processed_requests=[added], unprocessed_requests=[]
    )
    rq = RequestQueue(backend, id='test', name=None)

    assert await rq.add_request(request) == added
    assert await rq.add_request(request) == added.model_copy(update={'was_already_present': True})
    backend.add_batch_of_requests.assert_awaited_once()


@pytest.mark.parametrize(
    'forefront',
    [
        pytest.param(False, id='regular'),
        pytest.param(True, id='forefront'),
    ],
)
async def test_readd_handled_skips_backend(
    rq: RequestQueue, monkeypatch: pytest.MonkeyPatch, *, forefront: bool
) -> None:
    """Test that adding a request that the queue marked as handled reports that without calling the backend."""
    await rq.add_request('https://example.com')
    request = await rq.fetch_next_request()
    assert request is not None
    await rq.mark_request_as_handled(request)
    add_batch = AsyncMock(wraps=rq._backend.add_batch_of_requests)
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', add_batch)

    processed = await rq.add_request('https://example.com', forefront=forefront)

    assert processed is not None
    assert processed.was_already_present is True
    assert processed.was_already_handled is True
    add_batch.assert_not_awaited()


async def test_forefront_readd_updates_known() -> None:
    """Test that a forefront add of a request that another client handled leaves it known as handled."""
    rq = await RequestQueue.open(storage_backend=MemoryStorageBackend())
    await rq.add_request('https://example.com')
    other_rq = RequestQueue(rq._backend, id=rq.id, name=rq.name)
    request = await other_rq.fetch_next_request()
    assert request is not None
    await other_rq.mark_request_as_handled(request)

    await rq.add_request('https://example.com', forefront=True)
    processed = await rq.add_request('https://example.com')

    assert processed is not None
    assert processed.was_already_handled is True


async def test_unprocessed_request_sent_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a request that the backend didn't add is sent to it again."""
    rq = await RequestQueue.open(storage_backend=MemoryStorageBackend())
    request = Request.from_url('https://example.com')
    rejected = AddRequestsResponse(
        processed_requests=[],
        unprocessed_requests=[UnprocessedRequest(unique_key=request.unique_key, url=request.url)],
    )

    with monkeypatch.context() as m:
        m.setattr(rq._backend, 'add_batch_of_requests', AsyncMock(return_value=rejected))
        assert await rq.add_request(request) is None

    processed = await rq.add_request(request)

    assert processed is not None
    assert processed.was_already_present is False


async def test_late_add_keeps_handled_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that an add answered before a mark, but returning after it, leaves the request known as handled."""
    opened_rq = await RequestQueue.open(storage_backend=MemoryStorageBackend())
    await opened_rq.add_request('https://example.com')
    # This queue doesn't know the request, so the storage backend gets the late add.
    rq = RequestQueue(opened_rq._backend, id=opened_rq.id, name=opened_rq.name)
    request = await rq.fetch_next_request()
    assert request is not None
    add_batch = rq._backend.add_batch_of_requests
    answered = asyncio.Event()
    marked = asyncio.Event()

    async def answer_and_wait_for_mark(*args: Any, **kwargs: Any) -> AddRequestsResponse:
        response = await add_batch(*args, **kwargs)
        answered.set()
        await marked.wait()
        return response

    add_batch_mock = AsyncMock(side_effect=answer_and_wait_for_mark)
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', add_batch_mock)
    late_add = asyncio.create_task(rq.add_request('https://example.com'))
    await asyncio.wait_for(answered.wait(), timeout=5)
    await rq.mark_request_as_handled(request)
    marked.set()
    await late_add

    processed = await rq.add_request('https://example.com')

    assert processed is not None
    assert processed.was_already_handled is True
    add_batch_mock.assert_awaited_once()


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(TimeoutError(), id='error'),
        pytest.param(asyncio.CancelledError(), id='cancelled-error'),
        pytest.param(None, id='none-returned'),
    ],
)
async def test_readd_after_failed_mark(monkeypatch: pytest.MonkeyPatch, error: BaseException | None) -> None:
    """Test that after a mark that took effect but failed, an add gets the state from the backend."""
    rq = await RequestQueue.open(storage_backend=MemoryStorageBackend())
    await rq.add_request('https://example.com')
    request = await rq.fetch_next_request()
    assert request is not None
    mark_request_as_handled = rq._backend.mark_request_as_handled

    async def mark_and_fail(marked_request: Request) -> None:
        await mark_request_as_handled(marked_request)
        if error is not None:
            raise error

    monkeypatch.setattr(rq._backend, 'mark_request_as_handled', AsyncMock(side_effect=mark_and_fail))
    with nullcontext() if error is None else pytest.raises(type(error)):
        assert await rq.mark_request_as_handled(request) is None

    processed = await rq.add_request('https://example.com')

    assert processed is not None
    assert processed.was_already_handled is True


async def test_reclaim_handled_updates_known() -> None:
    """Test that a handled request is known as unhandled, with the same ID, once the backend takes it back."""
    request = Request.from_url('https://example.com')
    handled = ProcessedRequest(
        id='request-id', unique_key=request.unique_key, was_already_present=True, was_already_handled=True
    )
    backend = create_autospec(RequestQueueBackend, instance=True, spec_set=True)
    backend.mark_request_as_handled.return_value = handled
    # The state from before the reclaim, as the Apify platform reports it.
    backend.reclaim_request.return_value = handled
    queued = handled.model_copy(update={'was_already_handled': False})
    backend.add_batch_of_requests.return_value = AddRequestsResponse(
        processed_requests=[queued], unprocessed_requests=[]
    )
    rq = RequestQueue(backend, id='test', name=None)

    await rq.mark_request_as_handled(request)
    assert await rq.add_request(request, forefront=True) == handled

    await rq.reclaim_request(request)
    assert await rq.add_request(request) == queued
    backend.add_batch_of_requests.assert_not_awaited()

    await rq.add_request(request, forefront=True)
    backend.add_batch_of_requests.assert_awaited_once_with([request], forefront=True)


async def test_failed_reclaim_forgets_handled() -> None:
    """Test that after a failed reclaim of a handled request, a forefront add reaches the backend."""
    request = Request.from_url('https://example.com')
    handled = ProcessedRequest(unique_key=request.unique_key, was_already_present=True, was_already_handled=True)
    backend = create_autospec(RequestQueueBackend, instance=True, spec_set=True)
    backend.mark_request_as_handled.return_value = handled
    backend.reclaim_request.return_value = None
    backend.add_batch_of_requests.return_value = AddRequestsResponse(
        processed_requests=[handled], unprocessed_requests=[]
    )
    rq = RequestQueue(backend, id='test', name=None)

    await rq.mark_request_as_handled(request)
    await rq.reclaim_request(request)
    await rq.add_request(request, forefront=True)

    backend.add_batch_of_requests.assert_awaited_once_with([request], forefront=True)


async def test_oldest_known_request_forgotten(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that over the limit the queue forgets the request that was added least recently."""
    monkeypatch.setattr('crawlee.storages._request_queue._MAX_KNOWN_REQUESTS', 2)
    rq = await RequestQueue.open(storage_backend=MemoryStorageBackend())
    for path in ['menu', 'old', 'menu', 'new']:
        await rq.add_request(f'https://example.com/{path}')
    add_batch = AsyncMock(wraps=rq._backend.add_batch_of_requests)
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', add_batch)

    await rq.add_request('https://example.com/menu')
    add_batch.assert_not_awaited()

    await rq.add_request('https://example.com/old')
    add_batch.assert_awaited_once()


async def test_forefront_readd_skips_in_progress(rq: RequestQueue) -> None:
    """Test that a forefront add of a request in progress doesn't queue it again."""
    await rq.add_requests([f'https://example.com/{i}' for i in range(3)])

    in_progress = await rq.fetch_next_request()
    assert in_progress is not None

    processed = await rq.add_request(in_progress, forefront=True)
    assert processed is not None
    assert processed.was_already_present is True
    assert processed.was_already_handled is False

    await rq.mark_request_as_handled(in_progress)

    fetched_urls = []
    while (request := await rq.fetch_next_request()) is not None:
        fetched_urls.append(request.url)
        await rq.mark_request_as_handled(request)

    assert fetched_urls == ['https://example.com/1', 'https://example.com/2']

    metadata = await rq.get_metadata()
    assert metadata.total_request_count == 3
    assert metadata.pending_request_count == 0
    assert metadata.handled_request_count == 3


async def test_fetch_next_request_and_mark_handled(rq: RequestQueue) -> None:
    """Test fetching and marking requests as handled."""
    # Add some requests
    await rq.add_request('https://example.com/page1')
    await rq.add_request('https://example.com/page2')

    # Fetch first request
    request1 = await rq.fetch_next_request()
    assert request1 is not None
    assert request1.url == 'https://example.com/page1'

    # Mark the request as handled
    result = await rq.mark_request_as_handled(request1)
    assert result is not None
    assert result.was_already_handled is True

    # Fetch next request
    request2 = await rq.fetch_next_request()
    assert request2 is not None
    assert request2.url == 'https://example.com/page2'

    # Mark the second request as handled
    await rq.mark_request_as_handled(request2)

    # Verify counts
    metadata = await rq.get_metadata()
    assert metadata.total_request_count == 2
    assert metadata.handled_request_count == 2
    assert metadata.pending_request_count == 0

    # Verify queue is empty
    empty_request: Request | None = await rq.fetch_next_request()
    assert empty_request is None


async def test_get_request_by_id(rq: RequestQueue) -> None:
    """Test retrieving a request by its ID."""
    # Add a request
    added_result = await rq.add_request('https://example.com')

    assert added_result is not None

    unique_key = added_result.unique_key

    # Retrieve the request by ID
    retrieved_request = await rq.get_request(unique_key)
    assert retrieved_request is not None
    assert retrieved_request.unique_key == unique_key
    assert retrieved_request.url == 'https://example.com'


async def test_get_non_existent_request(rq: RequestQueue, caplog: pytest.LogCaptureFixture) -> None:
    """Test retrieving a request that doesn't exist, which logs no warning."""
    with caplog.at_level(logging.WARNING):
        non_existent_request = await rq.get_request('non-existent-id')

    assert non_existent_request is None
    assert [record.message for record in caplog.records] == []


async def test_reclaim_request(rq: RequestQueue) -> None:
    """Test reclaiming a request that failed processing."""
    # Add a request
    await rq.add_request('https://example.com')

    # Fetch the request
    request = await rq.fetch_next_request()
    assert request is not None

    # Reclaim the request
    result = await rq.reclaim_request(request)
    assert result is not None
    assert result.was_already_handled is False

    # Verify we can fetch it again
    reclaimed_request = await rq.fetch_next_request()
    assert reclaimed_request is not None
    assert reclaimed_request.unique_key == request.unique_key
    assert reclaimed_request.url == 'https://example.com'


async def test_reclaim_request_with_forefront(rq: RequestQueue) -> None:
    """Test reclaiming a request to the front of the queue."""
    # Add requests
    await rq.add_request('https://example.com/first')
    await rq.add_request('https://example.com/second')

    # Fetch the first request
    first_request = await rq.fetch_next_request()
    assert first_request is not None
    assert first_request.url == 'https://example.com/first'

    # Reclaim it to the forefront
    await rq.reclaim_request(first_request, forefront=True)

    # The reclaimed request should be returned first (before the second request)
    next_request = await rq.fetch_next_request()
    assert next_request is not None
    assert next_request.url == 'https://example.com/first'


async def test_record_pacing_signal_is_refused(rq: RequestQueue) -> None:
    """Test that a plain queue refuses a pacing signal, since it doesn't pace its dispatch."""
    assert rq.record_pacing_signal(RateLimitedSignal('https://example.com')) is False


async def test_check_readiness(rq: RequestQueue) -> None:
    """Test that the readiness follows a request from adding to handling."""
    assert (await rq.check_readiness()).status == 'finished'

    await rq.add_request('https://example.com')
    assert (await rq.check_readiness()).status == 'ready'

    request = await rq.fetch_next_request()
    assert request is not None

    # Nothing to fetch, but the request is still in progress.
    assert (await rq.check_readiness()).status == 'waiting'

    await rq.mark_request_as_handled(request)
    assert (await rq.check_readiness()).status == 'finished'


async def test_readiness_waits_for_background_adds(rq: RequestQueue) -> None:
    """Test that a drained queue waits while a batch is still being added in the background."""
    release = asyncio.Event()
    add_batch = rq._backend.add_batch_of_requests

    async def add_batch_after_release(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        if requests[0].url == 'https://example.com/2':
            await release.wait()
        return await add_batch(requests, forefront=forefront)

    with patch.object(rq._backend, 'add_batch_of_requests', side_effect=add_batch_after_release):
        await rq.add_requests(['https://example.com/1', 'https://example.com/2'], batch_size=1)

        request = await rq.fetch_next_request()
        assert request is not None
        await rq.mark_request_as_handled(request)
        assert (await rq.check_readiness()).status == 'waiting'

        release.set()
        readiness = await poll_until_condition(rq.check_readiness, lambda readiness: readiness.status == 'ready')
        assert readiness.status == 'ready'


async def test_empty_fetch_yields(rq: RequestQueue) -> None:
    """Test that a fetch from an empty queue lets other tasks run."""
    ran = asyncio.Event()
    asyncio.get_running_loop().call_soon(ran.set)

    assert await rq.fetch_next_request() is None
    assert ran.is_set()


@pytest.mark.parametrize(
    ('wait_for_all'),
    [
        pytest.param(True, id='wait-for-all'),
        pytest.param(False, id='do-not-wait-for-all'),
    ],
)
async def test_add_requests_wait_for_all(
    rq: RequestQueue,
    *,
    wait_for_all: bool,
) -> None:
    """Test adding requests with wait_for_all_requests_to_be_added option."""
    urls = [f'https://example.com/{i}' for i in range(15)]

    # Add requests without waiting
    await rq.add_requests(
        urls,
        batch_size=5,
        wait_for_all_requests_to_be_added=wait_for_all,
        wait_time_between_batches=timedelta(milliseconds=50),
    )

    if not wait_for_all:
        # Wait for background tasks to complete.
        await poll_until_condition(rq.get_total_count, lambda count: count >= 15)

    # Verify all requests were added
    assert await rq.get_total_count() == 15


@pytest.mark.parametrize(
    'error_type',
    [
        pytest.param(RuntimeError, id='runtime-error'),
        pytest.param(TimeoutError, id='timeout-error'),
    ],
)
async def test_add_requests_batch_error_raises(
    rq: RequestQueue, monkeypatch: pytest.MonkeyPatch, error_type: type[Exception]
) -> None:
    """Test that a failed batch raises and stops the later batches when the caller waits for all of them."""
    error = error_type('Adding failed')
    add_batch = rq._backend.add_batch_of_requests

    async def fail_second_batch(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        if requests[0].url == 'https://example.com/2':
            raise error
        return await add_batch(requests, forefront=forefront)

    urls = [f'https://example.com/{i}' for i in range(1, 4)]

    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', fail_second_batch)

    with pytest.raises(error_type) as exc_info:
        await rq.add_requests(
            urls, batch_size=1, wait_time_between_batches=timedelta(0), wait_for_all_requests_to_be_added=True
        )

    assert exc_info.value is error
    assert await rq.get_total_count() == 1


@pytest.mark.parametrize(
    'stray_cancel',
    [
        pytest.param(False, id='error'),
        pytest.param(True, id='stray-cancel'),
    ],
)
async def test_add_requests_batch_error_logged(
    rq: RequestQueue, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch, *, stray_cancel: bool
) -> None:
    """Test that a batch failing in the background, also by a stray `CancelledError`, is logged and the rest added."""
    add_batch = rq._backend.add_batch_of_requests

    async def fail_second_batch(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        if requests[0].url == 'https://example.com/2':
            if stray_cancel:
                # Raises a `CancelledError`, although nothing cancelled the task of the batch.
                cancelled = asyncio.get_running_loop().create_future()
                cancelled.cancel()
                await cancelled
            raise RuntimeError('Adding failed')
        return await add_batch(requests, forefront=forefront)

    urls = [f'https://example.com/{i}' for i in range(1, 4)]
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', fail_second_batch)

    with caplog.at_level(logging.ERROR, logger='crawlee.storages._request_queue'):
        await rq.add_requests(urls, batch_size=1, wait_time_between_batches=timedelta(0))
        total_count = await poll_until_condition(rq.get_total_count, lambda count: count == 2)

    assert total_count == 2
    error_records = [record for record in caplog.records if record.name == 'crawlee.storages._request_queue']
    assert len(error_records) == 1
    assert error_records[0].getMessage() == 'Failed to add a batch of requests to the request queue in the background'
    assert error_records[0].exc_info is not None


async def test_add_requests_stray_cancel_raises(rq: RequestQueue, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a stray `CancelledError` in a background batch raises as an error when the caller waits for it."""
    add_batch = rq._backend.add_batch_of_requests

    async def cancel_second_batch(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        if requests[0].url == 'https://example.com/2':
            # Raises a `CancelledError`, although nothing cancelled the task of the batch.
            cancelled = asyncio.get_running_loop().create_future()
            cancelled.cancel()
            await cancelled
        return await add_batch(requests, forefront=forefront)

    urls = [f'https://example.com/{i}' for i in range(1, 4)]
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', cancel_second_batch)

    with pytest.raises(RuntimeError) as exc_info:
        await rq.add_requests(
            urls, batch_size=1, wait_time_between_batches=timedelta(0), wait_for_all_requests_to_be_added=True
        )

    assert isinstance(exc_info.value.__cause__, asyncio.CancelledError)
    assert await rq.get_total_count() == 1


async def test_add_requests_cancel_not_lost(
    rq: RequestQueue, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a cancelled wait cancels the batches and still raises, even if a batch swallows the cancel."""
    started = asyncio.Event()
    add_batch = rq._backend.add_batch_of_requests

    async def swallow_cancel(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        if requests[0].url == 'https://example.com/2':
            started.set()
            with suppress(asyncio.CancelledError):
                await asyncio.Event().wait()
        return await add_batch(requests, forefront=forefront)

    urls = ['https://example.com/1', 'https://example.com/2']

    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', swallow_cancel)

    with caplog.at_level(logging.WARNING, logger='crawlee.storages._request_queue'):
        task = asyncio.create_task(
            rq.add_requests(
                urls, batch_size=1, wait_time_between_batches=timedelta(0), wait_for_all_requests_to_be_added=True
            )
        )
        # Capped, as a batch that never starts would block the test forever.
        await asyncio.wait_for(started.wait(), timeout=5)
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            # Capped, as a batch the cancel doesn't reach would block the wait forever.
            await asyncio.wait_for(task, timeout=5)

    assert 'Asyncio wait was cancelled; canceling unfinished tasks.' in caplog.messages
    # Only the cancel could wake the blocked batch.
    assert await rq.get_total_count() == 2


async def test_add_requests_zero_timeout_cancels(
    rq: RequestQueue, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a zero wait timeout cancels the batches still being added."""
    add_batch = rq._backend.add_batch_of_requests

    async def block_second_batch(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        if requests[0].url == 'https://example.com/2':
            await asyncio.Event().wait()
        return await add_batch(requests, forefront=forefront)

    urls = [f'https://example.com/{i}' for i in range(1, 4)]

    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', block_second_batch)

    with caplog.at_level(logging.WARNING, logger='crawlee.storages._request_queue'):
        # Capped, as a zero timeout taken for no limit would wait for the blocked batch forever.
        await asyncio.wait_for(
            rq.add_requests(
                urls,
                batch_size=1,
                wait_time_between_batches=timedelta(0),
                wait_for_all_requests_to_be_added=True,
                wait_for_all_requests_to_be_added_timeout=timedelta(0),
            ),
            timeout=5,
        )

    request = await rq.fetch_next_request()
    assert request is not None
    await rq.mark_request_as_handled(request)

    # A batch still being added would keep the queue waiting.
    assert (await rq.check_readiness()).status == 'finished'
    assert 'Waiting timeout reached; canceling unfinished tasks.' in caplog.messages


@pytest.mark.parametrize(
    ('raise_on_cancel', 'expected_count'),
    [
        pytest.param(True, 1, id='backend-raises-on-cancel'),
        pytest.param(False, 2, id='backend-swallows-cancel'),
    ],
)
async def test_add_requests_cancelled_task_stops(
    rq: RequestQueue, monkeypatch: pytest.MonkeyPatch, *, raise_on_cancel: bool, expected_count: int
) -> None:
    """Test that cancelled background batches stop, even if the backend swallows the cancel or raises on it."""
    started = asyncio.Event()
    add_batch = rq._backend.add_batch_of_requests

    async def block_second_batch(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        if requests[0].url == 'https://example.com/2':
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                if raise_on_cancel:
                    raise RuntimeError('Connection lost') from None
        return await add_batch(requests, forefront=forefront)

    urls = [f'https://example.com/{i}' for i in range(1, 4)]

    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', block_second_batch)

    await rq.add_requests(urls, batch_size=1, wait_time_between_batches=timedelta(0))
    # Capped, as a batch that never starts would block the test forever.
    await asyncio.wait_for(started.wait(), timeout=5)
    (batches_task,) = rq._add_requests_tasks
    batches_task.cancel()
    await asyncio.wait((batches_task,))

    # The third batch is never added.
    assert await rq.get_total_count() == expected_count


@pytest.mark.parametrize(
    ('wait_timeout', 'cancel_caller', 'expected_error'),
    [
        pytest.param(timedelta(seconds=0.1), False, None, id='wait-timeout'),
        pytest.param(None, True, asyncio.CancelledError, id='caller-cancelled'),
    ],
)
async def test_add_requests_cancel_error_logged(
    rq: RequestQueue,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    wait_timeout: timedelta | None,
    *,
    cancel_caller: bool,
    expected_error: type[BaseException] | None,
) -> None:
    """Test that an error the backend raises on the cancel of the batches is logged, and the wait ends as it would."""
    error = RuntimeError('Connection lost')
    add_batch = rq._backend.add_batch_of_requests

    async def raise_on_cancel(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        if requests[0].url == 'https://example.com/2':
            if cancel_caller:
                caller.cancel()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                raise error from None
        return await add_batch(requests, forefront=forefront)

    urls = [f'https://example.com/{i}' for i in range(1, 4)]

    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', raise_on_cancel)

    with caplog.at_level(logging.ERROR, logger='crawlee.storages._request_queue'):
        caller = asyncio.create_task(
            rq.add_requests(
                urls,
                batch_size=1,
                wait_time_between_batches=timedelta(0),
                wait_for_all_requests_to_be_added=True,
                wait_for_all_requests_to_be_added_timeout=wait_timeout,
            )
        )

        with pytest.raises(expected_error) if expected_error else nullcontext():
            # Capped, as a batch the cancel doesn't reach would block the wait forever.
            await asyncio.wait_for(caller, timeout=5)

    error_records = [record for record in caplog.records if record.name == 'crawlee.storages._request_queue']
    assert len(error_records) == 1
    assert [record.exc_info[1] for record in error_records if record.exc_info] == [error]


async def test_add_requests_cleanup_cancel_raises(
    rq: RequestQueue, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a cancel of the caller during the cleanup after a timeout is raised, and a later batch error logged."""
    cleaning_up = asyncio.Event()
    release = asyncio.Event()
    error = RuntimeError('Connection lost')
    add_batch = rq._backend.add_batch_of_requests

    async def slow_cleanup(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        if requests[0].url == 'https://example.com/2':
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cleaning_up.set()
                await release.wait()
                raise error from None
        return await add_batch(requests, forefront=forefront)

    urls = ['https://example.com/1', 'https://example.com/2']

    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', slow_cleanup)

    with caplog.at_level(logging.ERROR, logger='crawlee.storages._request_queue'):
        caller = asyncio.create_task(
            rq.add_requests(
                urls,
                batch_size=1,
                wait_time_between_batches=timedelta(0),
                wait_for_all_requests_to_be_added=True,
                wait_for_all_requests_to_be_added_timeout=timedelta(seconds=0.1),
            )
        )
        try:
            # Capped, as a batch the timeout doesn't cancel would never start its cleanup.
            await asyncio.wait_for(cleaning_up.wait(), timeout=5)
            (batches_task,) = rq._add_requests_tasks
            caller.cancel()
            # Capped, as a caller that waits out the cleanup would block until the release below.
            await asyncio.wait((caller,), timeout=5)

            assert caller.cancelled()
        finally:
            # A batch left in its cleanup would block the end of the event loop.
            release.set()

        await asyncio.wait((batches_task,))

    error_records = [record for record in caplog.records if record.name == 'crawlee.storages._request_queue']
    assert len(error_records) == 1
    assert [record.exc_info[1] for record in error_records if record.exc_info] == [error]


async def test_add_requests_same_tick_error_logged(
    rq: RequestQueue, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a batch failing in the same tick as the caller is cancelled is logged, even after a second cancel."""
    error = RuntimeError('Adding failed')
    add_batch = rq._backend.add_batch_of_requests

    async def fail_and_cancel_caller(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        if requests[0].url == 'https://example.com/2':
            caller.cancel()
            # Lands while the caller waits for the batches it cancels.
            asyncio.get_running_loop().call_soon(caller.cancel)
            raise error
        return await add_batch(requests, forefront=forefront)

    urls = ['https://example.com/1', 'https://example.com/2']

    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', fail_and_cancel_caller)

    with caplog.at_level(logging.ERROR, logger='crawlee.storages._request_queue'):
        caller = asyncio.create_task(
            rq.add_requests(
                urls, batch_size=1, wait_time_between_batches=timedelta(0), wait_for_all_requests_to_be_added=True
            )
        )

        with pytest.raises(asyncio.CancelledError):
            await caller

    error_records = [record for record in caplog.records if record.name == 'crawlee.storages._request_queue']
    assert len(error_records) == 1
    assert [record.exc_info[1] for record in error_records if record.exc_info] == [error]


async def test_add_requests_eager_factory_adds_all(rq: RequestQueue) -> None:
    """Test that every batch is added when the event loop starts tasks eagerly."""
    if sys.version_info < (3, 12):
        pytest.skip('`asyncio.eager_task_factory` was added in Python 3.12.')

    urls = [f'https://example.com/{i}' for i in range(1, 4)]
    loop = asyncio.get_running_loop()
    original_task_factory = loop.get_task_factory()
    loop.set_task_factory(asyncio.eager_task_factory)

    try:
        await rq.add_requests(
            urls, batch_size=1, wait_time_between_batches=timedelta(0), wait_for_all_requests_to_be_added=True
        )
    finally:
        loop.set_task_factory(original_task_factory)

    assert await rq.get_total_count() == 3


@pytest.mark.parametrize(
    'batch_size',
    [
        pytest.param(0, id='zero'),
        pytest.param(-1, id='negative'),
    ],
)
async def test_batch_size_below_one_raises(rq: RequestQueue, monkeypatch: pytest.MonkeyPatch, batch_size: int) -> None:
    """Test that a `batch_size` below 1 raises before any request is added."""
    add_batch = AsyncMock(wraps=rq._backend.add_batch_of_requests)
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', add_batch)

    with pytest.raises(ValueError, match='at least 1'):
        await rq.add_requests(['https://example.com/1', 'https://example.com/2'], batch_size=batch_size)

    add_batch.assert_not_awaited()


@pytest.mark.parametrize(
    ('batch_size', 'known'),
    [
        pytest.param(1, False, id='batch-per-request'),
        pytest.param(1000, False, id='one-batch'),
        pytest.param(1000, True, id='known-request'),
    ],
)
async def test_add_requests_stops_at_max_new(rq: RequestQueue, batch_size: int, *, known: bool) -> None:
    """Test that only `max_new_requests` new requests are added, stored ones don't count, and the rest is returned."""
    await rq.add_request('https://example.com/stored')
    if not known:
        # This queue doesn't know the stored request, so the storage backend tells that it isn't new.
        rq = RequestQueue(rq._backend, id=rq.id, name=rq.name)
    urls = ['https://example.com/stored', 'https://example.com/1', 'https://example.com/2', 'https://example.com/3']

    result = await rq.add_requests(
        urls,
        batch_size=batch_size,
        wait_time_between_batches=timedelta(0),
        wait_for_all_requests_to_be_added=True,
        max_new_requests=2,
    )

    assert {request.unique_key: request.was_already_present for request in result.processed_requests} == {
        'https://example.com/stored': True,
        'https://example.com/1': False,
        'https://example.com/2': False,
    }
    assert [request.url for request in result.requests_over_limit] == ['https://example.com/3']
    assert await rq.get_total_count() == 3


@pytest.mark.parametrize(
    ('deferred', 'forefront'),
    [
        pytest.param(False, False, id='added-right-away'),
        pytest.param(True, False, id='deferred'),
        pytest.param(True, True, id='deferred-forefront'),
    ],
)
async def test_known_requests_not_over_limit(
    monkeypatch: pytest.MonkeyPatch, *, deferred: bool, forefront: bool
) -> None:
    """Test that once the limit is used up, only the unknown requests are over it, without a storage backend call."""
    rq = await RequestQueue.open(storage_backend=MemoryStorageBackend())
    await rq.add_request('https://example.com/known')
    urls = ['https://example.com/new', 'https://example.com/known', 'https://example.com/just-added']

    with StorageTransaction(defer_request_queue_adds=True).activate() if deferred else nullcontext():
        await rq.add_request('https://example.com/just-added')
        add_batch = AsyncMock(wraps=rq._backend.add_batch_of_requests)
        monkeypatch.setattr(rq._backend, 'add_batch_of_requests', add_batch)
        get_request = AsyncMock(wraps=rq._backend.get_request)
        monkeypatch.setattr(rq._backend, 'get_request', get_request)

        result = await rq.add_requests(urls, forefront=forefront, max_new_requests=0)

    assert [(request.unique_key, request.was_already_present) for request in result.processed_requests] == [
        ('https://example.com/known', True),
        ('https://example.com/just-added', True),
    ]
    assert [request.url for request in result.requests_over_limit] == ['https://example.com/new']
    add_batch.assert_not_awaited()
    get_request.assert_not_awaited()


@pytest.mark.parametrize(
    ('max_new_requests', 'over_limit'),
    [
        pytest.param(0, ['https://example.com/new-1', 'https://example.com/new-2'], id='limit-used-up'),
        pytest.param(1, ['https://example.com/new-2'], id='room-for-one'),
    ],
)
async def test_forefront_moves_known_past_limit(rq: RequestQueue, max_new_requests: int, over_limit: list[str]) -> None:
    """Test that a forefront add moves every known request to the front, whatever `max_new_requests` leaves."""
    known_urls = ['https://example.com/known-1', 'https://example.com/known-2']
    await rq.add_requests(['https://example.com/first', *known_urls])

    result = await rq.add_requests(
        ['https://example.com/new-1', known_urls[0], 'https://example.com/new-2', known_urls[1]],
        forefront=True,
        batch_size=1,
        wait_time_between_batches=timedelta(0),
        wait_for_all_requests_to_be_added=True,
        max_new_requests=max_new_requests,
    )

    assert [request.url for request in result.requests_over_limit] == over_limit
    present_keys = {request.unique_key for request in result.processed_requests if request.was_already_present}
    assert present_keys == set(known_urls)
    fetched_urls = []
    while request := await rq.fetch_next_request():
        fetched_urls.append(request.url)
    assert len(fetched_urls) == 3 + max_new_requests
    assert fetched_urls[-1] == 'https://example.com/first'


async def test_forefront_past_limit_without_wait(rq: RequestQueue) -> None:
    """Test that a call that doesn't wait leaves known requests out of those over the limit and moves them later."""
    known_urls = ['https://example.com/known-1', 'https://example.com/known-2']
    await rq.add_requests(['https://example.com/first', *known_urls])

    result = await rq.add_requests(
        ['https://example.com/new', *known_urls],
        forefront=True,
        batch_size=1,
        wait_time_between_batches=timedelta(0),
        max_new_requests=0,
    )

    assert [request.unique_key for request in result.processed_requests] == known_urls[:1]
    assert [request.url for request in result.requests_over_limit] == ['https://example.com/new']
    await poll_until_condition(lambda: not rq._add_requests_tasks)
    request = await rq.fetch_next_request()
    assert request is not None
    assert request.url == known_urls[1]


async def test_unreached_limit_keeps_forefront_order(rq: RequestQueue) -> None:
    """Test that with `max_new_requests` that isn't reached, a forefront add orders new and known requests as given."""
    await rq.add_requests(['https://example.com/first', 'https://example.com/known'])

    await rq.add_requests(
        ['https://example.com/new-1', 'https://example.com/known', 'https://example.com/new-2'],
        forefront=True,
        wait_time_between_batches=timedelta(0),
        wait_for_all_requests_to_be_added=True,
        max_new_requests=10,
    )

    fetched_urls = []
    while request := await rq.fetch_next_request():
        fetched_urls.append(request.url)
    # The last request added to the front is fetched first.
    assert fetched_urls == [
        'https://example.com/new-2',
        'https://example.com/known',
        'https://example.com/new-1',
        'https://example.com/first',
    ]


@pytest.mark.parametrize(
    'eager_tasks',
    [
        pytest.param(False, id='default-task-factory'),
        pytest.param(True, id='eager-task-factory'),
    ],
)
async def test_add_requests_reports_first_batch(rq: RequestQueue, *, eager_tasks: bool) -> None:
    """Test that the result covers only the first batch when the call doesn't wait for every batch."""
    if eager_tasks and sys.version_info < (3, 12):
        pytest.skip('`asyncio.eager_task_factory` was added in Python 3.12.')

    urls = [f'https://example.com/{i}' for i in range(4)]
    loop = asyncio.get_running_loop()
    original_task_factory = loop.get_task_factory()
    if eager_tasks:
        loop.set_task_factory(asyncio.eager_task_factory)

    try:
        result = await rq.add_requests(urls, batch_size=2, wait_time_between_batches=timedelta(0), max_new_requests=3)
    finally:
        loop.set_task_factory(original_task_factory)

    await poll_until_condition(lambda: not rq._add_requests_tasks)
    assert await rq.get_total_count() == 3
    assert {request.unique_key for request in result.processed_requests} == set(urls[:2])
    assert result.requests_over_limit == []


async def test_add_requests_result_after_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that after the wait times out, the result covers every batch added until then."""
    rq = await RequestQueue.open(storage_backend=MemoryStorageBackend())
    add_batch = rq._backend.add_batch_of_requests

    async def block_third_batch(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        if requests[0].url == 'https://example.com/3':
            await asyncio.Event().wait()
        return await add_batch(requests, forefront=forefront)

    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', AsyncMock(side_effect=block_third_batch))

    result = await rq.add_requests(
        [f'https://example.com/{i}' for i in range(1, 6)],
        batch_size=1,
        wait_time_between_batches=timedelta(0),
        wait_for_all_requests_to_be_added=True,
        wait_for_all_requests_to_be_added_timeout=timedelta(seconds=0.1),
        max_new_requests=3,
    )

    processed_keys = [request.unique_key for request in result.processed_requests]
    assert processed_keys == ['https://example.com/1', 'https://example.com/2']
    assert result.requests_over_limit == []


async def test_limit_pauses_per_batch_size(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that batches made smaller by `max_new_requests` pause only after at least `batch_size` requests."""
    rq = await RequestQueue.open(storage_backend=MemoryStorageBackend())
    urls = [f'https://example.com/{i}' for i in range(5)]
    await rq.add_requests(urls)
    # This queue doesn't know the stored requests, so each one makes up a batch.
    rq = RequestQueue(rq._backend, id=rq.id, name=rq.name)
    add_batch = AsyncMock(wraps=rq._backend.add_batch_of_requests)
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', add_batch)
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, 'sleep', sleep)

    await rq.add_requests(
        urls,
        batch_size=2,
        wait_time_between_batches=timedelta(seconds=5),
        wait_for_all_requests_to_be_added=True,
        max_new_requests=1,
    )

    assert add_batch.await_count == 5
    assert sleep.await_args_list.count(call(5)) == 1


async def test_negative_max_new_raises(rq: RequestQueue, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a negative `max_new_requests` raises before any request is added."""
    add_batch = AsyncMock(wraps=rq._backend.add_batch_of_requests)
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', add_batch)

    with pytest.raises(ValueError, match='must not be negative'):
        await rq.add_requests(['https://example.com/1', 'https://example.com/2'], max_new_requests=-1)

    add_batch.assert_not_awaited()


async def test_get_pending_count(rq: RequestQueue) -> None:
    """Test that the pending count leaves out the handled requests."""
    await rq.add_requests(['https://example.com/1', 'https://example.com/2', 'https://example.com/3'])

    request = await rq.fetch_next_request()
    assert request is not None
    await rq.mark_request_as_handled(request)

    assert await rq.get_pending_count() == 2


async def test_pending_count_includes_adds_in_progress(rq: RequestQueue, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that the pending count includes each request that calls in progress are adding once."""
    add_batch = rq._backend.add_batch_of_requests
    both_adding = asyncio.Barrier(3)
    release = asyncio.Event()

    async def add_on_release(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        await both_adding.wait()
        await release.wait()
        return await add_batch(requests, forefront=forefront)

    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', AsyncMock(side_effect=add_on_release))

    async with asyncio.timeout(10), asyncio.TaskGroup() as group:
        group.create_task(rq.add_requests(['https://example.com/1', 'https://example.com/2']))
        group.create_task(rq.add_requests(['https://example.com/2', 'https://example.com/3']))
        await both_adding.wait()
        assert await rq.get_pending_count() == 3
        release.set()

    assert await rq.get_pending_count() == 3


@pytest.mark.parametrize(
    ('stored', 'known', 'forefront'),
    [
        pytest.param(False, False, False, id='new'),
        pytest.param(True, False, False, id='stored-unknown'),
        pytest.param(True, True, True, id='known-moved-to-front'),
    ],
)
async def test_pending_count_during_add(
    rq: RequestQueue, monkeypatch: pytest.MonkeyPatch, *, stored: bool, known: bool, forefront: bool
) -> None:
    """Test that the pending count includes a request once while it's added, before and after the backend stores it."""
    urls = ['https://example.com/1', 'https://example.com/2']
    if stored:
        await rq.add_requests(urls)
    if not known:
        rq = RequestQueue(rq._backend, id=rq.id, name=rq.name)
    add_batch = rq._backend.add_batch_of_requests
    pending_counts = list[int]()

    async def add_and_count(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        pending_counts.append(await rq.get_pending_count())
        response = await add_batch(requests, forefront=forefront)
        pending_counts.append(await rq.get_pending_count())
        return response

    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', AsyncMock(side_effect=add_and_count))

    await rq.add_requests(urls, forefront=forefront)

    assert pending_counts == [2, 2]


async def test_pending_count_handled_during_readd(rq: RequestQueue, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a stored request marked as handled while it's added again doesn't count as pending."""
    urls = ['https://example.com/1', 'https://example.com/2']
    await rq.add_requests(urls)
    rq = RequestQueue(rq._backend, id=rq.id, name=rq.name)
    request = await rq.fetch_next_request()
    assert request is not None
    add_batch = rq._backend.add_batch_of_requests
    pending_counts = list[int]()

    async def mark_and_add(requests: Sequence[Request], *, forefront: bool = False) -> AddRequestsResponse:
        await rq.mark_request_as_handled(request)
        pending_counts.append(await rq.get_pending_count())
        return await add_batch(requests, forefront=forefront)

    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', AsyncMock(side_effect=mark_and_add))

    await rq.add_requests(urls)

    assert pending_counts == [1]


async def test_pending_count_drops_failed_add(rq: RequestQueue, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that the pending count doesn't include the requests of an add that failed."""
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', AsyncMock(side_effect=RuntimeError('Add failed')))

    with pytest.raises(RuntimeError, match='Add failed'):
        await rq.add_requests(['https://example.com/1'])

    assert await rq.get_pending_count() == 0


async def test_mark_sets_handled_at_on_success(rq: RequestQueue) -> None:
    """Test that `mark_request_as_handled` sets `handled_at` on the given request and stores it."""
    await rq.add_request('https://example.com/handled-at')
    request = await rq.fetch_next_request()
    assert request is not None

    assert await rq.mark_request_as_handled(request) is not None
    assert request.handled_at is not None

    stored = await rq.get_request(request.unique_key)
    assert stored is not None
    assert stored.handled_at == request.handled_at


async def test_forefront_readd_counts_once(rq: RequestQueue) -> None:
    """Adding a queued request again at the front leaves it counted once."""
    await rq.add_requests(['https://example.com/0', 'https://example.com/1'])
    await rq.add_requests(['https://example.com/1', 'https://example.com/new'], forefront=True)

    metadata = await rq.get_metadata()
    assert metadata.total_request_count == 3
    assert metadata.pending_request_count == 3


async def test_mark_handled_twice_counts_once(rq: RequestQueue) -> None:
    """Marking a handled request as handled again leaves the request counts unchanged."""
    await rq.add_request('https://example.com')
    request = await rq.fetch_next_request()
    assert request is not None
    await rq.mark_request_as_handled(request)
    await rq.mark_request_as_handled(request)

    metadata = await rq.get_metadata()
    assert metadata.total_request_count == 1
    assert metadata.handled_request_count == 1
    assert metadata.pending_request_count == 0


async def test_mark_non_existent_request_as_handled(rq: RequestQueue) -> None:
    """Test that marking a non-existent request leaves it unhandled, and that it can be added afterwards."""
    # Create a request that hasn't been added to the queue
    request = Request.from_url(url='https://example.com', id='non-existent-id')

    # Attempt to mark it as handled
    result = await rq.mark_request_as_handled(request)
    assert result is None
    assert request.handled_at is None

    await rq.add_request(request)
    assert await rq.get_pending_count() == 1


async def test_reclaim_non_existent_request(rq: RequestQueue) -> None:
    """Test that reclaiming a non-existent request returns `None`, and that it can be added afterwards."""
    # Create a request that hasn't been added to the queue
    request = Request.from_url(url='https://example.com', id='non-existent-id')

    # Attempt to reclaim it
    result = await rq.reclaim_request(request)
    assert result is None

    await rq.add_request(request)
    assert await rq.get_pending_count() == 1


@pytest.mark.parametrize('forefront', [pytest.param(False, id='regular'), pytest.param(True, id='forefront')])
async def test_reclaim_handled_request(rq: RequestQueue, *, forefront: bool) -> None:
    """Test that a handled request isn't reclaimed and isn't fetched again."""
    await rq.add_request('https://example.com')
    request = await rq.fetch_next_request()
    assert request is not None
    await rq.mark_request_as_handled(request)

    assert await rq.reclaim_request(request, forefront=forefront) is None
    assert await rq.fetch_next_request() is None


async def test_drop(
    storage_backend: StorageBackend,
) -> None:
    """Test dropping a request queue removes it from cache and clears its data."""
    rq = await RequestQueue.open(
        name='drop-test',
        storage_backend=storage_backend,
    )

    # Add a request
    await rq.add_request('https://example.com')

    # Drop the request queue
    await rq.drop()

    # Verify request queue is empty (by creating a new one with the same name)
    new_rq = await RequestQueue.open(
        name='drop-test',
        storage_backend=storage_backend,
    )

    # Verify the queue is empty
    assert (await new_rq.check_readiness()).status == 'finished'
    metadata = await new_rq.get_metadata()
    assert metadata.total_request_count == 0
    assert metadata.pending_request_count == 0
    await new_rq.drop()


async def test_reopen_default(
    storage_backend: StorageBackend,
) -> None:
    """Test reopening the default request queue."""
    # First clean up any storage instance caches
    storage_instance_manager = service_locator.storage_instance_manager
    storage_instance_manager.clear_cache()

    # Open the default request queue
    rq1 = await RequestQueue.open(
        storage_backend=storage_backend,
    )

    # If a request queue already exists (due to previous test run), purge it to start fresh
    try:
        await rq1.purge()
    except Exception:
        # If purge fails, try dropping and recreating
        await rq1.drop()
        rq1 = await RequestQueue.open(
            storage_backend=storage_backend,
        )

    # Verify we're starting fresh
    metadata1 = await rq1.get_metadata()
    assert metadata1.pending_request_count == 0

    # Add a request
    await rq1.add_request('https://example.com/')

    # Verify the request was added
    metadata1 = await rq1.get_metadata()
    assert metadata1.pending_request_count == 1

    # Open the default request queue again
    rq2 = await RequestQueue.open(
        storage_backend=storage_backend,
    )

    # Verify they are the same queue
    assert rq1.id == rq2.id
    assert rq1.name == rq2.name
    metadata1 = await rq1.get_metadata()
    metadata2 = await rq2.get_metadata()
    assert metadata1.total_request_count == metadata2.total_request_count
    assert metadata1.pending_request_count == metadata2.pending_request_count
    assert metadata1.handled_request_count == metadata2.handled_request_count

    # Verify the request is accessible
    request = await rq2.fetch_next_request()
    assert request is not None
    assert request.url == 'https://example.com/'

    # Clean up after the test
    await rq1.drop()


async def test_purge(
    storage_backend: StorageBackend,
) -> None:
    """Test purging a request queue removes all requests but keeps the queue itself."""
    # First create a request queue
    rq = await RequestQueue.open(
        name='purge-test-queue',
        storage_backend=storage_backend,
    )

    # Add some requests
    await rq.add_requests(
        [
            'https://example.com/page1',
            'https://example.com/page2',
            'https://example.com/page3',
        ]
    )

    # Verify requests were added
    metadata = await rq.get_metadata()
    assert metadata.total_request_count == 3
    assert metadata.pending_request_count == 3
    assert metadata.handled_request_count == 0

    # Record the queue ID
    queue_id = rq.id

    # Purge the queue
    await rq.purge()

    # Verify the queue still exists but is empty
    assert rq.id == queue_id  # Same ID preserved
    assert rq.name == 'purge-test-queue'  # Same name preserved

    # Queue should be empty now
    metadata = await rq.get_metadata()
    assert metadata.total_request_count == 0
    assert metadata.pending_request_count == 0
    assert metadata.handled_request_count == 0
    assert (await rq.check_readiness()).status != 'ready'

    # Verify we can add new requests after purging
    await rq.add_request('https://example.com/new-after-purge')

    request = await rq.fetch_next_request()
    assert request is not None
    assert request.url == 'https://example.com/new-after-purge'

    # Clean up
    await rq.drop()


async def test_readd_after_purge(rq: RequestQueue) -> None:
    """Test that requests known before a purge, also handled ones, are added again after it."""
    urls = ['https://example.com/1', 'https://example.com/2']
    await rq.add_requests(urls)
    request = await rq.fetch_next_request()
    assert request is not None
    await rq.mark_request_as_handled(request)

    await rq.purge()
    await rq.add_requests(urls)

    assert await rq.get_pending_count() == 2


@pytest.mark.parametrize(
    'operation',
    [
        pytest.param('purge', id='purge'),
        pytest.param('drop', id='drop'),
    ],
)
async def test_readd_after_failed_removal(monkeypatch: pytest.MonkeyPatch, operation: str) -> None:
    """Test that a purge or a drop that fails after removing the requests lets them be added again."""
    rq = await RequestQueue.open(storage_backend=MemoryStorageBackend())
    await rq.add_request('https://example.com')
    remove_requests = getattr(rq._backend, operation)

    async def remove_and_fail() -> None:
        await remove_requests()
        raise RuntimeError('Connection lost')

    monkeypatch.setattr(rq._backend, operation, AsyncMock(side_effect=remove_and_fail))

    with pytest.raises(RuntimeError, match='Connection lost'):
        await getattr(rq, operation)()
    await rq.add_request('https://example.com')

    assert await rq.get_pending_count() == 1


async def test_known_request_added_during_purge(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a known request added while a purge is running, after it was removed, stays in the queue."""
    rq = await RequestQueue.open(storage_backend=MemoryStorageBackend())
    await rq.add_request('https://example.com')
    remove_requests = rq._backend.purge

    async def remove_and_add() -> None:
        await remove_requests()
        await rq.add_request('https://example.com')

    monkeypatch.setattr(rq._backend, 'purge', AsyncMock(side_effect=remove_and_add))

    await rq.purge()

    assert await rq.get_pending_count() == 1


async def test_readd_after_add_during_purge(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a request added while a purge is running, and removed by it, is added again after the purge."""
    rq = await RequestQueue.open(storage_backend=MemoryStorageBackend())
    remove_requests = rq._backend.purge

    async def add_and_remove() -> None:
        await rq.add_request('https://example.com')
        await remove_requests()

    monkeypatch.setattr(rq._backend, 'purge', AsyncMock(side_effect=add_and_remove))

    await rq.purge()
    await rq.add_request('https://example.com')

    assert await rq.get_pending_count() == 1


@pytest.mark.parametrize(
    'operation',
    [
        pytest.param('add_batch_of_requests', id='add'),
        pytest.param('reclaim_request', id='reclaim'),
        pytest.param('mark_request_as_handled', id='mark-as-handled'),
    ],
)
async def test_readd_after_purge_during_call(monkeypatch: pytest.MonkeyPatch, operation: str) -> None:
    """Test that a request is added again when a purge removed it before the call that stored it returned."""
    rq = await RequestQueue.open(storage_backend=MemoryStorageBackend())
    stored = asyncio.Event()
    purged = asyncio.Event()
    store = getattr(rq._backend, operation)

    async def store_and_wait_for_purge(*args: Any, **kwargs: Any) -> Any:
        result = await store(*args, **kwargs)
        stored.set()
        await purged.wait()
        return result

    async def add_reclaim_and_handle() -> None:
        await rq.add_request('https://example.com')
        for finish in (rq.reclaim_request, rq.mark_request_as_handled):
            request = await rq.fetch_next_request()
            if request is not None:
                await finish(request)

    with monkeypatch.context() as m:
        m.setattr(rq._backend, operation, AsyncMock(side_effect=store_and_wait_for_purge))
        task = asyncio.create_task(add_reclaim_and_handle())
        await asyncio.wait_for(stored.wait(), timeout=5)
        await rq.purge()
        purged.set()
        await task

    await rq.add_request('https://example.com')

    assert await rq.get_pending_count() == 1


async def test_purge_updates_timestamps_at_once(storage_backend: StorageBackend, metadata_clock: Mock) -> None:
    """A purge updates both timestamps at once, also on an empty queue right after another purge."""
    rq = await RequestQueue.open(name='purge-timestamps', storage_backend=storage_backend)
    start = metadata_clock.now.return_value
    await rq.add_request('https://example.com')

    metadata_clock.now.return_value = start + timedelta(seconds=1)
    await rq.purge()

    # The second purge finds the queue empty, so it changes no count.
    purge_time = start + timedelta(seconds=2)
    metadata_clock.now.return_value = purge_time
    await rq.purge()

    metadata = await rq.get_metadata()
    assert metadata.accessed_at == purge_time
    assert metadata.modified_at == purge_time


@pytest.mark.parametrize(
    'name',
    [
        pytest.param(None, id='unnamed'),
        pytest.param('purge-unsupported-named-test', id='named'),
    ],
)
async def test_purge_unsupported_by_backend_raises(
    storage_backend: StorageBackend,
    monkeypatch: pytest.MonkeyPatch,
    name: str | None,
) -> None:
    """Test that `purge` raises when the storage backend doesn't support it, leaving the queue intact."""
    rq = await RequestQueue.open(name=name, storage_backend=storage_backend)
    original_id = rq.id
    await rq.add_requests(['https://example.com/1', 'https://example.com/2'])
    monkeypatch.setattr(rq._backend, 'purge', AsyncMock(side_effect=NotImplementedError('Purge is not supported.')))

    with pytest.raises(NotImplementedError, match='Purge is not supported'):
        await rq.purge()

    assert rq.id == original_id
    metadata = await rq.get_metadata()
    assert metadata.pending_request_count == 2

    await rq.drop()


async def test_open_with_alias(
    storage_backend: StorageBackend,
) -> None:
    """Test opening request queues with alias parameter for NDU functionality."""
    # Create request queues with different aliases
    rq_1 = await RequestQueue.open(
        alias='test_alias_1',
        storage_backend=storage_backend,
    )
    rq_2 = await RequestQueue.open(
        alias='test_alias_2',
        storage_backend=storage_backend,
    )

    # Verify they have different IDs but no names (unnamed)
    assert rq_1.id != rq_2.id
    assert rq_1.name is None
    assert rq_2.name is None

    # Add different requests to each
    await rq_1.add_request('https://example.com/1')
    await rq_1.add_request('https://example.com/2')
    await rq_2.add_request('https://example.com/3')

    # Verify data isolation
    request_1 = await rq_1.fetch_next_request()
    request_2 = await rq_2.fetch_next_request()

    assert request_1 is not None
    assert request_2 is not None
    assert request_1.url == 'https://example.com/1'
    assert request_2.url == 'https://example.com/3'

    # Clean up
    await rq_1.drop()
    await rq_2.drop()


async def test_alias_caching(
    storage_backend: StorageBackend,
) -> None:
    """Test that request queues with same alias return same instance (cached)."""
    # Open rq with alias
    rq_1 = await RequestQueue.open(
        alias='cache_test',
        storage_backend=storage_backend,
    )

    # Open again with same alias
    rq_2 = await RequestQueue.open(
        alias='cache_test',
        storage_backend=storage_backend,
    )

    # Should be same instance
    assert rq_1 is rq_2
    assert rq_1.id == rq_2.id

    # Clean up
    await rq_1.drop()


async def test_alias_with_id_error(
    storage_backend: StorageBackend,
) -> None:
    """Test that providing both alias and id raises error."""
    with pytest.raises(
        ValueError,
        match=r'Only one of "id", "name", "alias" can be specified, but following arguments '
        r'were specified: "id", "alias".',
    ):
        await RequestQueue.open(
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
        await RequestQueue.open(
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

    queues = []
    for alias in special_aliases:
        rq = await RequestQueue.open(
            alias=alias,
            storage_backend=storage_backend,
        )
        queues.append(rq)

        # Add request with the alias as identifier in URL
        await rq.add_request(f'https://example.com/{alias}')

    # Verify all work correctly
    for i, rq in enumerate(queues):
        request = await rq.fetch_next_request()
        assert request is not None
        assert f'/{special_aliases[i]}' in request.url

    # Clean up
    for rq in queues:
        await rq.drop()


async def test_alias_request_operations(
    storage_backend: StorageBackend,
) -> None:
    """Test that request operations work correctly with alias queues."""
    rq = await RequestQueue.open(
        alias='request_ops_test',
        storage_backend=storage_backend,
    )

    # Test adding multiple requests
    urls = [
        'https://example.com/page1',
        'https://example.com/page2',
        'https://example.com/page3',
    ]

    for url in urls:
        result = await rq.add_request(url)
        assert result is not None
        assert result.was_already_present is False

    # Test queue metadata
    metadata = await rq.get_metadata()
    assert metadata.total_request_count == 3
    assert metadata.pending_request_count == 3
    assert metadata.handled_request_count == 0

    # Test fetching and handling requests
    processed_urls = []
    while (await rq.check_readiness()).status == 'ready':
        request = await rq.fetch_next_request()
        if request:
            processed_urls.append(request.url)
            await rq.mark_request_as_handled(request)

    # Verify all requests were processed
    assert len(processed_urls) == 3
    assert set(processed_urls) == set(urls)

    # Verify final state
    metadata = await rq.get_metadata()
    assert metadata.pending_request_count == 0
    assert metadata.handled_request_count == 3
    assert (await rq.check_readiness()).status == 'finished'

    # Clean up
    await rq.drop()


async def test_alias_forefront_operations(
    storage_backend: StorageBackend,
) -> None:
    """Test forefront operations work correctly with alias queues."""
    rq = await RequestQueue.open(
        alias='forefront_test',
        storage_backend=storage_backend,
    )

    # Add normal requests
    await rq.add_request('https://example.com/normal1')
    await rq.add_request('https://example.com/normal2')

    # Add priority request to forefront
    await rq.add_request('https://example.com/priority', forefront=True)

    # Priority request should come first
    priority_request = await rq.fetch_next_request()
    assert priority_request is not None
    assert priority_request.url == 'https://example.com/priority'

    # Then normal requests
    normal_request = await rq.fetch_next_request()
    assert normal_request is not None
    assert normal_request.url == 'https://example.com/normal1'

    # Clean up
    await rq.drop()


async def test_alias_batch_operations(
    storage_backend: StorageBackend,
) -> None:
    """Test batch operations work correctly with alias queues."""
    rq = await RequestQueue.open(
        alias='batch_test',
        storage_backend=storage_backend,
    )

    # Test batch adding
    batch_urls = [
        'https://example.com/batch1',
        'https://example.com/batch2',
        'https://example.com/batch3',
    ]

    await rq.add_requests(batch_urls)

    # Verify all requests were added
    metadata = await rq.get_metadata()
    assert metadata.total_request_count == 3

    # Clean up
    await rq.drop()


async def test_named_vs_alias_conflict_detection(
    storage_backend: StorageBackend,
) -> None:
    """Test that conflicts between named and alias storages are detected."""
    # Test 1: Create named storage first, then try alias with same name
    named_rq = await RequestQueue.open(
        name='conflict-test',
        storage_backend=storage_backend,
    )
    assert named_rq.name == 'conflict-test'

    # Try to create alias with same name - should raise error
    with pytest.raises(ValueError, match=r'Cannot create alias storage "conflict-test".*already exists'):
        await RequestQueue.open(alias='conflict-test', storage_backend=storage_backend)

    # Clean up
    await named_rq.drop()

    # Test 2: Create alias first, then try named with same name
    alias_rq = await RequestQueue.open(alias='conflict-test2', storage_backend=storage_backend)
    assert alias_rq.name is None  # Alias storages have no name

    # Try to create named with same name - should raise error
    with pytest.raises(ValueError, match=r'Cannot create named storage "conflict-test2".*already exists'):
        await RequestQueue.open(name='conflict-test2', storage_backend=storage_backend)

    # Clean up
    await alias_rq.drop()

    # Test 3: Different names should work fine
    named_rq_ok = await RequestQueue.open(name='different-name')
    alias_rq_ok = await RequestQueue.open(alias='different-alias')

    assert named_rq_ok.name == 'different-name'
    assert alias_rq_ok.name is None

    # Clean up
    await named_rq_ok.drop()
    await alias_rq_ok.drop()


async def test_alias_parameter(
    storage_backend: StorageBackend,
) -> None:
    """Test request queue creation and operations with alias parameter."""
    # Create request queue with alias
    alias_rq = await RequestQueue.open(
        alias='test_alias',
        storage_backend=storage_backend,
    )

    # Verify alias request queue properties
    assert alias_rq.id is not None
    assert alias_rq.name is None  # Alias storages should be unnamed

    # Test data operations
    await alias_rq.add_request('https://example.com/alias')
    metadata = await alias_rq.get_metadata()
    assert metadata.pending_request_count == 1

    await alias_rq.drop()


async def test_alias_vs_named_isolation(
    storage_backend: StorageBackend,
) -> None:
    """Test that alias and named request queues with same identifier are isolated."""
    # Create named request queue
    named_rq = await RequestQueue.open(
        name='test-identifier',
        storage_backend=storage_backend,
    )

    # Verify named request queue
    assert named_rq.name == 'test-identifier'
    await named_rq.add_request('https://named.example.com')

    # Clean up named request queue first
    await named_rq.drop()

    # Now create alias request queue with same identifier (should work after cleanup)
    alias_rq = await RequestQueue.open(
        alias='test-identifier',
        storage_backend=storage_backend,
    )

    # Should be different instance
    assert alias_rq.name is None
    await alias_rq.add_request('https://alias.example.com')

    # Verify alias data
    alias_request = await alias_rq.fetch_next_request()
    assert alias_request is not None
    assert alias_request.url == 'https://alias.example.com'

    await alias_rq.drop()


async def test_default_vs_alias_default_equivalence(
    storage_backend: StorageBackend,
) -> None:
    """Test that default request queue and alias='default' are equivalent."""
    # Open default request queue
    default_rq = await RequestQueue.open(
        storage_backend=storage_backend,
    )

    alias_default_rq = await RequestQueue.open(
        alias=StorageInstanceManager._DEFAULT_STORAGE_ALIAS,
        storage_backend=storage_backend,
    )

    # Should be the same
    assert default_rq.id == alias_default_rq.id
    assert default_rq.name is None
    assert alias_default_rq.name is None

    # Data should be shared
    await default_rq.add_request('https://default.example.com')
    metadata = await alias_default_rq.get_metadata()
    assert metadata.pending_request_count == 1

    await default_rq.drop()


async def test_multiple_alias_isolation(
    storage_backend: StorageBackend,
) -> None:
    """Test that different aliases create separate request queues."""
    request_queues = []

    for i in range(3):
        rq = await RequestQueue.open(
            alias=f'alias_{i}',
            storage_backend=storage_backend,
        )
        await rq.add_request(f'https://example.com/alias_{i}')
        request_queues.append(rq)

    # All should be different
    for i in range(3):
        for j in range(i + 1, 3):
            assert request_queues[i].id != request_queues[j].id

    # Verify data isolation
    for i, rq in enumerate(request_queues):
        request = await rq.fetch_next_request()
        assert request is not None
        assert request.url == f'https://example.com/alias_{i}'
        await rq.drop()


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
    default_rq = await RequestQueue.open(
        storage_backend=storage_backend,
        configuration=configuration,
    )

    alias_rq = await RequestQueue.open(
        alias='purge-test-alias',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    named_rq = await RequestQueue.open(
        name='purge-test-named',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    await default_rq.add_requests(
        [
            'https://default.example.com/1',
            'https://default.example.com/2',
            'https://default.example.com/3',
        ]
    )
    await alias_rq.add_requests(
        [
            'https://alias.example.com/1',
            'https://alias.example.com/2',
            'https://alias.example.com/3',
        ]
    )
    await named_rq.add_requests(
        [
            'https://named.example.com/1',
            'https://named.example.com/2',
            'https://named.example.com/3',
        ]
    )

    default_request = await default_rq.fetch_next_request()
    alias_request = await alias_rq.fetch_next_request()
    named_request = await named_rq.fetch_next_request()

    assert default_request is not None
    assert alias_request is not None
    assert named_request is not None

    await default_rq.mark_request_as_handled(default_request)
    await alias_rq.mark_request_as_handled(alias_request)
    await named_rq.mark_request_as_handled(named_request)

    # Verify data was added
    default_metadata = await default_rq.get_metadata()
    alias_metadata = await alias_rq.get_metadata()
    named_metadata = await named_rq.get_metadata()

    assert default_metadata.pending_request_count == 2
    assert alias_metadata.pending_request_count == 2
    assert named_metadata.pending_request_count == 2

    assert default_metadata.handled_request_count == 1
    assert alias_metadata.handled_request_count == 1
    assert named_metadata.handled_request_count == 1

    assert default_metadata.total_request_count == 3
    assert alias_metadata.total_request_count == 3
    assert named_metadata.total_request_count == 3

    # Verify that default and alias storages are unnamed
    assert default_metadata.name is None
    assert alias_metadata.name is None
    assert named_metadata.name == 'purge-test-named'

    # Clear the storage cache and reopen the storages through a new storage backend to simulate the next run.
    service_locator.storage_instance_manager.clear_cache()

    # Now "reopen" all storages
    default_rq_2 = await RequestQueue.open(
        storage_backend=next_run_storage_backend,
        configuration=configuration,
    )
    alias_rq_2 = await RequestQueue.open(
        alias='purge-test-alias',
        storage_backend=next_run_storage_backend,
        configuration=configuration,
    )
    named_rq_2 = await RequestQueue.open(
        name='purge-test-named',
        storage_backend=next_run_storage_backend,
        configuration=configuration,
    )

    # Check the data after purge
    default_metadata_after = await default_rq_2.get_metadata()
    alias_metadata_after = await alias_rq_2.get_metadata()
    named_metadata_after = await named_rq_2.get_metadata()

    # Unnamed storages (alias and default) should be purged (data removed)
    assert default_metadata_after.pending_request_count == 0
    assert alias_metadata_after.pending_request_count == 0
    assert named_metadata_after.pending_request_count == 2

    assert default_metadata_after.handled_request_count == 0
    assert alias_metadata_after.handled_request_count == 0
    assert named_metadata_after.handled_request_count == 1

    assert default_metadata_after.total_request_count == 0
    assert alias_metadata_after.total_request_count == 0
    assert named_metadata_after.total_request_count == 3

    # Clean up
    await named_rq_2.drop()
    await alias_rq_2.drop()
    await default_rq_2.drop()


async def test_purge_on_start_disabled(storage_backend: StorageBackend) -> None:
    """Test purge behavior when purge_on_start=False: all storages retain data regardless of type."""

    # Skip this test for memory storage since it doesn't persist data between backend instances.
    if isinstance(storage_backend, MemoryStorageBackend):
        raise pytest.skip.Exception('Memory storage does not persist data between backend instances.')

    configuration = Configuration(purge_on_start=False)

    # First, create all storage types with purge disabled and add data.
    default_rq = await RequestQueue.open(
        storage_backend=storage_backend,
        configuration=configuration,
    )

    alias_rq = await RequestQueue.open(
        alias='purge-test-alias',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    named_rq = await RequestQueue.open(
        name='purge-test-named',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    await default_rq.add_requests(
        [
            'https://default.example.com/1',
            'https://default.example.com/2',
            'https://default.example.com/3',
        ]
    )
    await alias_rq.add_requests(
        [
            'https://alias.example.com/1',
            'https://alias.example.com/2',
            'https://alias.example.com/3',
        ]
    )
    await named_rq.add_requests(
        [
            'https://named.example.com/1',
            'https://named.example.com/2',
            'https://named.example.com/3',
        ]
    )

    default_request = await default_rq.fetch_next_request()
    alias_request = await alias_rq.fetch_next_request()
    named_request = await named_rq.fetch_next_request()

    assert default_request is not None
    assert alias_request is not None
    assert named_request is not None

    await default_rq.mark_request_as_handled(default_request)
    await alias_rq.mark_request_as_handled(alias_request)
    await named_rq.mark_request_as_handled(named_request)

    # Verify data was added
    default_metadata = await default_rq.get_metadata()
    alias_metadata = await alias_rq.get_metadata()
    named_metadata = await named_rq.get_metadata()

    assert default_metadata.pending_request_count == 2
    assert alias_metadata.pending_request_count == 2
    assert named_metadata.pending_request_count == 2

    assert default_metadata.handled_request_count == 1
    assert alias_metadata.handled_request_count == 1
    assert named_metadata.handled_request_count == 1

    assert default_metadata.total_request_count == 3
    assert alias_metadata.total_request_count == 3
    assert named_metadata.total_request_count == 3

    # Verify that default and alias storages are unnamed
    assert default_metadata.name is None
    assert alias_metadata.name is None
    assert named_metadata.name == 'purge-test-named'

    # Clear storage cache to simulate "reopening" storages
    service_locator.storage_instance_manager.clear_cache()

    # Now "reopen" all storages
    default_rq_2 = await RequestQueue.open(
        storage_backend=storage_backend,
        configuration=configuration,
    )
    alias_rq_2 = await RequestQueue.open(
        alias='purge-test-alias',
        storage_backend=storage_backend,
        configuration=configuration,
    )
    named_rq_2 = await RequestQueue.open(
        name='purge-test-named',
        storage_backend=storage_backend,
        configuration=configuration,
    )

    # Check the data after purge
    default_metadata_after = await default_rq_2.get_metadata()
    alias_metadata_after = await alias_rq_2.get_metadata()
    named_metadata_after = await named_rq_2.get_metadata()

    # Unnamed storages (alias and default) should be purged (data removed)
    assert default_metadata_after.pending_request_count == 2
    assert alias_metadata_after.pending_request_count == 2
    assert named_metadata_after.pending_request_count == 2

    assert default_metadata_after.handled_request_count == 1
    assert alias_metadata_after.handled_request_count == 1
    assert named_metadata_after.handled_request_count == 1

    assert default_metadata_after.total_request_count == 3
    assert alias_metadata_after.total_request_count == 3
    assert named_metadata_after.total_request_count == 3

    # Clean up
    await named_rq_2.drop()
    await alias_rq_2.drop()
    await default_rq_2.drop()


async def test_name_default_not_allowed(storage_backend: StorageBackend) -> None:
    """Test that storage can't have default alias as name, to prevent collisions with unnamed storage alias."""
    with pytest.raises(
        ValueError,
        match=f'Storage name cannot be "{StorageInstanceManager._DEFAULT_STORAGE_ALIAS}" as '
        f'it is reserved for default alias.',
    ):
        await RequestQueue.open(name=StorageInstanceManager._DEFAULT_STORAGE_ALIAS, storage_backend=storage_backend)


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
        dataset = await RequestQueue.open(name=name, storage_backend=storage_backend)
        assert dataset.name == name
        await dataset.drop()
    else:
        with pytest.raises(ValueError, match=rf'Invalid storage name "{name}".*'):
            await RequestQueue.open(name=name, storage_backend=storage_backend)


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
        rq = await RequestQueue.open(alias=alias, storage_backend=storage_backend)
        await rq.drop()
    else:
        with pytest.raises(ValueError, match=r'Invalid storage alias'):
            await RequestQueue.open(alias=alias, storage_backend=storage_backend)


async def test_reclaim_request_with_change_state(rq: RequestQueue) -> None:
    """Test reclaiming a request and changing its state."""
    # Add a request
    await rq.add_request(Request.from_url('https://example.com/original', user_data={'state': 'original'}))

    # Fetch the request
    request = await rq.fetch_next_request()
    assert request is not None
    assert request.url == 'https://example.com/original'
    assert request.user_data['state'] == 'original'

    # Reclaim the request with modified user data
    request.user_data['state'] = 'modified'
    result = await rq.reclaim_request(request)
    assert result is not None
    assert result.was_already_handled is False

    # Fetch the reclaimed request
    reclaimed_request = await rq.fetch_next_request()
    assert reclaimed_request is not None
    assert reclaimed_request.url == 'https://example.com/original'
    assert reclaimed_request.user_data['state'] == 'modified'


async def test_request_with_noascii_chars(rq: RequestQueue) -> None:
    """Test handling requests with non-ASCII characters in user data."""
    data_with_special_chars = {
        'record_1': 'Supermaxi El Jardín',
        'record_2': 'záznam dva',
        'record_3': '記録三',
    }
    init_request = Request.from_url('https://crawlee.dev', user_data=data_with_special_chars)

    # Add a request with special user data
    await rq.add_request(init_request)

    # Get the request and verify
    request = await rq.fetch_next_request()
    assert request is not None
    assert request.url == 'https://crawlee.dev'
    assert request.user_data == init_request.user_data


async def test_processing_time_only_raises() -> None:
    """Test that the queue passes an expected processing time to the backend only when it grows."""
    backend = create_autospec(RequestQueueBackend, instance=True, spec_set=True)
    rq = RequestQueue(backend, id='test', name=None)

    for minutes in [1, 2, 0.5, 2]:
        await rq.set_expected_request_processing_time(timedelta(minutes=minutes))

    assert backend.set_expected_request_processing_time.await_args_list == [
        call(timedelta(minutes=1)),
        call(timedelta(minutes=2)),
    ]


async def test_purge_resets_processing_time() -> None:
    """A purge lets a later shorter expected processing time reach the backend."""
    backend = create_autospec(RequestQueueBackend, instance=True, spec_set=True)
    rq = RequestQueue(backend, id='test', name=None)

    await rq.set_expected_request_processing_time(timedelta(minutes=2))
    await rq.purge()
    await rq.set_expected_request_processing_time(timedelta(minutes=1))

    assert backend.set_expected_request_processing_time.await_args_list == [
        call(timedelta(minutes=2)),
        call(timedelta(minutes=1)),
    ]


async def test_failed_purge_keeps_processing_time() -> None:
    """A purge the backend cannot perform leaves the expected processing time unchanged."""
    backend = create_autospec(RequestQueueBackend, instance=True, spec_set=True)
    backend.purge.side_effect = NotImplementedError('Purge is not supported.')
    rq = RequestQueue(backend, id='test', name=None)

    await rq.set_expected_request_processing_time(timedelta(minutes=2))
    with pytest.raises(NotImplementedError, match='Purge is not supported'):
        await rq.purge()
    await rq.set_expected_request_processing_time(timedelta(minutes=1))

    assert backend.set_expected_request_processing_time.await_args_list == [call(timedelta(minutes=2))]


async def test_extend_forwards_to_backend() -> None:
    """Test that the queue passes a lock extension to the backend and returns its result."""
    backend = create_autospec(RequestQueueBackend, instance=True, spec_set=True)
    backend.extend_request_processing_time.return_value = True
    rq = RequestQueue(backend, id='test', name=None)
    request = Request.from_url('https://example.com/1')

    assert await rq.extend_request_processing_time(request, timedelta(minutes=1)) is True
    backend.extend_request_processing_time.assert_awaited_once_with(request, timedelta(minutes=1))


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(RuntimeError('Write failed'), id='error'),
        pytest.param(asyncio.CancelledError(), id='cancelled-error'),
    ],
)
async def test_failed_mark_leaves_request_unhandled(error: BaseException) -> None:
    """Test that a mark that fails after the backend set `handled_at` leaves the given request unhandled."""
    backend = create_autospec(RequestQueueBackend, instance=True, spec_set=True)

    def set_handled_at_and_fail(marked_request: Request) -> None:
        marked_request.handled_at = datetime.now(UTC)
        raise error

    backend.mark_request_as_handled.side_effect = set_handled_at_and_fail
    rq = RequestQueue(backend, id='test', name=None)
    request = Request.from_url('https://example.com/1')

    with pytest.raises(type(error)):
        await rq.mark_request_as_handled(request)

    assert request.handled_at is None
