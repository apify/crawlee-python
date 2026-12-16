from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING
from unittest.mock import patch

import pytest

from crawlee import CrawlingRequest, Request
from crawlee.storage_backends import MemoryStorageBackend

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from crawlee.storage_backends._memory import MemoryRequestQueueBackend


@pytest.fixture
async def rq_backend() -> AsyncGenerator[MemoryRequestQueueBackend, None]:
    """Fixture that provides a fresh memory request queue backend for each test."""
    backend = await MemoryStorageBackend().create_rq_backend(name='test-rq')
    yield backend
    await backend.drop()


async def test_memory_specific_purge_behavior() -> None:
    """Test memory-specific purge behavior and in-memory storage characteristics."""
    # Create RQ and add data
    rq_backend1 = await MemoryStorageBackend().create_rq_backend(
        name='test-purge-rq',
    )
    request = Request.from_url(url='https://example.com/initial')
    await rq_backend1.add_batch_of_requests([request])

    # Verify request was added
    assert await rq_backend1.is_empty() is False

    # Reopen with same storage backend instance
    rq_backend2 = await MemoryStorageBackend().create_rq_backend(
        name='test-purge-rq',
    )

    # Verify queue was purged (memory storage specific behavior)
    assert await rq_backend2.is_empty() is True


async def test_add_existing_pending_request_returns_single_processed_request(
    rq_backend: MemoryRequestQueueBackend,
) -> None:
    """Test that re-adding a pending (not handled) request yields exactly one `ProcessedRequest` entry."""
    request = Request.from_url('https://example.com')
    await rq_backend.add_batch_of_requests([request])

    # Re-add the same request while it is still pending (not handled, not in progress).
    response = await rq_backend.add_batch_of_requests([request])

    assert len(response.processed_requests) == 1
    processed_request = response.processed_requests[0]
    assert processed_request.unique_key == request.unique_key
    assert processed_request.was_already_present is True
    assert processed_request.was_already_handled is False


async def test_memory_metadata_updates(rq_backend: MemoryRequestQueueBackend) -> None:
    """Test that metadata timestamps are updated correctly in memory storage."""
    # Record initial timestamps
    metadata = await rq_backend.get_metadata()
    initial_created = metadata.created_at
    initial_accessed = metadata.accessed_at
    initial_modified = metadata.modified_at

    # Wait a moment to ensure timestamps can change
    await asyncio.sleep(0.01)

    # Perform a read operation
    await rq_backend.is_empty()

    # Verify timestamps (memory-specific behavior)
    metadata = await rq_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.accessed_at > initial_accessed
    assert metadata.modified_at == initial_modified

    accessed_after_read = metadata.accessed_at

    # Wait a moment to ensure timestamps can change
    await asyncio.sleep(0.01)

    # Perform a write operation
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com')])

    # Verify timestamps were updated
    metadata = await rq_backend.get_metadata()
    assert metadata.created_at == initial_created
    assert metadata.modified_at > initial_modified
    assert metadata.accessed_at > accessed_after_read


async def test_readd_of_pending_requests_does_not_create_duplicates(rq_backend: MemoryRequestQueueBackend) -> None:
    """Test that mixing regular and forefront re-adds of pending requests leaves no stale duplicates behind."""
    urls = [f'https://example.com/{i}' for i in range(3)]
    await rq_backend.add_batch_of_requests([Request.from_url(url) for url in urls])

    # Re-add the same URLs as freshly built objects with a differing payload, the way the higher-level API does
    # when it rebuilds requests discovered on another page.
    for version in range(2):
        duplicates = []
        for url in urls:
            duplicate = Request.from_url(url)
            duplicate.user_data['version'] = version
            duplicates.append(duplicate)

        await rq_backend.add_batch_of_requests(duplicates)
        await rq_backend.add_batch_of_requests(duplicates, forefront=True)

    fetched = []
    while (request := await rq_backend.fetch_next_request()) is not None:
        fetched.append(request)
        await rq_backend.mark_request_as_handled(request)

    assert len(fetched) == len(urls)
    assert {request.url for request in fetched} == set(urls)
    assert await rq_backend.is_finished() is True

    metadata = await rq_backend.get_metadata()
    assert metadata.total_request_count == len(urls)
    assert metadata.pending_request_count == 0
    assert metadata.handled_request_count == len(urls)


async def test_forefront_readd_preserves_order_and_dedup(rq_backend: MemoryRequestQueueBackend) -> None:
    """Test that repositioning already-pending requests to the forefront keeps LIFO order and dedup."""
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(3)]
    await rq_backend.add_batch_of_requests(requests)

    # Re-add a subset (0 and 1) to the forefront while still pending. Request 1 is added last, so it must
    # end up at the very front, followed by request 0, then the untouched regular request 2.
    await rq_backend.add_batch_of_requests(requests[:2], forefront=True)

    fetched_urls = []
    while (request := await rq_backend.fetch_next_request()) is not None:
        fetched_urls.append(request.url)
        await rq_backend.mark_request_as_handled(request)

    assert fetched_urls == [
        'https://example.com/1',
        'https://example.com/0',
        'https://example.com/2',
    ]

    # No stale duplicates should linger after all live requests are drained.
    assert await rq_backend.is_empty() is True
    assert await rq_backend.is_finished() is True


async def test_forefront_readd_of_in_progress_request_is_a_no_op(rq_backend: MemoryRequestQueueBackend) -> None:
    """Test that a forefront re-add of an in-progress request does not raise and does not re-enqueue it."""
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(3)]
    await rq_backend.add_batch_of_requests(requests)

    in_progress = await rq_backend.fetch_next_request()
    assert in_progress is not None

    response = await rq_backend.add_batch_of_requests([in_progress], forefront=True)
    assert len(response.processed_requests) == 1
    assert response.processed_requests[0].was_already_present is True
    assert response.processed_requests[0].was_already_handled is False

    # The request must not have been queued again ahead of the requests still waiting behind it.
    await rq_backend.mark_request_as_handled(in_progress)

    fetched_urls = []
    while (request := await rq_backend.fetch_next_request()) is not None:
        fetched_urls.append(request.url)
        await rq_backend.mark_request_as_handled(request)

    assert fetched_urls == [
        'https://example.com/1',
        'https://example.com/2',
    ]

    metadata = await rq_backend.get_metadata()
    assert metadata.total_request_count == 3
    assert metadata.pending_request_count == 0
    assert metadata.handled_request_count == 3


async def test_forefront_readd_of_handled_request_is_a_no_op(rq_backend: MemoryRequestQueueBackend) -> None:
    """Test that a forefront re-add of an already handled request does not raise and does not re-enqueue it."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/page')])

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None
    await rq_backend.mark_request_as_handled(fetched)

    response = await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/page')], forefront=True)
    assert len(response.processed_requests) == 1
    assert response.processed_requests[0].was_already_present is True
    assert response.processed_requests[0].was_already_handled is True

    assert await rq_backend.fetch_next_request() is None
    assert await rq_backend.is_empty() is True
    assert await rq_backend.is_finished() is True

    metadata = await rq_backend.get_metadata()
    assert metadata.total_request_count == 1
    assert metadata.pending_request_count == 0
    assert metadata.handled_request_count == 1


async def test_readd_keeps_the_originally_enqueued_request(rq_backend: MemoryRequestQueueBackend) -> None:
    """Test that re-adding a still-pending request does not replace it with the incoming duplicate."""
    original = Request.from_url('https://example.com/page')
    original.user_data['version'] = 1
    await rq_backend.add_batch_of_requests([original])

    # Re-add the same URL while still pending, as a distinct object (as the higher-level API does when it
    # rebuilds requests). Neither a regular nor a forefront re-add may overwrite the enqueued request.
    duplicate = Request.from_url('https://example.com/page')
    duplicate.user_data['version'] = 2
    assert duplicate.unique_key == original.unique_key
    await rq_backend.add_batch_of_requests([duplicate])
    await rq_backend.add_batch_of_requests([duplicate], forefront=True)

    assert await rq_backend.get_request(original.unique_key) == original
    assert await rq_backend.is_empty() is False

    fetched = await rq_backend.fetch_next_request()
    assert fetched == original
    assert fetched is not None
    assert fetched.user_data['version'] == 1
    await rq_backend.mark_request_as_handled(fetched)

    assert await rq_backend.fetch_next_request() is None
    assert await rq_backend.is_empty() is True
    assert await rq_backend.is_finished() is True

    metadata = await rq_backend.get_metadata()
    assert metadata.total_request_count == 1
    assert metadata.pending_request_count == 0
    assert metadata.handled_request_count == 1


@pytest.mark.parametrize(
    'forefront',
    [
        pytest.param(False, id='regular-re-add'),
        pytest.param(True, id='forefront-re-add'),
    ],
)
async def test_readd_does_not_reset_retry_count_of_reclaimed_request(
    rq_backend: MemoryRequestQueueBackend,
    *,
    forefront: bool,
) -> None:
    """Test that a duplicate enqueued while a failed request awaits a retry does not reset its `retry_count`."""
    request = Request.from_url('https://example.com/page')
    await rq_backend.add_batch_of_requests([request])

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None
    fetched.retry_count += 1
    await rq_backend.reclaim_request(fetched)

    # A handler running in parallel discovers the same URL and enqueues a freshly built request for it.
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/page')], forefront=forefront)

    retried = await rq_backend.fetch_next_request()
    assert retried is not None
    assert retried.retry_count == 1


async def test_regular_readd_does_not_reorder_pending_queue(rq_backend: MemoryRequestQueueBackend) -> None:
    """Test that a regular re-add of an already-pending request leaves the FIFO order untouched."""
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(3)]
    await rq_backend.add_batch_of_requests(requests)

    # Re-add the first request (still pending) without `forefront`; it must stay in its original position.
    await rq_backend.add_batch_of_requests([requests[0]])

    fetched_urls = []
    while (request := await rq_backend.fetch_next_request()) is not None:
        fetched_urls.append(request.url)
        await rq_backend.mark_request_as_handled(request)

    assert fetched_urls == [
        'https://example.com/0',
        'https://example.com/1',
        'https://example.com/2',
    ]


async def test_forefront_readd_does_not_compare_pending_requests(rq_backend: MemoryRequestQueueBackend) -> None:
    """Test that a forefront re-add repositions pending requests without comparing them pair by pair."""
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(20)]
    await rq_backend.add_batch_of_requests(requests)

    # Locating a pending request by equality means scanning the whole queue, which is what makes a batch of K
    # forefront re-adds against N pending requests cost O(K*N). Repositioning must be a keyed lookup instead.
    with patch.object(Request, '__eq__', autospec=True, side_effect=Request.__eq__) as eq_counter:
        await rq_backend.add_batch_of_requests(requests, forefront=True)

    eq_counter.assert_not_called()


async def test_reclaim_stores_the_modified_request(rq_backend: MemoryRequestQueueBackend) -> None:
    """Test that reclaiming a modified request updates both the queue and the lookup by unique key."""
    request = Request.from_url('https://example.com/page')
    await rq_backend.add_batch_of_requests([request])

    fetched = await rq_backend.fetch_next_request()
    assert fetched == request

    modified = request.model_copy(deep=True)
    modified.user_data['reclaimed'] = True
    await rq_backend.reclaim_request(modified)

    assert await rq_backend.get_request(request.unique_key) == modified
    assert await rq_backend.is_empty() is False

    reclaimed = await rq_backend.fetch_next_request()
    assert reclaimed == modified
    assert reclaimed is not None
    assert reclaimed.user_data['reclaimed'] is True


async def test_reclaim_to_forefront_moves_request_to_the_front(rq_backend: MemoryRequestQueueBackend) -> None:
    """Test that a request reclaimed with `forefront` is fetched again ahead of the requests waiting behind it."""
    requests = [Request.from_url(f'https://example.com/{i}') for i in range(3)]
    await rq_backend.add_batch_of_requests(requests)

    first = await rq_backend.fetch_next_request()
    assert first is not None
    await rq_backend.reclaim_request(first, forefront=True)

    fetched_urls = []
    while (request := await rq_backend.fetch_next_request()) is not None:
        fetched_urls.append(request.url)
        await rq_backend.mark_request_as_handled(request)

    assert fetched_urls == [
        'https://example.com/0',
        'https://example.com/1',
        'https://example.com/2',
    ]


async def test_changing_added_or_fetched_request_keeps_stored_one(rq_backend: MemoryRequestQueueBackend) -> None:
    """Changing a request after it's added or fetched doesn't change the request the queue stores."""
    request = Request.from_url('https://example.com/page', user_data={'key': 'added'})
    await rq_backend.add_batch_of_requests([request])
    request.user_data['key'] = 'changed-after-add'

    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None
    assert fetched.user_data['key'] == 'added'
    fetched.user_data['key'] = 'changed-after-fetch'

    stored = await rq_backend.get_request(request.unique_key)
    assert stored is not None
    assert stored.user_data['key'] == 'added'


async def test_crawling_request_is_stored_as_request(rq_backend: MemoryRequestQueueBackend) -> None:
    """A `CrawlingRequest` given back to the queue is stored and returned as a plain `Request`."""
    await rq_backend.add_batch_of_requests([Request.from_url('https://example.com/page')])
    fetched = await rq_backend.fetch_next_request()
    assert fetched is not None

    crawling_request = CrawlingRequest.from_request(fetched)
    crawling_request.crawl_depth = 2
    await rq_backend.mark_request_as_handled(crawling_request)

    stored = await rq_backend.get_request(fetched.unique_key)
    assert type(stored) is Request
    assert CrawlingRequest.from_request(stored).crawl_depth == 2
