import asyncio
import gc
import gzip
import itertools
import json
import logging
import threading
import weakref
from collections.abc import AsyncGenerator, AsyncIterable, Callable, Iterable, Iterator
from contextvars import copy_context
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from crawlee import Request, service_locator
from crawlee._service_locator import ServiceLocator, active_service_locator
from crawlee.events import Event, EventManager, EventPersistStateData
from crawlee.request_loaders import RequestList, RequestListState
from crawlee.storage_backends import MemoryStorageBackend
from crawlee.storages import KeyValueStore

URLS = ['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com']
MANY_URLS = [f'https://placeholder.com/{index}' for index in range(2500)]


async def _read_persisted_requests(key: str) -> list[dict[str, Any]]:
    """Read a requests record, which is a gzipped JSON array of requests."""
    kvs = await KeyValueStore.open()
    value = await kvs.get_value(key)
    assert isinstance(value, bytes)
    return json.loads(gzip.decompress(value))


def _gated_sync_source(reached: threading.Event, release: threading.Event, *, before_gate: int = 1) -> Iterator[str]:
    """Yield `before_gate` URLs, then signal `reached` and block until `release` before yielding the rest."""
    yield from URLS[:before_gate]
    reached.set()
    release.wait()
    yield from URLS[before_gate:]


async def _gated_async_source(reached: threading.Event, release: threading.Event) -> AsyncGenerator[str]:
    """Yield the first URL, then signal `reached` and wait for `release` before yielding the rest."""
    yield URLS[0]
    reached.set()
    await asyncio.to_thread(release.wait)
    for url in URLS[1:]:
        yield url


async def test_sync_traversal() -> None:
    """Test that a list built from a sync iterable is traversed to the end."""
    request_list = RequestList(['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com'])

    while (await request_list.check_readiness()).status != 'finished':
        item = await request_list.fetch_next_request()
        assert item is not None

        await request_list.mark_request_as_handled(item)

    assert await request_list.get_handled_count() == 3


async def test_async_traversal() -> None:
    """Test that a list built from an async generator is traversed to the end."""

    async def generator() -> AsyncGenerator[str]:
        yield 'https://a.placeholder.com'
        yield 'https://b.placeholder.com'
        yield 'https://c.placeholder.com'

    request_list = RequestList(generator())

    while (await request_list.check_readiness()).status != 'finished':
        item = await request_list.fetch_next_request()
        assert item is not None

        await request_list.mark_request_as_handled(item)

    assert await request_list.get_handled_count() == 3


async def test_pending_count_counts_fetched() -> None:
    """Test that the pending count covers only the fetched requests not handled yet, since the source is lazy."""
    request_list = RequestList(['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com'])

    first = await request_list.fetch_next_request()
    second = await request_list.fetch_next_request()
    assert first is not None
    assert second is not None
    await request_list.mark_request_as_handled(first)

    assert await request_list.get_pending_count() == 1


async def test_readiness_during_traversal() -> None:
    """Test that the list waits for fetched requests and finishes once they're all handled."""
    request_list = RequestList(['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com'])

    items = []
    for _ in range(3):
        assert (await request_list.check_readiness()).status == 'ready'
        item = await request_list.fetch_next_request()
        assert item is not None
        items.append(item)

    assert (await request_list.check_readiness()).status == 'waiting'

    for item in items:
        await request_list.mark_request_as_handled(item)

    assert (await request_list.check_readiness()).status == 'finished'


async def test_ended_source_not_read_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that checking readiness after the end of a sync source doesn't read it in a worker thread again."""
    request_list = RequestList(URLS)
    await drain(request_list)
    to_thread = Mock(wraps=asyncio.to_thread)
    monkeypatch.setattr(asyncio, 'to_thread', to_thread)

    assert (await request_list.check_readiness()).status == 'finished'

    to_thread.assert_not_called()


@pytest.mark.parametrize(
    'requests_before_error',
    [
        pytest.param(1, id='error-after-one-request'),
        pytest.param(2, id='error-after-two-requests'),
    ],
)
async def test_source_error_loses_no_request(requests_before_error: int) -> None:
    """Test that a source error loses none of the requests read before it."""

    async def generator() -> AsyncGenerator[str]:
        for url in URLS[:requests_before_error]:
            yield url
        raise RuntimeError('The source failed.')

    request_list = RequestList(generator())
    served = list[str]()

    # The fetch of the last request before the error reads ahead into the error and raises it.
    for _ in range(requests_before_error - 1):
        request = await request_list.fetch_next_request()
        assert request is not None
        served.append(request.url)
        await request_list.mark_request_as_handled(request)

    with pytest.raises(RuntimeError, match=r'The source failed\.'):
        await request_list.fetch_next_request()

    served.extend(await drain(request_list))

    assert served == URLS[:requests_before_error]


@pytest.mark.parametrize(
    'create_source',
    [
        pytest.param(_gated_sync_source, id='sync-source'),
        pytest.param(_gated_async_source, id='async-source'),
    ],
)
async def test_cancelled_read_loses_no_request(
    create_source: Callable[[threading.Event, threading.Event], Iterator[str] | AsyncGenerator[str]],
) -> None:
    """Test that a fetch cancelled while the source is read loses no request."""
    reached = threading.Event()
    release = threading.Event()
    request_list = RequestList(create_source(reached, release))

    fetch = asyncio.create_task(request_list.fetch_next_request())
    try:
        assert await asyncio.to_thread(reached.wait, 5)
        fetch.cancel()
        with pytest.raises(asyncio.CancelledError):
            await fetch
    finally:
        release.set()

    assert await drain(request_list) == URLS


async def test_abandoned_read_error_not_logged() -> None:
    """Test that a source error in a read left behind by a cancelled fetch isn't logged as never retrieved."""
    reached = asyncio.Event()
    release = asyncio.Event()

    async def generator() -> AsyncGenerator[str]:
        yield URLS[0]
        reached.set()
        await release.wait()
        raise RuntimeError('The source failed.')

    loop = asyncio.get_running_loop()
    original_handler = loop.get_exception_handler()
    exception_handler = Mock()
    loop.set_exception_handler(exception_handler)
    try:
        request_list = RequestList(generator())
        fetch = asyncio.create_task(request_list.fetch_next_request())
        await reached.wait()
        pending_read = request_list._pending_read
        assert pending_read is not None
        fetch.cancel()
        with pytest.raises(asyncio.CancelledError):
            await fetch

        release.set()
        await asyncio.wait([pending_read], timeout=5)
        pending_read_ref = weakref.ref(pending_read)

        # The loop reports a never retrieved exception when the task that holds it is collected.
        del fetch, pending_read, request_list
        gc.collect()
    finally:
        loop.set_exception_handler(original_handler)

    exception_handler.assert_not_called()
    assert pending_read_ref() is None


@pytest.mark.parametrize(
    'cancel_fetch',
    [
        pytest.param(True, id='fetch-cancelled'),
        pytest.param(False, id='fetch-waiting'),
    ],
)
async def test_close_cancels_pending_read(*, cancel_fetch: bool) -> None:
    """Test that closing the list stops a pending read of the source and keeps the request read before it."""
    reached = asyncio.Event()
    source_closed = asyncio.Event()

    async def generator() -> AsyncGenerator[str]:
        try:
            yield URLS[0]
            reached.set()
            await asyncio.Event().wait()
        finally:
            source_closed.set()

    request_list = RequestList(generator())
    fetch = asyncio.create_task(request_list.fetch_next_request())
    await reached.wait()
    if cancel_fetch:
        fetch.cancel()
        with pytest.raises(asyncio.CancelledError):
            await fetch

    assert not source_closed.is_set()
    await asyncio.wait_for(request_list.close(), timeout=5)
    assert source_closed.is_set()

    served = list[str]()
    if not cancel_fetch:
        request = await fetch
        assert request is not None
        served.append(request.url)
    served.extend(await drain(request_list))

    assert served == URLS[:1]


async def test_close_stops_reading_sync_source() -> None:
    """Test that closing the list ends a fetch that waits on a sync source and stops reading the source."""
    reached = threading.Event()
    release = threading.Event()
    request_list = RequestList(_gated_sync_source(reached, release))

    fetch = asyncio.create_task(request_list.fetch_next_request())
    try:
        assert await asyncio.to_thread(reached.wait, 5)
        await asyncio.wait_for(request_list.close(), timeout=5)
        # The cancelled read still blocks its worker thread, so the fetch has to end without the source.
        request = await asyncio.wait_for(fetch, timeout=5)
    finally:
        release.set()

    assert request is not None
    assert request.url == URLS[0]
    assert await drain(request_list) == []


@pytest.mark.parametrize(
    'create_source',
    [
        pytest.param(_gated_sync_source, id='sync-source'),
        pytest.param(_gated_async_source, id='async-source'),
    ],
)
async def test_close_during_load_persists_all_requests(
    create_source: Callable[[threading.Event, threading.Event], Iterator[str] | AsyncGenerator[str]],
) -> None:
    """Test that closing a named list while it reads the source to persist lets the load persist the whole source."""
    reached = threading.Event()
    release = threading.Event()
    request_list = RequestList(create_source(reached, release), name='my-list')

    fetch = asyncio.create_task(request_list.fetch_next_request())
    try:
        assert await asyncio.to_thread(reached.wait, 5)
        await asyncio.wait_for(request_list.close(), timeout=5)
    finally:
        release.set()
    await asyncio.wait_for(fetch, timeout=5)

    persisted_requests = await _read_persisted_requests('CRAWLEE_REQUEST_LIST_REQUESTS_my-list')
    assert [persisted['url'] for persisted in persisted_requests] == URLS


async def test_close_persists_before_read_ends() -> None:
    """Test that closing persists the position before a cancel-ignoring read ends, keeps its request, reads no more."""
    reached = asyncio.Event()
    cancel_received = asyncio.Event()
    release = asyncio.Event()

    async def generator() -> AsyncGenerator[str]:
        yield URLS[0]
        yield URLS[1]
        reached.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancel_received.set()
            await release.wait()
        yield URLS[2]
        yield 'https://d.placeholder.com'

    request_list = RequestList(generator(), persist_state_key='state')
    assert await request_list.fetch_next_request() is not None
    fetch = asyncio.create_task(request_list.fetch_next_request())
    await reached.wait()
    fetch.cancel()
    # The source ignores the cancel, so a fetch that awaited it directly would never end.
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(fetch, timeout=5)

    close = asyncio.create_task(request_list.close())
    try:
        await asyncio.wait_for(cancel_received.wait(), timeout=5)
        kvs = await KeyValueStore.open()
        state = await kvs.get_value('state')
    finally:
        release.set()
        await asyncio.wait_for(close, timeout=5)

    assert state is not None
    assert state['nextIndex'] == 1
    assert await drain(request_list) == URLS[1:]


def test_close_in_new_event_loop() -> None:
    """Test that a list whose read was cut off by the end of its event loop closes in a new event loop."""

    async def leave_read_behind() -> RequestList:
        reached = asyncio.Event()

        async def generator() -> AsyncGenerator[str]:
            reached.set()
            await asyncio.Event().wait()
            yield URLS[0]

        request_list = RequestList(generator())
        fetch = asyncio.create_task(request_list.fetch_next_request())
        await reached.wait()
        fetch.cancel()
        with pytest.raises(asyncio.CancelledError):
            await fetch
        return request_list

    request_list = asyncio.run(leave_read_behind())
    asyncio.run(request_list.close())


def test_loop_end_stops_reading_sync_source() -> None:
    """Test that a sync read cut off by the end of its event loop ends the source, so no request is skipped."""
    reached = threading.Event()
    release = threading.Event()
    request_list = RequestList(_gated_sync_source(reached, release))

    async def leave_read_behind() -> None:
        fetch = asyncio.create_task(request_list.fetch_next_request())
        try:
            assert await asyncio.to_thread(reached.wait, 5)
            fetch.cancel()
            with pytest.raises(asyncio.CancelledError):
                await fetch
            # The read left behind is cancelled as `asyncio.run()` cancels it at the end of the loop, but before the
            # worker thread reads on, so that the thread takes an item after the cancel.
            reads = asyncio.all_tasks() - {asyncio.current_task()}
            for read in reads:
                read.cancel()
            await asyncio.wait(reads, timeout=5)
        finally:
            release.set()

    asyncio.run(leave_read_behind())

    assert asyncio.run(drain(request_list)) == URLS[:1]


@pytest.mark.parametrize(
    ('before_gate', 'expected_status'),
    [
        pytest.param(1, 'ready', id='request-buffered'),
        pytest.param(0, 'waiting', id='nothing-buffered'),
    ],
)
async def test_readiness_while_source_is_read(before_gate: int, expected_status: str) -> None:
    """Test that the list answers readiness from what's buffered, without waiting for a read in flight."""
    reached = threading.Event()
    release = threading.Event()
    request_list = RequestList(_gated_sync_source(reached, release, before_gate=before_gate))

    fetch = asyncio.create_task(request_list.fetch_next_request())
    try:
        assert await asyncio.to_thread(reached.wait, 5)
        status = await asyncio.wait_for(request_list.check_readiness(), timeout=1)
    finally:
        release.set()
        await fetch

    assert status.status == expected_status


async def test_persist_requests_key_with_sync_iterable() -> None:
    """Test that persist_requests_key persists request data from a sync iterable."""
    persist_key = 'test_requests_persist_sync'
    urls = ['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com']

    # Create a request list with persistence enabled
    request_list = RequestList(urls, persist_requests_key=persist_key)

    # Fetch one request to trigger initialization
    first_request = await request_list.fetch_next_request()
    assert first_request is not None
    assert first_request.url == 'https://a.placeholder.com'

    # Check that the requests were persisted
    persisted_requests = await _read_persisted_requests(persist_key)
    assert [request['url'] for request in persisted_requests] == urls


async def test_named_list_reads_sync_source_in_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """A named list reads a sync source in batches of 1000 and serves the persisted requests without worker threads."""
    # The file system backend works in worker threads too, which the count would include.
    service_locator.set_storage_backend(MemoryStorageBackend())
    to_thread = Mock(wraps=asyncio.to_thread)
    monkeypatch.setattr(asyncio, 'to_thread', to_thread)

    assert await drain(RequestList(MANY_URLS, name='my-list')) == MANY_URLS

    assert to_thread.call_count == 3


async def test_persist_requests_key_with_empty_iterator() -> None:
    """Test behavior when persist_requests_key is provided but the iterator is empty."""
    persist_key = 'test_empty_iterator'

    # Create request list with empty iterator
    request_list = RequestList([], persist_requests_key=persist_key)

    # Should be finished immediately
    assert (await request_list.check_readiness()).status == 'finished'

    # Check that empty requests were persisted
    assert await _read_persisted_requests(persist_key) == []


async def test_requests_restoration_without_state() -> None:
    """Test that persisted request data is properly restored on subsequent RequestList creation."""
    persist_requests_key = 'test_requests_restoration'
    urls = ['https://restore1.placeholder.com', 'https://restore2.placeholder.com']

    # Create first request list and process one request
    request_list_1 = RequestList(urls, persist_requests_key=persist_requests_key)
    first_request = await request_list_1.fetch_next_request()
    assert first_request is not None
    assert first_request.url == 'https://restore1.placeholder.com'
    await request_list_1.mark_request_as_handled(first_request)

    # Create second request list with same persist key (simulating restart)
    # Since we don't have state persistence, it will start from the beginning of the persisted data
    spy = Mock(spec=Iterable)
    spy.__iter__ = Mock(return_value=iter(['1', '2', '3']))
    request_list_2 = RequestList(spy, persist_requests_key=persist_requests_key)

    # Should be able to fetch requests from persisted data, but starts from beginning
    first_request_again = await request_list_2.fetch_next_request()
    assert first_request_again is not None
    assert first_request_again.url == 'https://restore1.placeholder.com'
    await request_list_2.mark_request_as_handled(first_request_again)

    # Make sure that the second instance never iterated the input
    spy.__iter__.assert_not_called()


async def test_state_restoration() -> None:
    """Test that persisted processing state is properly restored on subsequent RequestList creation."""
    persist_state_key = 'test_state_restoration'
    urls = [
        'https://restore1.placeholder.com',
        'https://restore2.placeholder.com',
        'https://restore3.placeholder.com',
        'https://restore4.placeholder.com',
    ]

    # Create first request list and process one request
    request_list_1 = RequestList(
        urls,
        persist_state_key=persist_state_key,
    )

    first_request = await request_list_1.fetch_next_request()
    assert first_request is not None
    assert first_request.url == 'https://restore1.placeholder.com'
    await request_list_1.mark_request_as_handled(first_request)
    await request_list_1._state.persist_state()

    # Create second request list with same persist key (simulating restart)
    request_list_2 = RequestList(
        urls,
        persist_state_key=persist_state_key,
    )

    # Should be able to continue where the previous instance left off
    next_request = await request_list_2.fetch_next_request()
    assert next_request is not None
    assert next_request.url == 'https://restore2.placeholder.com'
    await request_list_2.mark_request_as_handled(next_request)

    next_request = await request_list_2.fetch_next_request()
    assert next_request is not None
    assert next_request.url == 'https://restore3.placeholder.com'
    await request_list_2.mark_request_as_handled(next_request)

    next_request = await request_list_2.fetch_next_request()
    assert next_request is not None
    assert next_request.url == 'https://restore4.placeholder.com'
    await request_list_2.mark_request_as_handled(next_request)


async def test_requests_and_state_restoration() -> None:
    """Test that persisted request data and processing state is properly restored on subsequent RequestList creation."""
    persist_requests_key = 'test_requests_restoration'
    persist_state_key = 'test_state_restoration'
    urls = [
        'https://restore1.placeholder.com',
        'https://restore2.placeholder.com',
        'https://restore3.placeholder.com',
    ]

    # Create first request list and process one request
    request_list_1 = RequestList(
        urls,
        persist_requests_key=persist_requests_key,
        persist_state_key=persist_state_key,
    )

    first_request = await request_list_1.fetch_next_request()
    assert first_request is not None
    assert first_request.url == 'https://restore1.placeholder.com'
    await request_list_1.mark_request_as_handled(first_request)
    await request_list_1._state.persist_state()

    # Create second request list with same persist key (simulating restart)
    spy = iter(['1', '2', '3'])
    request_list_2 = RequestList(
        spy,
        persist_requests_key=persist_requests_key,
        persist_state_key=persist_state_key,
    )

    # Should be able to fetch requests from persisted data and continue where the previous instance left off
    next_request = await request_list_2.fetch_next_request()
    assert next_request is not None
    assert next_request.url == 'https://restore2.placeholder.com'
    await request_list_2.mark_request_as_handled(next_request)

    next_request = await request_list_2.fetch_next_request()
    assert next_request is not None
    assert next_request.url == 'https://restore3.placeholder.com'
    await request_list_2.mark_request_as_handled(next_request)

    # Make sure that the second instance did not consume the input iterator
    assert len(list(spy)) == 3


async def test_persist_requests_key_only_persists_once() -> None:
    """Test that requests are only persisted once, even with multiple RequestList instances."""
    persist_key = 'test_requests_once'
    urls = ['https://once1.placeholder.com', 'https://once2.placeholder.com']

    # Create first request list
    request_list_1 = RequestList(urls, persist_requests_key=persist_key)
    await request_list_1.fetch_next_request()  # Trigger persistence

    # Get initial persisted data
    kvs = await KeyValueStore.open()
    initial_data = await kvs.get_value(persist_key)
    assert initial_data is not None

    # Create second request list with different data
    different_urls = ['https://different.placeholder.com']
    request_list_2 = RequestList(different_urls, persist_requests_key=persist_key)
    await request_list_2.fetch_next_request()  # Should use persisted data, not new data

    # Verify the persisted data hasn't changed
    current_data = await kvs.get_value(persist_key)
    assert current_data == initial_data

    # The request should come from the original persisted data, not the new iterator
    fetched_request = await request_list_2.fetch_next_request()
    assert fetched_request is not None
    assert fetched_request.url == 'https://once2.placeholder.com'  # From original data


async def test_handle_invalid_url() -> None:
    """Test that invalid URLs are handled gracefully."""
    request_list = RequestList(['invalid-url.com', 'https://valid.placeholder.com'])

    # First request is invalid, should be skipped without crashing
    request = await request_list.fetch_next_request()
    assert request is not None
    assert request.url == 'https://valid.placeholder.com'
    await request_list.mark_request_as_handled(request)


async def test_handle_invalid_url_with_persistence() -> None:
    """Test that invalid URLs are handled gracefully even when persistence is enabled."""
    persist_key = 'test_invalid_url_persistence'
    request_list = RequestList(['invalid-url.com', 'https://valid.placeholder.com'], persist_requests_key=persist_key)

    # First request is invalid, should be skipped without crashing
    request = await request_list.fetch_next_request()
    assert request is not None
    assert request.url == 'https://valid.placeholder.com'
    await request_list.mark_request_as_handled(request)

    # Check that the valid URL was persisted and the invalid one was not
    persisted_requests = await _read_persisted_requests(persist_key)
    assert [request['url'] for request in persisted_requests] == ['https://valid.placeholder.com']


async def drain(request_list: RequestList) -> list[str]:
    served = []
    while (request := await request_list.fetch_next_request()) is not None:
        served.append(request.url)
        await request_list.mark_request_as_handled(request)
    return served


async def persist_position(position: RequestListState) -> None:
    kvs = await KeyValueStore.open()
    await kvs.set_value('state', position.model_dump(mode='json', by_alias=True))


@pytest.mark.parametrize(
    'persist_requests_key',
    [
        pytest.param(None, id='source'),
        pytest.param('requests', id='persisted-requests'),
    ],
)
async def test_restore_serves_in_progress_requests_again(persist_requests_key: str | None) -> None:
    """Requests in progress when the state was persisted are served again first, and the list then finishes."""
    first_list = RequestList(URLS, persist_state_key='state', persist_requests_key=persist_requests_key)
    first_request = await first_list.fetch_next_request()
    assert first_request is not None
    await first_list.fetch_next_request()
    await first_list.mark_request_as_handled(first_request)
    await first_list._state.persist_state()

    restored_list = RequestList(URLS, persist_state_key='state', persist_requests_key=persist_requests_key)

    assert await restored_list.get_handled_count() == 1
    assert await restored_list.get_pending_count() == 1
    assert await restored_list.get_total_count() == 2
    assert await drain(restored_list) == ['https://b.placeholder.com', 'https://c.placeholder.com']
    assert (await restored_list.check_readiness()).status == 'finished'
    assert await restored_list.get_handled_count() == 3
    assert await restored_list.get_total_count() == 3


async def test_restore_reports_ready_while_only_in_progress_requests_remain() -> None:
    """A restored list with an exhausted source reports ready while in-progress requests are left to serve again."""
    await persist_position(RequestListState(next_index=3, in_progress={'https://c.placeholder.com'}))
    request_list = RequestList(URLS, persist_state_key='state')

    assert (await request_list.check_readiness()).status == 'ready'
    assert await drain(request_list) == ['https://c.placeholder.com']
    assert (await request_list.check_readiness()).status == 'finished'


async def test_restore_drops_in_progress_keys_not_fetched(caplog: pytest.LogCaptureFixture) -> None:
    """An in-progress key that isn't among the fetched requests is dropped with a warning instead of blocking."""
    position = RequestListState(
        next_index=1,
        next_unique_key='https://b.placeholder.com',
        in_progress={'https://a.placeholder.com', 'https://unknown.placeholder.com'},
    )
    await persist_position(position)
    request_list = RequestList(URLS, persist_state_key='state')

    with caplog.at_level(logging.WARNING):
        assert await drain(request_list) == URLS

    assert (await request_list.check_readiness()).status == 'finished'
    assert any(
        record.message.startswith("RequestList's in-progress field is not consistent") for record in caplog.records
    )


@pytest.mark.parametrize(
    ('source', 'keep_duplicate_urls', 'expected_rest'),
    [
        pytest.param([URLS[0], 'invalid-url.com', URLS[1], URLS[2]], False, [URLS[2]], id='invalid-url'),
        pytest.param([URLS[0], URLS[0], URLS[1], URLS[0], URLS[2]], False, [URLS[2]], id='duplicates'),
        pytest.param(
            [URLS[0], URLS[0], URLS[1], URLS[0], URLS[2]],
            True,
            [URLS[1], URLS[0], URLS[2]],
            id='keep-duplicate-urls',
        ),
    ],
)
async def test_restore_skips_fetched_requests(
    *, source: list[str], keep_duplicate_urls: bool, expected_rest: list[str]
) -> None:
    """Restoring the position skips the fetched requests, not the invalid or duplicate entries among them."""
    first_list = RequestList(source, persist_state_key='state', keep_duplicate_urls=keep_duplicate_urls)
    for _ in range(2):
        request = await first_list.fetch_next_request()
        assert request is not None
        await first_list.mark_request_as_handled(request)
    await first_list.persist_state()

    restored_list = RequestList(source, persist_state_key='state', keep_duplicate_urls=keep_duplicate_urls)

    assert await drain(restored_list) == expected_rest


async def test_restore_skips_sync_source_in_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Restoring the position reads the requests before it from a sync source in batches of 1000."""
    to_thread = Mock(wraps=asyncio.to_thread)
    monkeypatch.setattr(asyncio, 'to_thread', to_thread)
    request_list = RequestList(MANY_URLS, state=RequestListState(next_index=2000))

    request = await request_list.fetch_next_request()

    assert request is not None
    assert request.url == MANY_URLS[2000]
    # Two batches before the position, then a read for each of the two requests the list reads ahead.
    assert to_thread.call_count == 4


async def test_duplicates_served_once(caplog: pytest.LogCaptureFixture) -> None:
    """Only the first request with a given unique key is served and counted, and the rest are skipped silently."""
    source = [
        URLS[0],
        Request.from_url(URLS[1], label='first'),
        URLS[0],
        Request.from_url(URLS[1], label='second'),
        URLS[2],
    ]
    request_list = RequestList(source)

    served = []
    with caplog.at_level(logging.WARNING):
        while (request := await request_list.fetch_next_request()) is not None:
            served.append((request.url, request.label))
            await request_list.mark_request_as_handled(request)

    assert served == [(URLS[0], None), (URLS[1], 'first'), (URLS[2], None)]
    assert await request_list.get_total_count() == 3
    assert not caplog.records


async def test_persisted_requests_deduplicated() -> None:
    """The requests persisted from the source hold each unique key once."""
    request_list = RequestList([URLS[0], URLS[1], URLS[0]], persist_requests_key='requests')
    await request_list.fetch_next_request()

    persisted_requests = await _read_persisted_requests('requests')
    assert [request['url'] for request in persisted_requests] == URLS[:2]


@pytest.mark.parametrize(
    'persist_requests_key',
    [
        pytest.param(None, id='source'),
        pytest.param('requests', id='persisted-requests'),
    ],
)
async def test_keep_duplicate_urls_serves_strings(
    caplog: pytest.LogCaptureFixture, persist_requests_key: str | None
) -> None:
    """Each URL string gets its position as a unique key prefix, and a duplicate `Request` is skipped with a warning."""
    request = Request.from_url(URLS[1])
    request_list = RequestList(
        [URLS[0], request, request, URLS[0]], persist_requests_key=persist_requests_key, keep_duplicate_urls=True
    )

    served = []
    with caplog.at_level(logging.WARNING):
        while (fetched := await request_list.fetch_next_request()) is not None:
            served.append(fetched.unique_key)
            await request_list.mark_request_as_handled(fetched)

    assert served == [f'0|{URLS[0]}', URLS[1], f'2|{URLS[0]}']

    messages = [record.getMessage() for record in caplog.records]
    assert len(messages) == 1
    assert messages[0].startswith('Duplicate unique key')


async def test_keep_duplicate_urls_endless_source() -> None:
    """With `keep_duplicate_urls`, an endless source of repeated URL strings is served without recording their keys."""
    request_list = RequestList(itertools.cycle(URLS[:2]), keep_duplicate_urls=True)

    served = []
    for _ in range(4):
        request = await asyncio.wait_for(request_list.fetch_next_request(), timeout=5)
        assert request is not None
        served.append(request.url)
        await request_list.mark_request_as_handled(request)

    assert served == [URLS[0], URLS[1], URLS[0], URLS[1]]
    assert not request_list._unique_keys


async def test_restore_skips_record_duplicates() -> None:
    """A position over a requests record that holds a unique key twice, as one from v1 can, counts the key once."""
    kvs = await KeyValueStore.open()
    requests = [Request.from_url(url).model_dump(mode='json', by_alias=True) for url in [URLS[0], URLS[0], URLS[1]]]
    await kvs.set_value('requests', {'requests': requests})
    first_list = RequestList([], persist_state_key='state', persist_requests_key='requests')
    request = await first_list.fetch_next_request()
    assert request is not None
    await first_list.mark_request_as_handled(request)
    await first_list.persist_state()

    restored_list = RequestList([], persist_state_key='state', persist_requests_key='requests')

    assert await drain(restored_list) == [URLS[1]]


async def test_mark_handled_twice_raises() -> None:
    """Marking a request that isn't in progress, such as one already handled, raises `ValueError`."""
    request_list = RequestList(URLS)
    request = await request_list.fetch_next_request()
    assert request is not None
    await request_list.mark_request_as_handled(request)

    with pytest.raises(ValueError, match='not being processed'):
        await request_list.mark_request_as_handled(request)


@pytest.mark.parametrize(
    ('fetch_count', 'changed_urls', 'match'),
    [
        pytest.param(
            1,
            ['https://b.placeholder.com', 'https://a.placeholder.com', 'https://c.placeholder.com'],
            'Mismatch at index 1',
            id='mismatch',
        ),
        pytest.param(3, ['https://a.placeholder.com'], 'Too few requests', id='too-few-requests'),
    ],
)
async def test_failed_restore_persists_no_requests(fetch_count: int, changed_urls: list[str], match: str) -> None:
    """A position that doesn't fit the source persists no requests, so the list restores once the source is right."""
    first_list = RequestList(URLS, persist_state_key='state')
    requests = [await first_list.fetch_next_request() for _ in range(fetch_count)]
    assert requests[0] is not None
    await first_list.mark_request_as_handled(requests[0])
    await first_list._state.persist_state()
    mismatched_list = RequestList(changed_urls, persist_state_key='state', persist_requests_key='requests')

    with pytest.raises(RuntimeError, match=match):
        await mismatched_list.fetch_next_request()

    kvs = await KeyValueStore.open()
    assert await kvs.get_value('requests') is None
    restored_list = RequestList(URLS, persist_state_key='state', persist_requests_key='requests')
    assert await drain(restored_list) == ['https://b.placeholder.com', 'https://c.placeholder.com']


@pytest.mark.parametrize(
    'cancel_load',
    [
        pytest.param(False, id='source-error'),
        pytest.param(True, id='load-cancelled'),
    ],
)
async def test_failed_load_persists_no_requests(*, cancel_load: bool) -> None:
    """Test that a named list whose first load fails persists no requests and raises on later calls."""
    reached = asyncio.Event()

    async def generator() -> AsyncGenerator[str]:
        yield URLS[0]
        reached.set()
        if not cancel_load:
            raise RuntimeError('The source failed.')
        await asyncio.Event().wait()

    async with RequestList(generator(), name='my-list') as request_list:
        fetch = asyncio.create_task(request_list.fetch_next_request())
        await reached.wait()
        if cancel_load:
            fetch.cancel()
        load_error = asyncio.CancelledError if cancel_load else RuntimeError
        with pytest.raises(load_error):
            await fetch

        with pytest.raises(RuntimeError, match='failed to load') as exc_info:
            await request_list.fetch_next_request()
        assert isinstance(exc_info.value.__cause__, load_error)

    kvs = await KeyValueStore.open()
    assert await kvs.get_value('CRAWLEE_REQUEST_LIST_REQUESTS_my-list') is None


async def test_cancelled_restore_stops_reading_source() -> None:
    """Test that cancelling a fetch that restores the position stops reading the source before the list is closed."""
    reached = asyncio.Event()
    source_closed = asyncio.Event()

    async def generator() -> AsyncGenerator[str]:
        try:
            yield URLS[0]
            reached.set()
            await asyncio.Event().wait()
        finally:
            source_closed.set()

    async with RequestList(generator(), state=RequestListState(next_index=2)) as request_list:
        fetch = asyncio.create_task(request_list.fetch_next_request())
        await reached.wait()
        fetch.cancel()
        with pytest.raises(asyncio.CancelledError):
            await fetch

        await asyncio.wait_for(source_closed.wait(), timeout=5)


def test_cancelled_load_stops_worker_thread() -> None:
    """Test that cancelling a load that reads a sync source in a worker thread stops the thread after its item."""
    reached = threading.Event()
    release = threading.Event()
    read_on = threading.Event()

    def source() -> Iterator[str]:
        yield URLS[0]
        reached.set()
        release.wait()
        yield URLS[1]
        read_on.set()
        yield URLS[2]

    async def cancel_load() -> None:
        request_list = RequestList(source(), persist_requests_key='requests')
        fetch = asyncio.create_task(request_list.fetch_next_request())
        try:
            assert await asyncio.to_thread(reached.wait, 5)
            fetch.cancel()
            with pytest.raises(asyncio.CancelledError):
                await fetch
        finally:
            release.set()

    # `asyncio.run()` returns only after the worker thread has ended.
    asyncio.run(cancel_load())

    assert not read_on.is_set()


async def _source_failing_after_first() -> AsyncGenerator[str]:
    """Yield the first URL, then raise."""
    yield URLS[0]
    raise RuntimeError('The source failed.')


@pytest.mark.parametrize(
    ('create_source', 'position', 'match'),
    [
        pytest.param(
            lambda: [URLS[1], URLS[0], URLS[2]],
            RequestListState(next_index=1, next_unique_key=URLS[1], in_progress={URLS[0]}),
            'Mismatch at index 1',
            id='mismatch',
        ),
        pytest.param(
            lambda: URLS[1:],
            RequestListState(next_index=3, in_progress={URLS[0]}),
            'Too few requests',
            id='too-few-requests',
        ),
        pytest.param(
            _source_failing_after_first,
            RequestListState(next_index=2, in_progress={URLS[0]}),
            r'The source failed\.',
            id='source-error',
        ),
    ],
)
async def test_failed_restore_keeps_in_progress_keys(
    create_source: Callable[[], Iterable[str] | AsyncIterable[str]],
    position: RequestListState,
    match: str,
) -> None:
    """Test that a list whose restore fails raises on later calls and keeps the saved in-progress keys."""
    await persist_position(position)

    async with RequestList(create_source(), persist_state_key='state') as request_list:
        with pytest.raises(RuntimeError, match=match):
            await request_list.check_readiness()
        with pytest.raises(RuntimeError, match='failed to load'):
            await request_list.check_readiness()

    kvs = await KeyValueStore.open()
    assert (await kvs.get_value('state'))['inProgress'] == [URLS[0]]


async def test_failed_load_before_read_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a first load that fails before it reads the source loads again on the next call."""
    kvs = await KeyValueStore.open()
    monkeypatch.setattr(kvs, 'get_value', AsyncMock(side_effect=[RuntimeError('The store failed.'), None]))
    request_list = RequestList(URLS, persist_requests_key='requests')

    with pytest.raises(RuntimeError, match=r'The store failed\.'):
        await request_list.fetch_next_request()

    assert await drain(request_list) == URLS


async def test_concurrent_first_calls_restore_position_once() -> None:
    """Concurrent first calls restore the position once instead of advancing the source twice."""
    await persist_position(RequestListState(next_index=1, next_unique_key='https://b.placeholder.com'))
    request_list = RequestList(URLS, persist_state_key='state')

    _, request = await asyncio.gather(request_list.check_readiness(), request_list.fetch_next_request())

    assert request is not None
    assert request.url == 'https://b.placeholder.com'


async def test_state_option_sets_start_position() -> None:
    """The `state` option sets the position to start from when there is no persisted state."""
    state = RequestListState(next_index=1, next_unique_key='https://b.placeholder.com')
    request_list = RequestList(URLS, state=state)

    assert await drain(request_list) == ['https://b.placeholder.com', 'https://c.placeholder.com']


async def test_get_state_resumes_another_list() -> None:
    """`get_state` returns a copy that makes another request list resume from the same position."""
    first_list = RequestList(URLS)
    first_request = await first_list.fetch_next_request()
    assert first_request is not None
    await first_list.fetch_next_request()
    await first_list.mark_request_as_handled(first_request)

    copied_state = await first_list.get_state()
    copied_state.in_progress.clear()

    resumed_list = RequestList(URLS, state=await first_list.get_state())

    assert await drain(resumed_list) == ['https://b.placeholder.com', 'https://c.placeholder.com']


async def test_persisted_state_wins_over_state_option() -> None:
    """A persisted state is restored instead of the one passed in the `state` option."""
    first_list = RequestList(URLS, persist_state_key='state')
    request = await first_list.fetch_next_request()
    assert request is not None
    await first_list.mark_request_as_handled(request)
    await first_list.persist_state()

    state = RequestListState(next_index=2, next_unique_key='https://c.placeholder.com')
    restored_list = RequestList(URLS, persist_state_key='state', state=state)

    assert await drain(restored_list) == ['https://b.placeholder.com', 'https://c.placeholder.com']


async def test_persist_state_without_key_writes_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """`persist_state` without a `persist_state_key` writes nothing, not even the `persist_requests_key` record."""
    kvs = await KeyValueStore.open()
    set_value = AsyncMock()
    monkeypatch.setattr(kvs, 'set_value', set_value)
    request_list = RequestList(URLS, persist_requests_key='requests')

    await request_list.persist_state()

    set_value.assert_not_called()


async def test_persist_state_before_first_use() -> None:
    """`persist_state` called before the list is used writes the position it starts from."""
    state = RequestListState(next_index=1, next_unique_key='https://b.placeholder.com')
    request_list = RequestList(URLS, persist_state_key='state', state=state)

    await request_list.persist_state()

    kvs = await KeyValueStore.open()
    assert (await kvs.get_value('state'))['nextIndex'] == 1


async def test_failed_persist_state_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed write in `persist_state` raises."""
    request_list = RequestList(URLS, persist_state_key='state')
    await request_list.fetch_next_request()
    kvs = await KeyValueStore.open()
    monkeypatch.setattr(kvs, 'set_value', AsyncMock(side_effect=RuntimeError('store is on fire')))

    with pytest.raises(RuntimeError, match='store is on fire'):
        await request_list.persist_state()


async def test_close_persists_state_and_stops_listening() -> None:
    """Leaving the context persists the state once more, and later PERSIST_STATE events no longer persist it."""
    async with EventManager() as event_manager:
        service_locator.set_event_manager(event_manager)
        kvs = await KeyValueStore.open()

        async with RequestList(URLS, persist_state_key='state') as request_list:
            request = await request_list.fetch_next_request()
            assert request is not None
            await request_list.mark_request_as_handled(request)

        assert (await kvs.get_value('state'))['nextIndex'] == 1

        await request_list.fetch_next_request()
        event_manager.emit(event=Event.PERSIST_STATE, event_data=EventPersistStateData(is_migrating=False))
        await event_manager.wait_for_all_listeners_to_complete()

        assert (await kvs.get_value('state'))['nextIndex'] == 1


async def test_name_derives_persistence_keys() -> None:
    """A list with a `name` and no explicit keys persists its progress and requests under keys derived from the name."""
    async with RequestList(URLS, name='my-list') as request_list:
        request = await request_list.fetch_next_request()
        assert request is not None
        await request_list.mark_request_as_handled(request)

    kvs = await KeyValueStore.open()
    assert (await kvs.get_value('CRAWLEE_REQUEST_LIST_STATE_my-list'))['nextIndex'] == 1
    assert await kvs.get_value('CRAWLEE_REQUEST_LIST_REQUESTS_my-list') is not None


@pytest.mark.parametrize(
    ('name', 'persist_requests_key'),
    [
        pytest.param('my list', None, id='name'),
        pytest.param(None, 'a/b', id='persist-requests-key'),
    ],
)
def test_invalid_persist_key_raises(name: str | None, persist_requests_key: str | None) -> None:
    """A persistence key that isn't a valid key-value store key, also one built from `name`, raises `ValueError`."""
    with pytest.raises(ValueError, match='A key-value store key must'):
        RequestList(URLS, name=name, persist_requests_key=persist_requests_key)


async def test_named_list_restores_persisted_requests_on_restart(caplog: pytest.LogCaptureFixture) -> None:
    """A named list opened again ignores its new `requests` and serves the persisted ones from the saved position."""
    async with RequestList(URLS, name='my-list') as request_list:
        request = await request_list.fetch_next_request()
        assert request is not None
        await request_list.mark_request_as_handled(request)

    with caplog.at_level(logging.DEBUG, logger='crawlee.request_loaders._request_list'):
        async with RequestList(['https://other.placeholder.com'], name='my-list') as request_list:
            request = await request_list.fetch_next_request()

    assert request is not None
    assert request.url == URLS[1]
    assert any('CRAWLEE_REQUEST_LIST_REQUESTS_my-list' in record.getMessage() for record in caplog.records)


async def test_empty_persist_requests_key_keeps_name_without_persisting_requests() -> None:
    """An empty `persist_requests_key` keeps the `name` and its progress key, but doesn't persist the requests."""
    async with RequestList(URLS, name='my-list', persist_requests_key='') as request_list:
        request = await request_list.fetch_next_request()
        assert request is not None
        await request_list.mark_request_as_handled(request)
        assert request_list.name == 'my-list'

    kvs = await KeyValueStore.open()
    assert await kvs.get_value('CRAWLEE_REQUEST_LIST_REQUESTS_my-list') is None
    assert (await kvs.get_value('CRAWLEE_REQUEST_LIST_STATE_my-list'))['nextIndex'] == 1


async def test_reads_requests_record_as_json_object() -> None:
    """A requests record stored as a JSON object with a `requests` field is read too."""
    kvs = await KeyValueStore.open()
    requests = [Request.from_url(url).model_dump(mode='json', by_alias=True) for url in URLS]
    await kvs.set_value('json-requests', {'requests': requests})

    request_list = RequestList(['https://other.placeholder.com'], persist_requests_key='json-requests')
    request = await request_list.fetch_next_request()

    assert request is not None
    assert request.url == URLS[0]


async def test_explicit_persist_requests_key_overrides_name() -> None:
    """An explicit `persist_requests_key` is used as it is, even when the list has a `name`."""
    async with RequestList(URLS, name='my-list', persist_requests_key='my-requests') as request_list:
        await request_list.fetch_next_request()

    kvs = await KeyValueStore.open()
    assert await kvs.get_value('my-requests') is not None
    assert await kvs.get_value('CRAWLEE_REQUEST_LIST_REQUESTS_my-list') is None


async def test_close_before_first_use_stops_listening() -> None:
    """A list closed before its first use doesn't persist on PERSIST_STATE events once it's used."""
    async with EventManager() as event_manager:
        service_locator.set_event_manager(event_manager)
        kvs = await KeyValueStore.open()
        request_list = RequestList(URLS, persist_state_key='state')
        await request_list.close()

        await request_list.fetch_next_request()
        event_manager.emit(event=Event.PERSIST_STATE, event_data=EventPersistStateData(is_migrating=False))
        await event_manager.wait_for_all_listeners_to_complete()

        assert (await kvs.get_value('state'))['nextIndex'] == 0


async def test_close_before_failed_first_use_stops_listening(monkeypatch: pytest.MonkeyPatch) -> None:
    """A list closed before a first use that fails doesn't persist on PERSIST_STATE events."""
    async with EventManager() as event_manager:
        service_locator.set_event_manager(event_manager)
        kvs = await KeyValueStore.open()
        state = RequestListState(next_index=1, next_unique_key='https://unknown.placeholder.com')
        request_list = RequestList(URLS, persist_state_key='state', state=state)
        await request_list.close()

        with pytest.raises(RuntimeError, match='Mismatch at index 1'):
            await request_list.fetch_next_request()

        set_value = AsyncMock()
        monkeypatch.setattr(kvs, 'set_value', set_value)
        event_manager.emit(event=Event.PERSIST_STATE, event_data=EventPersistStateData(is_migrating=False))
        await event_manager.wait_for_all_listeners_to_complete()

        set_value.assert_not_called()


async def test_requests_store_taken_at_creation() -> None:
    """A list keeps its requests in the storage backend of the service locator active when it's created."""
    storage_backend = MemoryStorageBackend()
    context = copy_context()
    context.run(active_service_locator.set, ServiceLocator(storage_backend=storage_backend))
    key = 'bound-requests'

    first_list = context.run(RequestList, ['https://a.placeholder.com'], persist_requests_key=key)
    await first_list.fetch_next_request()
    second_list = context.run(RequestList, ['https://b.placeholder.com'], persist_requests_key=key)
    request = await second_list.fetch_next_request()

    assert request is not None
    assert request.url == 'https://a.placeholder.com'
    kvs = await KeyValueStore.open(storage_backend=storage_backend)
    assert await kvs.get_value(key) is not None
