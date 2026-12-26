from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import count
from typing import Any, Literal
from unittest.mock import DEFAULT, AsyncMock, Mock, create_autospec

import pytest

from crawlee import Request
from crawlee.request_loaders import (
    FinishedStatus,
    RateLimitedSignal,
    ReadyStatus,
    RequestList,
    RequestLoader,
    RequestManager,
    RequestManagerTandem,
    RequestSourceStatus,
    StalledStatus,
    WaitingStatus,
)
from crawlee.storage_backends.models import ProcessedRequest
from crawlee.storages import RequestQueue


@dataclass
class TestInput:
    __test__ = False

    request_loader_items: list[Request | None]
    request_manager_items: list[str | Request]
    discovered_items: list[Request]
    expected_result: set[str]


@pytest.mark.parametrize(
    argnames='test_input',
    argvalues=[
        pytest.param(
            TestInput(
                request_loader_items=[
                    Request.from_url('https://a.placeholder.com'),
                    Request.from_url('https://b.placeholder.com'),
                ],
                request_manager_items=[],
                discovered_items=[Request.from_url('https://c.placeholder.com')],
                expected_result={
                    'https://a.placeholder.com',
                    'https://b.placeholder.com',
                    'https://c.placeholder.com',
                },
            ),
            id='basic-usage',
        ),
        pytest.param(
            TestInput(
                request_loader_items=[
                    Request.from_url('https://a.placeholder.com'),
                    None,
                    Request.from_url('https://c.placeholder.com'),
                ],
                request_manager_items=['https://b.placeholder.com', 'http://d.com'],
                discovered_items=[],
                expected_result={
                    'https://a.placeholder.com',
                    'https://b.placeholder.com',
                    'https://c.placeholder.com',
                    'http://d.com',
                },
            ),
            id='wait-for-read-only-source',
        ),
    ],
)
async def test_basic_functionality(test_input: TestInput) -> None:
    """Test that the tandem serves requests from both the loader and the manager."""
    request_queue = await RequestQueue.open()

    if test_input.request_manager_items:
        await request_queue.add_requests(test_input.request_manager_items)

    mock_request_loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    mock_request_loader.fetch_next_request.side_effect = lambda: test_input.request_loader_items.pop(0)
    mock_request_loader.check_readiness.side_effect = lambda: (
        ReadyStatus() if test_input.request_loader_items else FinishedStatus()
    )

    tandem = RequestManagerTandem(mock_request_loader, request_queue)
    processed = set[str]()

    while (await tandem.check_readiness()).status != 'finished':
        request = await tandem.fetch_next_request()
        assert request is not None
        processed.add(request.url)

        for new_request in test_input.discovered_items:
            await tandem.add_request(new_request)

        await tandem.mark_request_as_handled(request)

    assert processed == test_input.expected_result


async def test_purge_forwards_to_the_manager() -> None:
    """Test that purging the tandem purges its manager and leaves the loader alone."""
    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    manager = create_autospec(RequestManager, instance=True, spec_set=True)

    await RequestManagerTandem(loader, manager).purge()

    manager.purge.assert_awaited_once_with()
    assert loader.mock_calls == []


READY_AT = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.mark.parametrize(
    ('loader_status', 'manager_status', 'expected'),
    [
        pytest.param(ReadyStatus(), FinishedStatus(), ReadyStatus(), id='ready-loader'),
        pytest.param(
            FinishedStatus(), WaitingStatus(ready_at=READY_AT), WaitingStatus(ready_at=READY_AT), id='waiting'
        ),
        pytest.param(WaitingStatus(), StalledStatus('stuck'), WaitingStatus(), id='waiting-masks-stalled'),
        pytest.param(FinishedStatus(), StalledStatus('stuck'), StalledStatus('stuck'), id='stalled'),
        pytest.param(FinishedStatus(), FinishedStatus(), FinishedStatus(), id='finished'),
    ],
)
async def test_readiness_joins_sources(
    loader_status: RequestSourceStatus,
    manager_status: RequestSourceStatus,
    expected: RequestSourceStatus,
) -> None:
    """Test that the tandem reports the loader and the manager as one source."""
    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    loader.check_readiness.return_value = loader_status
    manager = create_autospec(RequestManager, instance=True, spec_set=True)
    manager.check_readiness.return_value = manager_status

    assert await RequestManagerTandem(loader, manager).check_readiness() == expected


async def test_ready_loader_skips_manager() -> None:
    """Test that a ready loader answers without probing the manager."""
    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    loader.check_readiness.return_value = ReadyStatus()
    manager = create_autospec(RequestManager, instance=True, spec_set=True)

    assert (await RequestManagerTandem(loader, manager).check_readiness()).status == 'ready'
    manager.check_readiness.assert_not_awaited()


async def test_transfers_only_when_loader_ready() -> None:
    """Test that a loader that isn't ready doesn't block the manager's requests."""
    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    loader.check_readiness.return_value = WaitingStatus()
    manager = create_autospec(RequestManager, instance=True, spec_set=True)
    manager.fetch_next_request.return_value = Request.from_url('https://a.placeholder.com')

    request = await RequestManagerTandem(loader, manager).fetch_next_request()

    assert request is not None
    assert request.url == 'https://a.placeholder.com'
    loader.fetch_next_request.assert_not_awaited()


@pytest.mark.parametrize(
    ('add_error', 'expected_log'),
    [
        pytest.param(
            RuntimeError('refused'),
            'Adding request from the RequestLoader to the RequestManager failed, the request has been dropped',
            id='add-raises',
        ),
        pytest.param(
            None,
            'The RequestManager did not add the request from the RequestLoader, the request has been dropped',
            id='add-returns-none',
        ),
    ],
)
async def test_failed_transfer_fetches_from_manager(
    add_error: Exception | None, expected_log: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that a refused request is dropped with an error log, and the fetch returns the manager's next request."""
    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    loader.check_readiness.return_value = ReadyStatus()
    refused = Request.from_url('https://refused.placeholder.com')
    loader.fetch_next_request.return_value = refused
    manager = create_autospec(RequestManager, instance=True, spec_set=True)
    manager.add_request.side_effect = add_error
    manager.add_request.return_value = None
    manager.fetch_next_request.return_value = Request.from_url('https://a.placeholder.com')

    with caplog.at_level(logging.ERROR):
        request = await RequestManagerTandem(loader, manager).fetch_next_request()

    assert request is not None
    assert request.url == 'https://a.placeholder.com'
    loader.mark_request_as_handled.assert_awaited_once_with(refused)
    assert [record.getMessage() for record in caplog.records] == [expected_log]


async def test_fetch_skips_handled_requests() -> None:
    """A fetch moves the loader's requests until one the manager hasn't handled, and returns that one."""
    manager = await RequestQueue.open()
    handled_urls = ['https://a.placeholder.com', 'https://b.placeholder.com']
    await manager.add_requests(handled_urls)
    while handled := await manager.fetch_next_request():
        await manager.mark_request_as_handled(handled)
    tandem = RequestManagerTandem(RequestList([*handled_urls, 'https://c.placeholder.com']), manager)

    request = await tandem.fetch_next_request()

    assert request is not None
    assert request.url == 'https://c.placeholder.com'


async def test_fetch_limits_skip_duration(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fetch out of skip time takes the manager's next request, and the next fetch goes on with the loader's."""
    # Each skipped request takes 5 seconds, so the second one uses up the skip time.
    clock = Mock(monotonic=Mock(side_effect=count(step=5)))
    monkeypatch.setattr('crawlee.request_loaders._request_manager_tandem.time', clock)
    manager = await RequestQueue.open()
    handled_urls = ['https://a.placeholder.com', 'https://b.placeholder.com']
    await manager.add_requests(handled_urls)
    while handled := await manager.fetch_next_request():
        await manager.mark_request_as_handled(handled)
    await manager.add_request('https://queued.placeholder.com')
    tandem = RequestManagerTandem(RequestList([*handled_urls, 'https://new.placeholder.com']), manager)

    first = await tandem.fetch_next_request()

    assert first is not None
    assert first.url == 'https://queued.placeholder.com'
    second = await tandem.fetch_next_request()
    assert second is not None
    assert second.url == 'https://new.placeholder.com'


def _hold_calls(
    source: RequestLoader, method: str, monkeypatch: pytest.MonkeyPatch
) -> tuple[asyncio.Event, asyncio.Event]:
    """Hold the calls of `method` on `source`. Returns an event set once a call is held, and one that releases them."""
    held = asyncio.Event()
    released = asyncio.Event()
    call = getattr(source, method)

    async def held_call(*args: Any, **kwargs: Any) -> Any:
        held.set()
        await released.wait()
        return await call(*args, **kwargs)

    monkeypatch.setattr(source, method, held_call)
    return held, released


@pytest.mark.parametrize(
    'held_source',
    [
        pytest.param('loader', id='leaving-loader'),
        pytest.param('manager', id='moving-to-manager'),
    ],
)
async def test_readiness_waits_for_transfer(
    held_source: Literal['loader', 'manager'], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A request that a concurrent fetch is moving from the loader to the manager isn't reported as ready."""
    loader = RequestList(['https://a.placeholder.com', 'https://b.placeholder.com'])
    manager = await RequestQueue.open()
    tandem = RequestManagerTandem(loader, manager)
    # A fetch that has ended doesn't affect the wait for the next one.
    assert await tandem.fetch_next_request() is not None
    held, released = _hold_calls(loader if held_source == 'loader' else manager, 'fetch_next_request', monkeypatch)

    fetch = asyncio.create_task(tandem.fetch_next_request())
    await held.wait()
    readiness = asyncio.create_task(tandem.check_readiness())
    # Gives the check time to answer before the fetch ends if it doesn't wait for the fetch.
    await asyncio.wait([readiness], timeout=0.1)
    released.set()

    assert await fetch is not None
    assert (await readiness).status == 'waiting'


async def test_readiness_waits_for_skipping_fetch(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fetch that skips a request the manager has handled is waited for until it takes the manager's next one."""
    manager = await RequestQueue.open()
    await manager.add_requests(['https://a.placeholder.com', 'https://b.placeholder.com'])
    handled = await manager.fetch_next_request()
    assert handled is not None
    await manager.mark_request_as_handled(handled)
    tandem = RequestManagerTandem(RequestList(['https://a.placeholder.com']), manager)
    held, released = _hold_calls(manager, 'fetch_next_request', monkeypatch)

    fetch = asyncio.create_task(tandem.fetch_next_request())
    await held.wait()
    readiness = asyncio.create_task(tandem.check_readiness())
    # Gives the check time to answer before the fetch ends if it doesn't wait for the fetch.
    await asyncio.wait([readiness], timeout=0.1)
    released.set()

    request = await fetch
    assert request is not None
    assert request.url == 'https://b.placeholder.com'
    assert (await readiness).status == 'waiting'


async def test_fetch_waiting_in_loader_keeps_manager_ready() -> None:
    """The manager's requests are reported as ready while a fetch waits in a loader that has none."""
    waiting_in_loader = asyncio.Event()

    async def wait_in_loader() -> None:
        loader.check_readiness.return_value = WaitingStatus()
        waiting_in_loader.set()
        await asyncio.Event().wait()

    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    loader.check_readiness.return_value = ReadyStatus()
    loader.fetch_next_request.side_effect = wait_in_loader
    manager = create_autospec(RequestManager, instance=True, spec_set=True)
    manager.check_readiness.return_value = ReadyStatus()
    tandem = RequestManagerTandem(loader, manager)

    fetch = asyncio.create_task(tandem.fetch_next_request())
    await waiting_in_loader.wait()
    readiness = await asyncio.wait_for(tandem.check_readiness(), timeout=5)
    fetch.cancel()
    await asyncio.wait([fetch])

    assert readiness.status == 'ready'


async def test_transfer_keeps_loader_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    """The loader's next request is reported as ready while another one is still moving to the manager."""
    manager = await RequestQueue.open()
    tandem = RequestManagerTandem(RequestList(['https://a.placeholder.com', 'https://b.placeholder.com']), manager)
    held, released = _hold_calls(manager, 'fetch_next_request', monkeypatch)

    fetch = asyncio.create_task(tandem.fetch_next_request())
    await held.wait()
    readiness = await asyncio.wait_for(tandem.check_readiness(), timeout=5)
    released.set()
    await fetch

    assert readiness.status == 'ready'


@pytest.mark.parametrize(
    ('held_source', 'held_method', 'new_tandem'),
    [
        pytest.param('loader', 'fetch_next_request', False, id='leaving-loader'),
        pytest.param('manager', 'add_request', False, id='adding-to-manager'),
        pytest.param('loader', 'mark_request_as_handled', False, id='marking-in-loader'),
        pytest.param('manager', 'fetch_next_request', False, id='moving-to-manager'),
        pytest.param('manager', 'add_request', True, id='adding-to-manager-new-tandem'),
        pytest.param('loader', 'mark_request_as_handled', True, id='marking-in-loader-new-tandem'),
    ],
)
async def test_readiness_after_cancelled_fetch(
    held_source: Literal['loader', 'manager'], held_method: str, *, new_tandem: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A cancelled fetch leaves its request ready to this or a new tandem, which finishes once it handles it."""
    loader = RequestList(['https://a.placeholder.com'])
    manager = await RequestQueue.open()
    tandem = RequestManagerTandem(loader, manager)
    held, released = _hold_calls(loader if held_source == 'loader' else manager, held_method, monkeypatch)

    fetch = asyncio.create_task(tandem.fetch_next_request())
    await held.wait()
    fetch.cancel()
    await asyncio.wait([fetch], timeout=5)
    if new_tandem:
        tandem = RequestManagerTandem(loader, manager)

    assert fetch.cancelled()
    assert (await asyncio.wait_for(tandem.check_readiness(), timeout=5)).status == 'ready'
    released.set()
    request = await tandem.fetch_next_request()
    assert request is not None
    assert request.url == 'https://a.placeholder.com'
    await tandem.mark_request_as_handled(request)
    assert (await tandem.check_readiness()).status == 'finished'


async def test_cancelled_fetches_keep_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    """The requests of several fetches cancelled while adding them to the manager all go to later fetches."""
    urls = ['https://a.placeholder.com', 'https://b.placeholder.com']
    manager = await RequestQueue.open()
    tandem = RequestManagerTandem(RequestList(urls), manager)
    held, released = _hold_calls(manager, 'add_request', monkeypatch)

    fetches = list[asyncio.Task[Request | None]]()
    for _ in urls:
        held.clear()
        fetches.append(asyncio.create_task(tandem.fetch_next_request()))
        await held.wait()
    for fetch in fetches:
        fetch.cancel()
    await asyncio.wait(fetches, timeout=5)
    assert all(fetch.cancelled() for fetch in fetches)
    released.set()

    served = set[str]()
    for _ in urls:
        request = await tandem.fetch_next_request()
        assert request is not None
        served.add(request.url)
        await tandem.mark_request_as_handled(request)

    assert served == set(urls)
    assert (await tandem.check_readiness()).status == 'finished'


async def test_failed_mark_doesnt_block_fetches(monkeypatch: pytest.MonkeyPatch) -> None:
    """A mark that always fails raises in one fetch, and the next fetches serve both requests."""
    urls = ['https://a.placeholder.com', 'https://b.placeholder.com']
    loader = RequestList(urls)
    manager = await RequestQueue.open()
    tandem = RequestManagerTandem(loader, manager)

    def fail_first_url(request: Request) -> Any:
        if request.url == urls[0]:
            raise RuntimeError('mark failed')
        return DEFAULT

    monkeypatch.setattr(
        loader,
        'mark_request_as_handled',
        AsyncMock(wraps=loader.mark_request_as_handled, side_effect=fail_first_url),
    )

    with pytest.raises(RuntimeError, match='mark failed'):
        await tandem.fetch_next_request()
    served = set[str]()
    for _ in urls:
        request = await tandem.fetch_next_request()
        assert request is not None
        served.add(request.url)

    assert served == set(urls)


async def test_closed_fetch_keeps_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fetch closed while adding its request to the manager leaves the request to the next fetch."""
    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    loader.check_readiness.return_value = ReadyStatus()
    loader.fetch_next_request.return_value = Request.from_url('https://a.placeholder.com')
    manager = await RequestQueue.open()
    held, released = _hold_calls(manager, 'add_request', monkeypatch)
    tandem = RequestManagerTandem(loader, manager)

    fetch = tandem.fetch_next_request()
    fetch.send(None)
    assert held.is_set()
    fetch.close()
    released.set()
    loader.check_readiness.return_value = WaitingStatus()

    request = await tandem.fetch_next_request()
    assert request is not None
    assert request.url == 'https://a.placeholder.com'


async def test_nested_tandem_keeps_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fetch cancelled during the inner move of a tandem over a tandem leaves the request to a new outer tandem."""
    inner_manager = await RequestQueue.open()
    outer_manager = await RequestQueue.open(alias='outer')
    inner = RequestManagerTandem(RequestList(['https://a.placeholder.com']), inner_manager)
    held, released = _hold_calls(inner_manager, 'add_request', monkeypatch)

    fetch = asyncio.create_task(RequestManagerTandem(inner, outer_manager).fetch_next_request())
    await held.wait()
    fetch.cancel()
    await asyncio.wait([fetch], timeout=5)
    assert fetch.cancelled()
    released.set()

    outer = RequestManagerTandem(inner, outer_manager)
    request = await outer.fetch_next_request()
    assert request is not None
    assert request.url == 'https://a.placeholder.com'
    await outer.mark_request_as_handled(request)
    assert (await outer.check_readiness()).status == 'finished'


async def test_moved_request_stays_unhandled() -> None:
    """The request the manager gets stays unhandled when the loader's mark sets `handled_at` on the loader's request."""

    async def mark_as_handled(request: Request) -> None:
        request.handled_at = READY_AT

    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    loader.check_readiness.return_value = ReadyStatus()
    loader.fetch_next_request.return_value = Request.from_url('https://a.placeholder.com')
    loader.mark_request_as_handled.side_effect = mark_as_handled
    manager = create_autospec(RequestManager, instance=True, spec_set=True)
    manager.add_request.return_value = ProcessedRequest(
        unique_key='https://a.placeholder.com', was_already_present=False, was_already_handled=False
    )

    await RequestManagerTandem(loader, manager).fetch_next_request()

    added = manager.add_request.await_args.args[0]
    assert added.url == 'https://a.placeholder.com'
    assert added.handled_at is None


async def test_total_count_counts_moved_once() -> None:
    """Test that a request moved from the loader to the manager counts once in the total."""
    tandem = RequestManagerTandem(
        RequestList(['https://a.placeholder.com', 'https://b.placeholder.com']), await RequestQueue.open()
    )

    while (await tandem.check_readiness()).status != 'finished':
        request = await tandem.fetch_next_request()
        assert request is not None
        await tandem.mark_request_as_handled(request)

    assert await tandem.get_total_count() == 2
    assert await tandem.get_pending_count() == 0


async def test_pending_count_sums_sources() -> None:
    """Test that the pending count adds up the pending requests of the loader and the manager."""
    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    loader.get_pending_count.return_value = 2
    manager = create_autospec(RequestManager, instance=True, spec_set=True)
    manager.get_pending_count.return_value = 3

    assert await RequestManagerTandem(loader, manager).get_pending_count() == 5


@pytest.mark.parametrize(
    'accepted',
    [
        pytest.param(True, id='accepted'),
        pytest.param(False, id='refused'),
    ],
)
def test_pacing_signal_forwarded_to_manager(*, accepted: bool) -> None:
    """Test that the tandem forwards a pacing signal to its manager and returns the manager's answer."""
    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    manager = create_autospec(RequestManager, instance=True, spec_set=True)
    manager.record_pacing_signal.return_value = accepted
    signal = RateLimitedSignal('https://a.placeholder.com')

    assert RequestManagerTandem(loader, manager).record_pacing_signal(signal) is accepted
    manager.record_pacing_signal.assert_called_once_with(signal)


async def test_processing_time_forwards_to_manager() -> None:
    """Test that the tandem passes an expected processing time to its manager and leaves the loader alone."""
    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    manager = create_autospec(RequestManager, instance=True, spec_set=True)

    await RequestManagerTandem(loader, manager).set_expected_request_processing_time(timedelta(minutes=10))

    manager.set_expected_request_processing_time.assert_awaited_once_with(timedelta(minutes=10))
    assert loader.mock_calls == []


async def test_extend_forwards_to_manager() -> None:
    """Test that the tandem passes a lock extension to its manager and returns its result."""
    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    manager = create_autospec(RequestManager, instance=True, spec_set=True)
    manager.extend_request_processing_time.return_value = True
    request = Request.from_url('https://example.com/1')

    assert await RequestManagerTandem(loader, manager).extend_request_processing_time(request, timedelta(minutes=1))
    manager.extend_request_processing_time.assert_awaited_once_with(request, timedelta(minutes=1))
    assert loader.mock_calls == []


@pytest.mark.parametrize(
    ('method', 'was_already_handled'),
    [
        pytest.param('mark_request_as_handled', True, id='mark'),
        pytest.param('reclaim_request', False, id='reclaim'),
    ],
)
async def test_mark_and_reclaim_return_result(
    method: Literal['mark_request_as_handled', 'reclaim_request'], *, was_already_handled: bool
) -> None:
    """Test that the tandem returns the manager's result of marking or reclaiming a request."""
    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    manager = create_autospec(RequestManager, instance=True, spec_set=True)
    request = Request.from_url('https://example.com/1')
    processed = ProcessedRequest(
        unique_key=request.unique_key, was_already_present=True, was_already_handled=was_already_handled
    )
    getattr(manager, method).return_value = processed
    tandem = RequestManagerTandem(loader, manager)

    result = await getattr(tandem, method)(request)

    assert result is processed
