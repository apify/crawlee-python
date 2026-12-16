from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from unittest.mock import create_autospec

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
from crawlee.storages import RequestQueue


@dataclass
class TestInput:
    __test__ = False

    request_loader_items: list[str | Request | None]
    request_manager_items: list[str | Request]
    discovered_items: list[Request]
    expected_result: set[str]


@pytest.mark.parametrize(
    argnames='test_input',
    argvalues=[
        pytest.param(
            TestInput(
                request_loader_items=['https://a.placeholder.com', 'https://b.placeholder.com'],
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


async def test_failed_transfer_fetches_from_manager() -> None:
    """Test that a request the manager refuses is dropped, and the fetch still returns the manager's next request."""
    loader = create_autospec(RequestLoader, instance=True, spec_set=True)
    loader.check_readiness.return_value = ReadyStatus()
    refused = Request.from_url('https://refused.placeholder.com')
    loader.fetch_next_request.return_value = refused
    manager = create_autospec(RequestManager, instance=True, spec_set=True)
    manager.add_request.side_effect = RuntimeError('refused')
    manager.fetch_next_request.return_value = Request.from_url('https://a.placeholder.com')

    request = await RequestManagerTandem(loader, manager).fetch_next_request()

    assert request is not None
    assert request.url == 'https://a.placeholder.com'
    loader.mark_request_as_handled.assert_awaited_once_with(refused)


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
