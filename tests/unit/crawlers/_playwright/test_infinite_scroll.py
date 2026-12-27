from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, Mock

import pytest
from playwright.async_api import Page, Request

from crawlee.crawlers._playwright._utils import infinite_scroll


@pytest.fixture
def page() -> Mock:
    """Provide a page with a scrollable body."""
    page = Mock(spec=Page)
    page.evaluate.return_value = 1000
    page.mouse.wheel = AsyncMock()
    return page


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Control elapsed time without waiting for the browser."""
    clock = Mock(return_value=0.0)
    monkeypatch.setattr('crawlee.crawlers._playwright._utils.monotonic', clock)
    return clock


@pytest.mark.parametrize(
    'event_loop_delay',
    [pytest.param(0.0, id='slow-batch'), pytest.param(4.2, id='blocked-event-loop')],
)
async def test_infinite_scroll_without_callback(
    page: Mock, clock: Mock, monkeypatch: pytest.MonkeyPatch, event_loop_delay: float
) -> None:
    """A batch arriving 4.2 seconds after a request still gets another scroll."""

    async def check_interval(seconds: float) -> None:
        # One network check spans four 250 ms scroll pauses.
        for _ in range(int(seconds * 4)):
            await asyncio.sleep(0)

    async def wait_for_timeout(milliseconds: int) -> None:
        await asyncio.sleep(0)
        if page.mouse.wheel.await_count == 1:
            page.on.call_args.args[1](Mock(spec=Request, resource_type='xhr'))
            clock.return_value += event_loop_delay
        clock.return_value += milliseconds / 1000

    scheduler = Mock(wraps=asyncio, sleep=AsyncMock(side_effect=check_interval))
    monkeypatch.setattr('crawlee.crawlers._playwright._utils.asyncio', scheduler)
    page.wait_for_timeout.side_effect = wait_for_timeout

    await infinite_scroll(page)

    # A scroll at 4.25 seconds can pick up the late batch. The first check sees the request at one second.
    assert page.mouse.wheel.await_count >= 18
    assert scheduler.sleep.await_count == 5
    page.remove_listener.assert_called_once_with('request', page.on.call_args.args[1])


async def test_infinite_scroll_sync_callback(page: Mock) -> None:
    """A synchronous callback can continue once and then stop without another scroll."""
    stop = Mock(side_effect=[False, True])

    await infinite_scroll(page, stop_scroll_callback=stop)

    assert page.mouse.wheel.await_count == stop.call_count == 2
    page.remove_listener.assert_called_once_with('request', page.on.call_args.args[1])


async def test_infinite_scroll_slow_callback(page: Mock, clock: Mock) -> None:
    """A slow callback that returns False allows the next scroll even when the network is idle."""

    async def stop() -> bool:
        if page.mouse.wheel.await_count == 1:
            clock.return_value += 4
            return False
        return True

    await infinite_scroll(page, stop_scroll_callback=stop)

    assert page.mouse.wheel.await_count == 2


async def test_infinite_scroll_idle_time_accumulates_across_callbacks(page: Mock, clock: Mock) -> None:
    """A quiet page stops after four seconds of scrolling even when every callback returns False."""

    async def wait_for_timeout(milliseconds: int) -> None:
        clock.return_value += milliseconds / 1000

    async def stop() -> bool:
        clock.return_value += 2
        return False

    page.wait_for_timeout.side_effect = wait_for_timeout
    await infinite_scroll(page, stop_scroll_callback=stop)

    assert page.mouse.wheel.await_count == 16
    page.remove_listener.assert_called_once_with('request', page.on.call_args.args[1])


@pytest.mark.parametrize(
    'during_callback',
    [pytest.param(False, id='between-callbacks'), pytest.param(True, id='during-callback')],
)
async def test_infinite_scroll_request_resets_idle_time(page: Mock, clock: Mock, *, during_callback: bool) -> None:
    """A fetch on the last idle scroll gives the page another four seconds to load items."""
    request = Mock(spec=Request, resource_type='fetch')

    async def wait_for_timeout(milliseconds: int) -> None:
        clock.return_value += milliseconds / 1000
        if not during_callback and page.mouse.wheel.await_count == 16:
            page.on.call_args.args[1](request)

    async def stop() -> bool:
        clock.return_value += 2
        if during_callback and page.mouse.wheel.await_count == 16:
            page.on.call_args.args[1](request)
        clock.return_value += 2
        return False

    page.wait_for_timeout.side_effect = wait_for_timeout
    await infinite_scroll(page, stop_scroll_callback=stop)

    assert page.mouse.wheel.await_count == 32


async def test_infinite_scroll_callback_error(page: Mock) -> None:
    """A failing callback propagates its error and releases the request listener."""
    stop = AsyncMock(side_effect=ValueError('Cannot read items'))

    with pytest.raises(ValueError, match='Cannot read items'):
        await infinite_scroll(page, stop_scroll_callback=stop)

    stop.assert_awaited_once()
    page.remove_listener.assert_called_once_with('request', page.on.call_args.args[1])
