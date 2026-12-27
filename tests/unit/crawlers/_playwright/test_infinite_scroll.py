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

    async def evaluate(_: str) -> int:
        await asyncio.sleep(0)
        return page.evaluate.return_value

    page.evaluate.side_effect = evaluate
    page.mouse.wheel = AsyncMock()
    return page


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch, page: Mock) -> Mock:
    """Advance the clock on each scroll pause and let the network checker run."""
    clock = Mock(return_value=0.0)
    monkeypatch.setattr('crawlee.crawlers._playwright._utils.monotonic', clock)
    tick = asyncio.Event()

    async def sleep(seconds: float) -> None:
        deadline = clock.return_value + seconds
        while clock.return_value < deadline:
            await tick.wait()
            tick.clear()

    async def advance(seconds: float) -> None:
        clock.return_value += seconds
        tick.set()
        await asyncio.sleep(0)

    async def wait_for_timeout(milliseconds: int) -> None:
        await advance(milliseconds / 1000)

    scheduler = Mock(wraps=asyncio, sleep=AsyncMock(side_effect=sleep), CancelledError=asyncio.CancelledError)
    monkeypatch.setattr('crawlee.crawlers._playwright._utils.asyncio', scheduler)
    clock.advance = advance
    page.wait_for_timeout.side_effect = wait_for_timeout
    return clock


@pytest.mark.parametrize(
    'event_loop_delay',
    [pytest.param(0.0, id='slow-batch'), pytest.param(4.2, id='blocked-event-loop')],
)
async def test_infinite_scroll_passive_callback(page: Mock, clock: Mock, event_loop_delay: float) -> None:
    """A passive callback preserves the scrolls that reach a batch arriving after 4.2 seconds."""

    async def wait_for_timeout(milliseconds: int) -> None:
        if page.mouse.wheel.await_count == 1:
            page.on.call_args.args[1](Mock(spec=Request, resource_type='xhr'))
            clock.return_value += event_loop_delay
        await clock.advance(milliseconds / 1000)
        if clock.return_value >= 4.2:
            page.evaluate.return_value = 2000

    page.wait_for_timeout.side_effect = wait_for_timeout
    await infinite_scroll(page)
    expected_scrolls = page.mouse.wheel.await_count
    page.mouse.wheel.assert_any_await(delta_x=0, delta_y=2000)

    clock.return_value = 0.0
    page.evaluate.return_value = 1000
    page.mouse.wheel.reset_mock()
    await infinite_scroll(page, stop_scroll_callback=Mock(return_value=False))
    page.mouse.wheel.assert_any_await(delta_x=0, delta_y=2000)
    assert page.mouse.wheel.await_count == expected_scrolls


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
            await clock.advance(4)
            return False
        return True

    await infinite_scroll(page, stop_scroll_callback=stop)

    assert page.mouse.wheel.await_count == 2


async def test_infinite_scroll_idle_time_accumulates_across_callbacks(page: Mock, clock: Mock) -> None:
    """The initial check and three more quiet checks stop scrolling despite slow callbacks."""

    async def stop() -> bool:
        await clock.advance(2)
        return False

    await infinite_scroll(page, stop_scroll_callback=stop)

    assert page.mouse.wheel.await_count == 12
    page.remove_listener.assert_called_once_with('request', page.on.call_args.args[1])


@pytest.mark.parametrize(
    'during_callback',
    [pytest.param(False, id='between-callbacks'), pytest.param(True, id='during-callback')],
)
async def test_infinite_scroll_request_resets_idle_time(page: Mock, clock: Mock, *, during_callback: bool) -> None:
    """A fetch before the last quiet check gives the page four more checks to load items."""
    request = Mock(spec=Request, resource_type='fetch')

    async def wait_for_timeout(milliseconds: int) -> None:
        if not during_callback and page.mouse.wheel.await_count == 11:
            page.on.call_args.args[1](request)
        await clock.advance(milliseconds / 1000)

    async def stop() -> bool:
        await clock.advance(2)
        if during_callback and page.mouse.wheel.await_count == 11:
            page.on.call_args.args[1](request)
        await clock.advance(2)
        return False

    page.wait_for_timeout.side_effect = wait_for_timeout
    await infinite_scroll(page, stop_scroll_callback=stop)

    assert page.mouse.wheel.await_count == 28


async def test_infinite_scroll_callback_error(page: Mock) -> None:
    """A failing callback propagates its error and releases the request listener."""
    stop = AsyncMock(side_effect=ValueError('Cannot read items'))

    with pytest.raises(ValueError, match='Cannot read items'):
        await infinite_scroll(page, stop_scroll_callback=stop)

    stop.assert_awaited_once()
    page.remove_listener.assert_called_once_with('request', page.on.call_args.args[1])
