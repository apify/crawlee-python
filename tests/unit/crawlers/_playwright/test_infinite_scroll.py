from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, Mock, patch

import pytest
from playwright.async_api import Page

from crawlee.crawlers._playwright._utils import infinite_scroll


async def test_infinite_scroll_sync_callback() -> None:
    """A synchronous callback can continue once and then stop without another scroll."""
    page = Mock(spec=Page)
    page.evaluate.return_value = 1000
    page.mouse.wheel = AsyncMock()
    stop = Mock(side_effect=[False, True])

    await infinite_scroll(page, stop_scroll_callback=stop)

    assert page.mouse.wheel.await_count == stop.call_count == 2
    page.remove_listener.assert_called_once_with('request', page.on.call_args.args[1])


async def test_infinite_scroll_slow_callback() -> None:
    """A slow callback that returns False allows the next scroll even when the network is idle."""
    page = Mock(spec=Page)
    page.evaluate.return_value = 1000
    page.mouse.wheel = AsyncMock()
    page.wait_for_timeout = AsyncMock()

    async def stop() -> bool:
        if page.mouse.wheel.await_count == 1:
            await asyncio.sleep(4)
            return False
        return True

    await infinite_scroll(page, stop_scroll_callback=stop)

    assert page.mouse.wheel.await_count == 2


async def test_infinite_scroll_idle_time_accumulates_across_callbacks() -> None:
    """A quiet page stops after four seconds of scrolling even when every callback returns False."""
    page = Mock(spec=Page)
    page.evaluate.return_value = 1000
    page.mouse.wheel = AsyncMock()
    elapsed = 0.0

    async def wait_for_timeout(milliseconds: int) -> None:
        nonlocal elapsed
        elapsed += milliseconds / 1000

    async def stop() -> bool:
        nonlocal elapsed
        elapsed += 2
        return False

    page.wait_for_timeout.side_effect = wait_for_timeout
    with patch('crawlee.crawlers._playwright._utils.monotonic', side_effect=lambda: elapsed):
        await infinite_scroll(page, stop_scroll_callback=stop)

    assert page.mouse.wheel.await_count == 16
    page.remove_listener.assert_called_once_with('request', page.on.call_args.args[1])


async def test_infinite_scroll_callback_error() -> None:
    """A failing callback propagates its error and releases the request listener."""
    page = Mock(spec=Page)
    page.evaluate.return_value = 1000
    page.mouse.wheel = AsyncMock()
    stop = AsyncMock(side_effect=ValueError('Cannot read items'))

    with pytest.raises(ValueError, match='Cannot read items'):
        await infinite_scroll(page, stop_scroll_callback=stop)

    stop.assert_awaited_once()
    page.remove_listener.assert_called_once_with('request', page.on.call_args.args[1])
