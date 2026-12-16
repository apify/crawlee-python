from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, Mock

import pytest
from playwright.async_api import Browser, BrowserContext, Page

from crawlee.browsers import BrowserPool, PlaywrightBrowserController
from crawlee.browsers._browser_controller import BrowserController
from crawlee.browsers._browser_plugin import BrowserPlugin

if TYPE_CHECKING:
    from collections.abc import Sequence


def _make_controller(
    *,
    is_connected: bool = True,
    has_free_capacity: bool = True,
    is_opening_pages: bool = False,
    idle_time: timedelta = timedelta(seconds=0),
    new_page_side_effect: object = None,
) -> Mock:
    controller = Mock(spec=BrowserController)
    controller.AUTOMATION_LIBRARY = 'playwright'
    controller.is_browser_connected = is_connected
    controller.has_free_capacity = has_free_capacity
    controller.is_opening_pages = is_opening_pages
    controller.idle_time = idle_time
    controller.total_opened_pages = 0
    controller.pages = []
    controller.close = AsyncMock()
    if new_page_side_effect is not None:
        controller.new_page = AsyncMock(side_effect=new_page_side_effect)
    else:
        page = Mock()
        page.close = AsyncMock()
        controller.new_page = AsyncMock(return_value=page)
    return controller


def _make_plugin(controllers: Sequence[BrowserController | Mock]) -> Mock:
    plugin = Mock(spec=BrowserPlugin)
    plugin.AUTOMATION_LIBRARY = 'playwright'
    plugin.browser_type = 'chromium'
    plugin.browser_new_context_options = {}
    plugin.__aenter__ = AsyncMock(return_value=plugin)
    plugin.__aexit__ = AsyncMock(return_value=None)
    plugin.new_browser = AsyncMock(side_effect=list(controllers))
    return plugin


async def test_retires_browser_when_new_page_fails_on_disconnected_browser() -> None:
    """A browser that disconnects while `new_page` fails is retired and the next `new_page` launches a new browser."""
    broken_browser = _make_controller()

    async def crash_on_new_page(*_args: object, **_kwargs: object) -> None:
        broken_browser.is_browser_connected = False
        raise OSError('Target browser crashed')

    broken_browser.new_page = AsyncMock(side_effect=crash_on_new_page)
    healthy_browser = _make_controller()
    plugin = _make_plugin([broken_browser, healthy_browser])

    async with BrowserPool([plugin]) as pool:
        with pytest.raises(OSError, match='Target browser crashed'):
            await pool.new_page()

        assert broken_browser not in pool.active_browsers
        assert broken_browser in pool.inactive_browsers

        await pool.new_page()

        assert healthy_browser in pool.active_browsers
        broken_browser.new_page.assert_awaited_once()
        healthy_browser.new_page.assert_awaited_once()


async def test_retires_browser_when_new_page_times_out() -> None:
    """A browser whose `new_page` call times out is retired and not reused."""
    never_set = asyncio.Event()

    async def hang(*_args: object, **_kwargs: object) -> None:
        await never_set.wait()

    hung_browser = _make_controller(new_page_side_effect=hang)
    healthy_browser = _make_controller()
    plugin = _make_plugin([hung_browser, healthy_browser])

    async with BrowserPool([plugin], operation_timeout=timedelta(milliseconds=50)) as pool:
        with pytest.raises(TimeoutError, match='timed out'):
            await pool.new_page()

        assert hung_browser not in pool.active_browsers
        assert hung_browser in pool.inactive_browsers

        await pool.new_page()

        assert healthy_browser in pool.active_browsers
        healthy_browser.new_page.assert_awaited_once()


async def test_keeps_browser_active_when_new_page_fails_at_capacity() -> None:
    """Concurrent `new_page` calls racing for the last slot leave the connected browser active."""
    context = AsyncMock(spec=BrowserContext)

    def make_page() -> Mock:
        page = Mock(spec=Page)
        page.close = AsyncMock()
        page.on = Mock()
        return page

    context.new_page = AsyncMock(side_effect=make_page)
    playwright_browser = Mock(spec=Browser)
    playwright_browser.contexts = []
    playwright_browser.is_connected.return_value = True
    playwright_browser.new_context = AsyncMock(return_value=context)
    playwright_browser.close = AsyncMock()

    controller = PlaywrightBrowserController(
        playwright_browser,
        max_open_pages_per_browser=2,
        header_generator=None,
        fingerprint_generator=None,
    )
    plugin = _make_plugin([controller])
    first_hook_entered = asyncio.Event()
    second_hook_entered = asyncio.Event()
    release_hooks = asyncio.Event()

    async with BrowserPool([plugin]) as pool:
        # Open one page first so a single free slot remains for the two concurrent calls below.
        await pool.new_page()

        @pool.pre_page_create_hook
        async def sync_hook(*_args: object) -> None:
            if first_hook_entered.is_set():
                second_hook_entered.set()
            else:
                first_hook_entered.set()
            await release_hooks.wait()

        task_1 = asyncio.create_task(pool.new_page())
        task_2 = asyncio.create_task(pool.new_page())
        await asyncio.wait_for(second_hook_entered.wait(), timeout=5)
        release_hooks.set()

        results = await asyncio.gather(task_1, task_2, return_exceptions=True)

        assert sum(isinstance(result, ValueError) for result in results) == 1
        assert controller in pool.active_browsers
        assert controller not in pool.inactive_browsers
        plugin.new_browser.assert_awaited_once()


async def test_keeps_browser_active_when_new_page_fails_while_connected() -> None:
    """A non-timeout error on a still-connected browser (such as a config `TypeError`) leaves it active."""
    browser = _make_controller(new_page_side_effect=TypeError('unexpected keyword argument'))
    plugin = _make_plugin([browser])

    async with BrowserPool([plugin]) as pool:
        for _ in range(3):
            with pytest.raises(TypeError, match='unexpected keyword argument'):
                await pool.new_page()

        assert browser in pool.active_browsers
        assert browser not in pool.inactive_browsers
        plugin.new_browser.assert_awaited_once()


async def test_keeps_browser_active_when_pre_page_create_hook_times_out() -> None:
    """A timeout raised by a pre-page-create hook does not retire a healthy browser."""
    browser = _make_controller()
    plugin = _make_plugin([browser])
    hook = AsyncMock(side_effect=[asyncio.TimeoutError(), None])

    async with BrowserPool([plugin]) as pool:
        pool.pre_page_create_hook(hook)

        with pytest.raises(TimeoutError, match='timed out'):
            await pool.new_page()

        assert browser in pool.active_browsers
        assert browser not in pool.inactive_browsers

        await pool.new_page()

        plugin.new_browser.assert_awaited_once()
        browser.new_page.assert_awaited_once()


async def test_skips_and_retires_disconnected_browser() -> None:
    """A disconnected active browser is retired on lookup and skipped when opening a new page."""
    crashed_browser = _make_controller()
    fresh_browser = _make_controller()
    plugin = _make_plugin([crashed_browser, fresh_browser])

    async with BrowserPool([plugin]) as pool:
        await pool.new_page()
        assert crashed_browser in pool.active_browsers

        crashed_browser.is_browser_connected = False

        await pool.new_page()

        assert crashed_browser not in pool.active_browsers
        assert crashed_browser in pool.inactive_browsers
        assert fresh_browser in pool.active_browsers
        crashed_browser.new_page.assert_awaited_once()
        fresh_browser.new_page.assert_awaited_once()


async def test_identify_inactive_browsers_retires_disconnected_browser() -> None:
    """Disconnected browsers are retired immediately, while idle connected browsers wait for `is_opening_pages`."""
    disconnected_idle = _make_controller(is_connected=False, idle_time=timedelta(seconds=0))
    disconnected_opening = _make_controller(
        is_connected=False,
        is_opening_pages=True,
        idle_time=timedelta(seconds=0),
    )
    connected_idle_opening = _make_controller(
        is_connected=True,
        is_opening_pages=True,
        idle_time=timedelta(hours=2),
    )
    connected_active = _make_controller(is_connected=True, idle_time=timedelta(seconds=0))
    plugin = _make_plugin([])

    async with BrowserPool(
        [plugin],
        browser_inactive_threshold=timedelta(hours=1),
        identify_inactive_browsers_interval=timedelta(hours=1),
        close_inactive_browsers_interval=timedelta(hours=1),
    ) as pool:
        pool._active_browsers.extend(
            [disconnected_idle, disconnected_opening, connected_idle_opening, connected_active]
        )

        pool._identify_inactive_browsers()

        assert disconnected_idle not in pool.active_browsers
        assert disconnected_idle in pool.inactive_browsers
        assert disconnected_opening not in pool.active_browsers
        assert disconnected_opening in pool.inactive_browsers
        assert connected_idle_opening in pool.active_browsers
        assert connected_active in pool.active_browsers
