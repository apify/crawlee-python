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
from crawlee.proxy_configuration import ProxyInfo

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from pathlib import Path


def _make_page() -> Mock:
    page = Mock(close=AsyncMock())
    page.is_closed.return_value = False
    return page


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
        controller.new_page = AsyncMock(return_value=_make_page())
    return controller


def _make_plugin(controllers: Sequence[BrowserController | Mock]) -> Mock:
    plugin = Mock(spec=BrowserPlugin)
    plugin.AUTOMATION_LIBRARY = 'playwright'
    plugin.browser_type = 'chromium'
    plugin.browser_new_context_options = {}
    plugin._persistent_profile = None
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
        page.is_closed.return_value = False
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
    hook = AsyncMock(side_effect=[TimeoutError(), None])

    async with BrowserPool([plugin]) as pool:
        pool.pre_page_create_hook(hook)

        with pytest.raises(TimeoutError, match='timed out'):
            await pool.new_page()

        assert browser in pool.active_browsers
        assert browser not in pool.inactive_browsers

        await pool.new_page()

        plugin.new_browser.assert_awaited_once()
        browser.new_page.assert_awaited_once()


@pytest.mark.parametrize(
    'register_hook',
    [
        pytest.param(BrowserPool.pre_launch_hook, id='pre-launch'),
        pytest.param(BrowserPool.post_launch_hook, id='post-launch'),
        pytest.param(BrowserPool.pre_page_create_hook, id='pre-page-create'),
    ],
)
async def test_new_page_raises_hook_runtime_error(register_hook: Callable[[BrowserPool, AsyncMock], object]) -> None:
    """A `RuntimeError` of a hook that runs before the page opens reaches the caller of `new_page` unchanged."""
    hook_error = RuntimeError('hook failed')

    async with BrowserPool([_make_plugin([_make_controller()])]) as pool:
        register_hook(pool, AsyncMock(side_effect=hook_error))

        with pytest.raises(RuntimeError) as exc_info:
            await pool.new_page()

    assert exc_info.value is hook_error


async def test_failed_plugin_closes_other_pages() -> None:
    """`new_page_with_each_plugin` raises the error that came first and closes a page that opens after it."""
    launch_failed = asyncio.Event()
    page = _make_page()
    page_close = page.close

    async def open_after_failure(**_kwargs: object) -> Mock:
        await launch_failed.wait()
        await asyncio.sleep(0.05)
        return page

    async def fail_launch() -> None:
        launch_failed.set()
        raise OSError('launch failed')

    async def fail_later() -> None:
        await launch_failed.wait()
        await asyncio.sleep(0.05)
        raise OSError('later failure')

    later_failing_plugin = _make_plugin([])
    later_failing_plugin.new_browser = AsyncMock(side_effect=fail_later)
    working_plugin = _make_plugin([_make_controller(new_page_side_effect=open_after_failure)])
    failing_plugin = _make_plugin([])
    failing_plugin.AUTOMATION_LIBRARY = 'other'
    failing_plugin.new_browser = AsyncMock(side_effect=fail_launch)

    async with BrowserPool([later_failing_plugin, working_plugin, failing_plugin]) as pool:
        with pytest.raises(OSError, match='launch failed'):
            await pool.new_page_with_each_plugin()

        page_close.assert_awaited_once()


@pytest.mark.parametrize(
    'one_plugin_fails',
    [
        pytest.param(False, id='no-failure'),
        pytest.param(True, id='after-a-failure'),
    ],
)
async def test_cancelled_call_closes_opened_pages(*, one_plugin_fails: bool) -> None:
    """Cancelling `new_page_with_each_plugin` closes the open pages, also when another plugin has already failed."""
    page_opened = asyncio.Event()
    working_browser = _make_controller()
    page_close = working_browser.new_page.return_value.close
    working_plugin = _make_plugin([working_browser])
    hanging_plugin = _make_plugin([])
    hanging_plugin.AUTOMATION_LIBRARY = 'other'
    hanging_plugin.new_browser = AsyncMock(side_effect=asyncio.Event().wait)
    plugins = [working_plugin, hanging_plugin]
    if one_plugin_fails:
        failing_plugin = _make_plugin([])
        failing_plugin.AUTOMATION_LIBRARY = 'other'
        failing_plugin.new_browser = AsyncMock(side_effect=OSError('launch failed'))
        plugins.append(failing_plugin)

    async with BrowserPool(plugins) as pool:
        pool.post_page_create_hook(AsyncMock(side_effect=lambda *_: page_opened.set()))
        new_pages_task = asyncio.create_task(pool.new_page_with_each_plugin())
        await asyncio.wait_for(page_opened.wait(), timeout=5)
        # Let the call handle the failure before the cancellation.
        await asyncio.sleep(0.05)

        new_pages_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await new_pages_task

        page_close.assert_awaited_once()


async def test_page_closed_while_opening_is_not_tracked() -> None:
    """A page that closes before the controller returns it isn't in `pages`, and its post-close hook runs once."""
    page = _make_page()
    page.is_closed.return_value = True
    post_close_hook = AsyncMock()

    async with BrowserPool([_make_plugin([_make_controller(new_page_side_effect=[page])])]) as pool:
        pool.post_page_close_hook(post_close_hook)
        await pool.new_page()
        assert pool.pages == {}

        await page.close()
        await page.close()
        post_close_hook.assert_awaited_once()


async def test_cancelled_close_runs_hooks_once() -> None:
    """Closing a page again after a cancelled close that has closed it runs only the post-close hooks."""
    page = _make_page()
    page.close.side_effect = [asyncio.CancelledError(), None]
    pre_close_hook = AsyncMock()
    post_close_hook = AsyncMock()

    async with BrowserPool([_make_plugin([_make_controller(new_page_side_effect=[page])])]) as pool:
        pool.pre_page_close_hook(pre_close_hook)
        pool.post_page_close_hook(post_close_hook)
        await pool.new_page()
        _, on_close = page.on.call_args.args

        with pytest.raises(asyncio.CancelledError):
            await page.close()
        on_close(page)
        await page.close()

    pre_close_hook.assert_awaited_once()
    post_close_hook.assert_awaited_once()


async def test_page_left_open_stays_in_pool() -> None:
    """A page that `close(run_before_unload=True)` leaves open is tracked, and its close hooks run until it closes."""
    page = _make_page()
    original_close = page.close
    pre_close_hook = AsyncMock()
    post_close_hook = AsyncMock()

    async with BrowserPool([_make_plugin([_make_controller(new_page_side_effect=[page])])]) as pool:
        pool.pre_page_close_hook(pre_close_hook)
        pool.post_page_close_hook(post_close_hook)
        crawlee_page = await pool.new_page(page_id='page')
        _, on_close = page.on.call_args.args

        await page.close(run_before_unload=True)
        assert pool.pages == {'page': crawlee_page}

        await page.close(run_before_unload=True)
        assert pre_close_hook.await_count == 2
        assert post_close_hook.await_count == 2

        on_close(page)
        assert pool.pages == {}

        # The original close still runs, since a controller can replace it with one that releases more than the page.
        await page.close()
        assert pre_close_hook.await_count == 2
        assert post_close_hook.await_count == 2
        assert original_close.await_count == 3


async def test_late_close_event_keeps_newer_page(monkeypatch: pytest.MonkeyPatch) -> None:
    """A page whose close timed out frees its ID, and its late `close` event doesn't remove the next page with it."""
    monkeypatch.setattr(BrowserPool, '_PAGE_CLOSE_TIMEOUT', timedelta(milliseconds=10))
    stuck_page = _make_page()
    stuck_page.close.side_effect = asyncio.Event().wait
    plugin = _make_plugin([_make_controller(new_page_side_effect=[stuck_page]), _make_controller()])

    async with BrowserPool([plugin]) as pool:
        stuck = await pool.new_page(page_id='page')
        await stuck.page.close()
        assert pool.pages == {}

        newer = await pool.new_page(page_id='page')
        event, on_close = stuck_page.on.call_args.args
        assert event == 'close'
        on_close(stuck_page)

        assert pool.pages == {'page': newer}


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


@pytest.mark.parametrize(
    ('browser_per_proxy', 'expected_launches'),
    [
        pytest.param(True, 2, id='browser-per-proxy'),
        pytest.param(False, 1, id='shared-browser'),
    ],
)
async def test_profile_browser_follows_browser_per_proxy(
    *, browser_per_proxy: bool, expected_launches: int, tmp_path: Path
) -> None:
    """With `browser_per_proxy`, a browser of a fixed profile is closed before one with another proxy is launched."""
    first_browser = _make_controller()
    second_browser = _make_controller()
    plugin = _make_plugin([first_browser, second_browser])
    plugin._persistent_profile = tmp_path
    first_proxy = ProxyInfo(url='http://proxy-a:8000', scheme='http', hostname='proxy-a', port=8000)
    second_proxy = ProxyInfo(url='http://proxy-b:8000', scheme='http', hostname='proxy-b', port=8000)

    async with BrowserPool([plugin], browser_per_proxy=browser_per_proxy) as pool:
        await pool.new_page(proxy_info=first_proxy)
        await pool.new_page(proxy_info=first_proxy)
        assert plugin.new_browser.await_count == 1

        await pool.new_page(proxy_info=second_proxy)

        assert plugin.new_browser.await_count == expected_launches
        assert first_browser.close.await_count == expected_launches - 1


async def test_identify_inactive_browsers_retires_disconnected_browser() -> None:
    """Disconnected browsers are retired immediately, while idle connected browsers wait for `is_opening_pages`."""
    disconnected = _make_controller(is_connected=False, idle_time=timedelta(seconds=0))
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
        pool._active_browsers.extend([disconnected, disconnected_opening, connected_idle_opening, connected_active])

        pool._identify_inactive_browsers()

        assert disconnected not in pool.active_browsers
        assert disconnected in pool.inactive_browsers
        assert disconnected_opening not in pool.active_browsers
        assert disconnected_opening in pool.inactive_browsers
        assert connected_idle_opening in pool.active_browsers
        assert connected_active in pool.active_browsers


async def test_timed_out_plugin_is_not_exited() -> None:
    """A pool whose plugin entry timed out exits only the plugins it entered, not that one or the ones after it."""
    entered_plugin = AsyncMock()
    slow_plugin = AsyncMock()
    slow_plugin.__aenter__.side_effect = asyncio.Event().wait
    later_plugin = AsyncMock()
    browser_pool = BrowserPool(
        plugins=[entered_plugin, slow_plugin, later_plugin], operation_timeout=timedelta(milliseconds=10)
    )

    async with browser_pool:
        pass

    assert not browser_pool.active
    entered_plugin.__aexit__.assert_awaited_once()
    slow_plugin.__aexit__.assert_not_awaited()
    later_plugin.__aexit__.assert_not_awaited()


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(RuntimeError('plugin failed'), id='failed'),
        pytest.param(asyncio.CancelledError(), id='cancelled'),
    ],
)
async def test_failed_enter_frees_pool(monkeypatch: pytest.MonkeyPatch, error: BaseException) -> None:
    """A pool whose entry fails or is cancelled stops its tasks and entered plugins and can be entered again."""
    entered_plugin = AsyncMock()
    failing_plugin = AsyncMock()
    failing_plugin.__aenter__.side_effect = error
    browser_pool = BrowserPool(plugins=[entered_plugin, failing_plugin])
    identify_stop = AsyncMock(wraps=browser_pool._identify_inactive_browsers_task.stop)
    close_stop = AsyncMock(wraps=browser_pool._close_inactive_browsers_task.stop)
    monkeypatch.setattr(browser_pool._identify_inactive_browsers_task, 'stop', identify_stop)
    monkeypatch.setattr(browser_pool._close_inactive_browsers_task, 'stop', close_stop)

    with pytest.raises(type(error)):
        async with browser_pool:
            pass

    assert not browser_pool.active
    identify_stop.assert_awaited_once()
    close_stop.assert_awaited_once()
    entered_plugin.__aexit__.assert_awaited_once()
    failing_plugin.__aexit__.assert_not_awaited()

    failing_plugin.__aenter__.side_effect = None
    async with browser_pool:
        assert browser_pool.active

    assert entered_plugin.__aexit__.await_count == 2
    failing_plugin.__aexit__.assert_awaited_once()


async def test_failed_rollback_keeps_enter_error(caplog: pytest.LogCaptureFixture) -> None:
    """A plugin that fails to exit while the pool rolls back a failed entry is logged and keeps the entry error."""
    entered_plugin = AsyncMock()
    entered_plugin.__aexit__.side_effect = RuntimeError('exit failed')
    failing_plugin = AsyncMock()
    failing_plugin.__aenter__.side_effect = RuntimeError('enter failed')
    browser_pool = BrowserPool(plugins=[entered_plugin, failing_plugin])

    with pytest.raises(RuntimeError, match='enter failed'):
        async with browser_pool:
            pass

    assert not browser_pool.active
    entered_plugin.__aexit__.assert_awaited_once()
    assert 'Exiting a browser plugin failed while rolling back the pool entry.' in caplog.text


async def test_cancelled_rollback_exits_plugins(monkeypatch: pytest.MonkeyPatch) -> None:
    """A pool whose entry rollback is cancelled while stopping its tasks still exits the plugins it entered."""
    entered_plugin = AsyncMock()
    failing_plugin = AsyncMock()
    failing_plugin.__aenter__.side_effect = RuntimeError('enter failed')
    browser_pool = BrowserPool(plugins=[entered_plugin, failing_plugin])
    monkeypatch.setattr(
        browser_pool._identify_inactive_browsers_task, 'stop', AsyncMock(side_effect=asyncio.CancelledError())
    )

    with pytest.raises(asyncio.CancelledError):
        async with browser_pool:
            pass

    assert not browser_pool.active
    entered_plugin.__aexit__.assert_awaited_once()
    monkeypatch.undo()
    await browser_pool._identify_inactive_browsers_task.stop()


async def test_failed_exit_frees_pool() -> None:
    """A pool whose plugin fails to exit is no longer active and can be entered again."""
    plugin = AsyncMock()
    plugin.__aexit__.side_effect = RuntimeError('plugin failed')
    browser_pool = BrowserPool(plugins=[plugin])

    with pytest.raises(RuntimeError, match='plugin failed'):
        async with browser_pool:
            pass

    assert not browser_pool.active

    plugin.__aexit__.side_effect = None
    async with browser_pool:
        assert browser_pool.active

    assert plugin.__aexit__.await_count == 2


async def test_enter_during_exit_raises() -> None:
    """A pool can't be entered again until its exit has exited its plugins."""
    exit_started = asyncio.Event()
    release_exit = asyncio.Event()

    async def wait_for_release(*_: object) -> None:
        exit_started.set()
        await release_exit.wait()

    plugin = AsyncMock()
    plugin.__aexit__.side_effect = wait_for_release
    browser_pool = BrowserPool(plugins=[plugin])
    await browser_pool.__aenter__()
    exit_task = asyncio.create_task(browser_pool.__aexit__(None, None, None))
    await exit_started.wait()

    with pytest.raises(RuntimeError, match='already active'):
        await browser_pool.__aenter__()

    release_exit.set()
    await exit_task


async def test_failed_browser_close_exits_plugins() -> None:
    """A pool whose browser fails to close still closes its other browsers and exits its plugins."""
    plugin = AsyncMock()
    failing_browser = AsyncMock(idle_time=timedelta(0))
    failing_browser.close.side_effect = RuntimeError('close failed')
    other_browser = AsyncMock(idle_time=timedelta(0))
    browser_pool = BrowserPool(plugins=[plugin])

    with pytest.raises(RuntimeError, match='close failed'):
        async with browser_pool:
            browser_pool._active_browsers.extend([failing_browser, other_browser])

    assert not browser_pool.active
    other_browser.close.assert_awaited_once()
    plugin.__aexit__.assert_awaited_once()


async def test_plugin_exit_error_keeps_cancellation(caplog: pytest.LogCaptureFixture) -> None:
    """A plugin that fails to exit is logged and doesn't replace a cancellation of the pool's exit."""
    failing_plugin = AsyncMock()
    failing_plugin.__aexit__.side_effect = RuntimeError('exit failed')
    close_started = asyncio.Event()

    async def close_until_cancelled(**_: object) -> None:
        close_started.set()
        await asyncio.Event().wait()

    browser = AsyncMock(idle_time=timedelta(0))
    browser.close.side_effect = close_until_cancelled
    browser_pool = BrowserPool(plugins=[failing_plugin])
    await browser_pool.__aenter__()
    browser_pool._active_browsers.append(browser)

    exit_task = asyncio.create_task(browser_pool.__aexit__(None, None, None))
    await close_started.wait()
    exit_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await exit_task

    failing_plugin.__aexit__.assert_awaited_once()
    assert 'exit failed' in caplog.text


async def test_cancelled_plugin_exit_logs_close_error(caplog: pytest.LogCaptureFixture) -> None:
    """A browser that fails to close is logged when the pool's exit is cancelled while exiting its plugins."""
    exit_started = asyncio.Event()

    async def exit_until_cancelled(*_: object) -> None:
        exit_started.set()
        await asyncio.Event().wait()

    plugin = AsyncMock()
    plugin.__aexit__.side_effect = exit_until_cancelled
    browser = AsyncMock(idle_time=timedelta(0))
    browser.close.side_effect = RuntimeError('close failed')
    browser_pool = BrowserPool(plugins=[plugin])
    await browser_pool.__aenter__()
    browser_pool._active_browsers.append(browser)

    exit_task = asyncio.create_task(browser_pool.__aexit__(None, None, None))
    await exit_started.wait()
    exit_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await exit_task

    assert not browser_pool.active
    assert 'close failed' in caplog.text


async def test_cancelled_browser_close_logs_sibling_error(caplog: pytest.LogCaptureFixture) -> None:
    """A browser that fails to close is logged when the pool's exit is cancelled while another browser still closes."""
    close_started = asyncio.Event()

    async def close_until_cancelled(**_: object) -> None:
        close_started.set()
        await asyncio.Event().wait()

    plugin = AsyncMock()
    failing_browser = AsyncMock(idle_time=timedelta(0))
    failing_browser.close.side_effect = RuntimeError('close failed')
    hanging_browser = AsyncMock(idle_time=timedelta(0))
    hanging_browser.close.side_effect = close_until_cancelled
    browser_pool = BrowserPool(plugins=[plugin])
    await browser_pool.__aenter__()
    browser_pool._active_browsers.extend([failing_browser, hanging_browser])

    exit_task = asyncio.create_task(browser_pool.__aexit__(None, None, None))
    await close_started.wait()
    exit_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await exit_task

    assert not browser_pool.active
    plugin.__aexit__.assert_awaited_once()
    assert 'close failed' in caplog.text


async def test_cancelled_task_stop_stops_the_other(monkeypatch: pytest.MonkeyPatch) -> None:
    """A cancelled first task stop still lets the pool stop the other task, close its browsers and exit its plugins."""
    plugin = AsyncMock()
    browser = AsyncMock(idle_time=timedelta(0))
    browser_pool = BrowserPool(plugins=[plugin])
    close_stop = AsyncMock(wraps=browser_pool._close_inactive_browsers_task.stop)
    await browser_pool.__aenter__()
    browser_pool._active_browsers.append(browser)
    monkeypatch.setattr(
        browser_pool._identify_inactive_browsers_task, 'stop', AsyncMock(side_effect=asyncio.CancelledError())
    )
    monkeypatch.setattr(browser_pool._close_inactive_browsers_task, 'stop', close_stop)

    with pytest.raises(asyncio.CancelledError):
        await browser_pool.__aexit__(None, None, None)

    close_stop.assert_awaited_once()
    browser.close.assert_awaited_once()
    plugin.__aexit__.assert_awaited_once()
    monkeypatch.undo()
    await browser_pool._identify_inactive_browsers_task.stop()


async def test_failed_plugin_exit_exits_others() -> None:
    """A pool whose plugin fails to exit still exits its other plugins and raises the failure."""
    failing_plugin = AsyncMock()
    failing_plugin.__aexit__.side_effect = RuntimeError('exit failed')
    other_plugin = AsyncMock()
    browser_pool = BrowserPool(plugins=[failing_plugin, other_plugin])

    with pytest.raises(RuntimeError, match='exit failed'):
        async with browser_pool:
            pass

    assert not browser_pool.active
    other_plugin.__aexit__.assert_awaited_once()


async def test_extra_exit_failures_are_logged(caplog: pytest.LogCaptureFixture) -> None:
    """A pool whose plugins fail to exit raises the first failure and logs the others."""
    first_plugin = AsyncMock()
    first_plugin.__aexit__.side_effect = RuntimeError('first failed')
    second_plugin = AsyncMock()
    second_plugin.__aexit__.side_effect = RuntimeError('second failed')
    browser_pool = BrowserPool(plugins=[first_plugin, second_plugin])

    with pytest.raises(RuntimeError, match='first failed'):
        async with browser_pool:
            pass

    assert 'Closing the browser pool failed.' in caplog.text
    assert 'second failed' in caplog.text
