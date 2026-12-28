from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, Mock

import pytest

from crawlee import service_locator
from crawlee.browsers import BrowserPool, StagehandBrowserPlugin, StagehandOptions
from crawlee.configuration import Configuration

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from crawlee.browsers._browser_controller import BrowserController


class _ArgsOnlyPlugin(StagehandBrowserPlugin):
    @property
    def browser_launch_options(self) -> Mapping[str, Any]:
        return {'args': ['--mute-audio']}


def test_initial_state() -> None:
    plugin = StagehandBrowserPlugin(max_open_pages_per_browser=5)

    assert plugin.active is False
    assert plugin.browser_type == 'chromium'
    assert plugin.max_open_pages_per_browser == 5

    # headless should be True by default
    assert plugin.browser_launch_options['headless'] is True


def test_implicit_set_options() -> None:
    plugin = StagehandBrowserPlugin(
        browser_new_context_options={'viewport': {'width': 1280, 'height': 720}},
        browser_launch_options={'headless': False},
        user_data_dir='./test',
    )

    assert plugin.browser_launch_options['headless'] is False
    assert plugin.browser_launch_options['viewport'] == {'width': 1280, 'height': 720}
    assert plugin.browser_launch_options['user_data_dir'] == './test'


def test_order_priority_of_implicit_options() -> None:
    # `browser_launch_options` takes priority over `browser_new_context_options` for shared keys,
    # while non-conflicting keys from both dicts are merged.
    plugin = StagehandBrowserPlugin(
        browser_new_context_options={'headless': True, 'viewport': {'width': 1280, 'height': 720}},
        browser_launch_options={'headless': False},
    )

    assert plugin.browser_launch_options['headless'] is False
    assert plugin.browser_launch_options['viewport'] == {'width': 1280, 'height': 720}


def test_no_sandbox_added_when_sandbox_disabled() -> None:
    # The autouse fixture in conftest sets CRAWLEE_DISABLE_BROWSER_SANDBOX=true.
    plugin = StagehandBrowserPlugin()

    assert plugin.browser_launch_options['chromium_sandbox'] is False
    assert '--no-sandbox' in plugin.browser_launch_options['args']


def test_no_sandbox_not_added_when_sandbox_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv('CRAWLEE_DISABLE_BROWSER_SANDBOX', 'false')
    plugin = StagehandBrowserPlugin()

    assert plugin.browser_launch_options['chromium_sandbox'] is True
    assert 'args' not in plugin.browser_launch_options


def test_no_sandbox_not_duplicated_when_already_in_args() -> None:
    plugin = StagehandBrowserPlugin(browser_launch_options={'args': ['--no-sandbox', '--disable-gpu']})

    assert plugin.browser_launch_options['args'].count('--no-sandbox') == 1
    assert '--disable-gpu' in plugin.browser_launch_options['args']


def test_configuration_can_be_set_after_creation() -> None:
    """Creating a plugin doesn't read the configuration, so the launch options follow one set afterwards."""
    plugin = StagehandBrowserPlugin()

    service_locator.set_configuration(
        Configuration(headless=False, default_browser_path='/path/to/chrome', disable_browser_sandbox=False)
    )

    assert plugin.browser_launch_options == {
        'headless': False,
        'executable_path': '/path/to/chrome',
        'chromium_sandbox': True,
    }


@pytest.mark.parametrize(
    ('create_plugin', 'page_options', 'expected'),
    [
        pytest.param(StagehandBrowserPlugin, None, False, id='from-configuration'),
        pytest.param(_ArgsOnlyPlugin, None, False, id='overridden-launch-options'),
        pytest.param(
            lambda: StagehandBrowserPlugin(browser_launch_options={'headless': True}),
            None,
            True,
            id='from-launch-options',
        ),
        pytest.param(
            lambda: StagehandBrowserPlugin(browser_launch_options={'headless': True}),
            {'headless': False},
            False,
            id='from-page-options',
        ),
    ],
)
async def test_session_sets_headless(
    monkeypatch: pytest.MonkeyPatch,
    create_plugin: Callable[[], StagehandBrowserPlugin],
    page_options: dict[str, Any] | None,
    *,
    expected: bool,
) -> None:
    """The Stagehand server leaves the headless mode to its sessions, also to one started without a browser pool."""
    service_locator.set_configuration(Configuration(headless=False))
    stagehand_client = AsyncMock()
    stagehand_client.sessions.start.side_effect = ConnectionError('session failed')
    stagehand_class = Mock(return_value=stagehand_client)
    monkeypatch.setattr('crawlee.browsers._stagehand_browser_plugin.AsyncStagehand', stagehand_class)
    monkeypatch.setattr('crawlee.browsers._stagehand_browser_plugin.async_playwright', Mock(return_value=AsyncMock()))

    async with create_plugin() as plugin:
        controller = await plugin.new_browser()
        with pytest.raises(ConnectionError, match='session failed'):
            await controller.new_page(browser_new_context_options=page_options)

    assert stagehand_class.call_args.kwargs['local_headless'] is False
    launch_options = stagehand_client.sessions.start.call_args.kwargs['browser']['launch_options']
    assert launch_options['headless'] is expected


@pytest.mark.parametrize(
    ('create_plugin', 'default_browser_path', 'expected_launch_options', 'expected_server_path'),
    [
        pytest.param(
            StagehandBrowserPlugin,
            None,
            {'headless': True, 'chromium_sandbox': True, 'executable_path': '/playwright/chrome'},
            '/playwright/chrome',
            id='from-playwright',
        ),
        pytest.param(
            StagehandBrowserPlugin,
            '/config/chrome',
            {'headless': True, 'chromium_sandbox': True, 'executable_path': '/config/chrome'},
            '/config/chrome',
            id='from-configuration',
        ),
        pytest.param(
            _ArgsOnlyPlugin,
            None,
            {'headless': True, 'args': ['--mute-audio']},
            '/playwright/chrome',
            id='overridden-launch-options',
        ),
        pytest.param(
            lambda: _ArgsOnlyPlugin(browser_launch_options={'executable_path': '/option/chrome'}),
            '/config/chrome',
            {'headless': True, 'args': ['--mute-audio']},
            '/option/chrome',
            id='overridden-launch-options-with-passed-path',
        ),
    ],
)
async def test_browser_path_of_session_and_server(
    monkeypatch: pytest.MonkeyPatch,
    create_plugin: Callable[[], StagehandBrowserPlugin],
    default_browser_path: str | None,
    expected_launch_options: dict[str, Any],
    expected_server_path: str,
) -> None:
    """A session gets the launch options of its plugin, and the server a browser for a session without a path."""
    service_locator.set_configuration(
        Configuration(default_browser_path=default_browser_path, disable_browser_sandbox=False)
    )
    playwright = Mock()
    playwright.chromium.executable_path = '/playwright/chrome'
    context_manager = AsyncMock()
    context_manager.__aenter__.return_value = playwright
    stagehand_client = AsyncMock()
    stagehand_client.sessions.start.side_effect = ConnectionError('session failed')
    stagehand_class = Mock(return_value=stagehand_client)
    monkeypatch.setattr('crawlee.browsers._stagehand_browser_plugin.AsyncStagehand', stagehand_class)
    monkeypatch.setattr(
        'crawlee.browsers._stagehand_browser_plugin.async_playwright', Mock(return_value=context_manager)
    )

    async with BrowserPool([create_plugin()]) as browser_pool:
        with pytest.raises(ConnectionError, match='session failed'):
            await browser_pool.new_page()

    launch_options = stagehand_client.sessions.start.call_args.kwargs['browser']['launch_options']
    assert launch_options == expected_launch_options
    assert stagehand_class.call_args.kwargs['local_chrome_path'] == expected_server_path


def test_stagehand_options_defaults_when_not_provided() -> None:
    plugin = StagehandBrowserPlugin()

    assert isinstance(plugin.stagehand_options, StagehandOptions)
    assert plugin.stagehand_options == StagehandOptions()


def test_persistent_profile_of_local_user_data_dir() -> None:
    """A local plugin with a `user_data_dir` reports it as its fixed profile."""
    plugin = StagehandBrowserPlugin(browser_launch_options={'user_data_dir': 'profile'})

    assert plugin._persistent_profile == 'profile'


def test_browserbase_user_data_dir_is_not_a_persistent_profile() -> None:
    """A `user_data_dir` of a remote Browserbase session is not a fixed local profile."""
    plugin = StagehandBrowserPlugin(
        stagehand_options=StagehandOptions(env='BROWSERBASE'),
        browser_launch_options={'user_data_dir': 'profile'},
    )

    assert plugin._persistent_profile is None


def test_custom_launcher_has_no_persistent_profile() -> None:
    """A subclass that overrides `new_browser()` reports no fixed profile, even with a local `user_data_dir`."""

    class CustomPlugin(StagehandBrowserPlugin):
        async def new_browser(self) -> BrowserController:
            raise NotImplementedError

    plugin = CustomPlugin(browser_launch_options={'user_data_dir': 'profile'})

    assert plugin._persistent_profile is None


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(RuntimeError('stagehand failed'), id='failed'),
        pytest.param(asyncio.CancelledError(), id='cancelled'),
    ],
)
async def test_failed_enter_stops_playwright(monkeypatch: pytest.MonkeyPatch, error: BaseException) -> None:
    """A plugin whose Stagehand client fails to start or is cancelled stops Playwright and can be entered again."""
    plugin = StagehandBrowserPlugin()
    playwright_context_manager = AsyncMock()
    monkeypatch.setattr(plugin, '_playwright_context_manager', playwright_context_manager)
    monkeypatch.setattr('crawlee.browsers._stagehand_browser_plugin.async_playwright', Mock(return_value=AsyncMock()))
    stagehand_client = AsyncMock()
    stagehand_client.__aenter__.side_effect = error
    monkeypatch.setattr(
        'crawlee.browsers._stagehand_browser_plugin.AsyncStagehand', Mock(return_value=stagehand_client)
    )

    with pytest.raises(type(error)):
        async with plugin:
            pass

    assert not plugin.active
    playwright_context_manager.__aexit__.assert_awaited_once()

    stagehand_client.__aenter__.side_effect = None
    async with plugin:
        assert plugin.active


async def test_failed_exit_stops_playwright(monkeypatch: pytest.MonkeyPatch) -> None:
    """A plugin whose Stagehand client fails to close still stops Playwright and can be entered again."""
    plugin = StagehandBrowserPlugin()
    playwright_context_manager = AsyncMock()
    monkeypatch.setattr(plugin, '_playwright_context_manager', playwright_context_manager)
    monkeypatch.setattr('crawlee.browsers._stagehand_browser_plugin.async_playwright', Mock(return_value=AsyncMock()))
    stagehand_client = AsyncMock()
    stagehand_client.__aexit__.side_effect = RuntimeError('close failed')
    monkeypatch.setattr(
        'crawlee.browsers._stagehand_browser_plugin.AsyncStagehand', Mock(return_value=stagehand_client)
    )

    with pytest.raises(RuntimeError, match='close failed'):
        async with plugin:
            pass

    assert not plugin.active
    playwright_context_manager.__aexit__.assert_awaited_once()

    stagehand_client.__aexit__.side_effect = None
    async with plugin:
        assert plugin.active


async def test_enter_during_exit_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """A plugin can't be entered again until its exit has stopped Playwright."""
    plugin = StagehandBrowserPlugin()
    stop_started = asyncio.Event()
    release_stop = asyncio.Event()

    async def wait_for_release(*_: object) -> None:
        stop_started.set()
        await release_stop.wait()

    playwright_context_manager = AsyncMock()
    playwright_context_manager.__aexit__.side_effect = wait_for_release
    monkeypatch.setattr(plugin, '_playwright_context_manager', playwright_context_manager)
    monkeypatch.setattr('crawlee.browsers._stagehand_browser_plugin.async_playwright', Mock(return_value=AsyncMock()))
    monkeypatch.setattr('crawlee.browsers._stagehand_browser_plugin.AsyncStagehand', Mock(return_value=AsyncMock()))

    await plugin.__aenter__()
    exit_task = asyncio.create_task(plugin.__aexit__(None, None, None))
    await stop_started.wait()

    with pytest.raises(RuntimeError, match='already active'):
        await plugin.__aenter__()

    release_stop.set()
    await exit_task


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(RuntimeError('playwright failed'), id='failed'),
        pytest.param(asyncio.CancelledError(), id='cancelled'),
    ],
)
async def test_failed_playwright_start_frees_plugin(monkeypatch: pytest.MonkeyPatch, error: BaseException) -> None:
    """A plugin whose Playwright fails to start or is cancelled stops it, stays inactive and can be entered again."""
    plugin = StagehandBrowserPlugin()
    failing_context_manager = AsyncMock()
    failing_context_manager.__aenter__.side_effect = error
    monkeypatch.setattr(plugin, '_playwright_context_manager', failing_context_manager)
    monkeypatch.setattr('crawlee.browsers._stagehand_browser_plugin.async_playwright', Mock(return_value=AsyncMock()))
    monkeypatch.setattr('crawlee.browsers._stagehand_browser_plugin.AsyncStagehand', Mock(return_value=AsyncMock()))

    with pytest.raises(type(error)):
        async with plugin:
            pass

    assert not plugin.active
    failing_context_manager.__aexit__.assert_awaited_once()

    async with plugin:
        assert plugin.active


async def test_failed_rollback_keeps_enter_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A Playwright that fails to stop during an entry rollback is logged and the entry error is kept."""
    caplog.set_level(logging.DEBUG, logger='crawlee.browsers._stagehand_browser_plugin')
    plugin = StagehandBrowserPlugin()
    playwright_context_manager = AsyncMock()
    playwright_context_manager.__aexit__.side_effect = RuntimeError('stop failed')
    monkeypatch.setattr(plugin, '_playwright_context_manager', playwright_context_manager)
    monkeypatch.setattr('crawlee.browsers._stagehand_browser_plugin.async_playwright', Mock(return_value=AsyncMock()))
    stagehand_client = AsyncMock()
    stagehand_client.__aenter__.side_effect = RuntimeError('stagehand failed')
    monkeypatch.setattr(
        'crawlee.browsers._stagehand_browser_plugin.AsyncStagehand', Mock(return_value=stagehand_client)
    )

    with pytest.raises(RuntimeError, match='stagehand failed'):
        async with plugin:
            pass

    assert not plugin.active
    assert 'Stopping Playwright failed while rolling back the plugin entry.' in caplog.text


async def test_hanging_rollback_stop_keeps_enter_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """An entry rollback stops waiting for a Playwright that doesn't stop, so the entry still raises its own error."""
    monkeypatch.setattr(StagehandBrowserPlugin, '_PLAYWRIGHT_STOP_TIMEOUT', timedelta(milliseconds=10))
    plugin = StagehandBrowserPlugin()

    async def hang(*_: object) -> None:
        await asyncio.Event().wait()

    playwright_context_manager = AsyncMock()
    playwright_context_manager.__aexit__.side_effect = hang
    monkeypatch.setattr(plugin, '_playwright_context_manager', playwright_context_manager)
    monkeypatch.setattr('crawlee.browsers._stagehand_browser_plugin.async_playwright', Mock(return_value=AsyncMock()))
    stagehand_client = AsyncMock()
    stagehand_client.__aenter__.side_effect = RuntimeError('stagehand failed')
    monkeypatch.setattr(
        'crawlee.browsers._stagehand_browser_plugin.AsyncStagehand', Mock(return_value=stagehand_client)
    )

    with pytest.raises(RuntimeError, match='stagehand failed'):
        await asyncio.wait_for(plugin.__aenter__(), timeout=10)

    assert not plugin.active
