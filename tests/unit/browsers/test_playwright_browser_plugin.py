from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, Mock

import pytest

from crawlee import service_locator
from crawlee.browsers import PlaywrightBrowserController, PlaywrightBrowserPlugin
from crawlee.configuration import Configuration
from crawlee.fingerprint_suite import DefaultFingerprintGenerator

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path


async def test_initial_state() -> None:
    plugin = PlaywrightBrowserPlugin(
        browser_type='chromium',
        browser_launch_options={'headless': False},
        browser_new_context_options={'viewport': {'width': 1920, 'height': 1080}},
        max_open_pages_per_browser=10,
    )

    # Test initial state
    assert plugin.browser_type == 'chromium'
    assert 'headless' in plugin.browser_launch_options
    assert plugin.browser_launch_options['headless'] is False
    assert plugin.browser_new_context_options == {'viewport': {'width': 1920, 'height': 1080}}
    assert plugin.max_open_pages_per_browser == 10


async def test_executable_path_with_chrome_browser_type() -> None:
    """An `executable_path` with `browser_type='chrome'` is kept, and the plugin runs Chromium on the Chrome channel."""
    plugin = PlaywrightBrowserPlugin(
        browser_type='chrome',
        browser_launch_options={'executable_path': '/path/to/chrome'},
    )

    assert plugin.browser_type == 'chromium'
    assert plugin.browser_launch_options['executable_path'] == '/path/to/chrome'
    assert plugin.browser_launch_options['channel'] == 'chrome'


def test_configuration_can_be_set_after_creation() -> None:
    """Creating a plugin doesn't read the configuration, so the launch options follow one set afterwards."""
    plugin = PlaywrightBrowserPlugin()

    service_locator.set_configuration(
        Configuration(headless=False, default_browser_path='/path/to/chrome', disable_browser_sandbox=False)
    )

    assert plugin.browser_launch_options['headless'] is False
    assert plugin.browser_launch_options['executable_path'] == '/path/to/chrome'
    assert plugin.browser_launch_options['chromium_sandbox'] is True


@pytest.mark.parametrize(
    'use_incognito_pages',
    [
        pytest.param(True, id='incognito-pages'),
        pytest.param(False, id='persistent-context'),
    ],
)
async def test_overridden_launch_options_used(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, *, use_incognito_pages: bool
) -> None:
    """A subclass that overrides `browser_launch_options` launches its browsers with those options only."""

    class ArgsOnlyPlugin(PlaywrightBrowserPlugin):
        @property
        def browser_launch_options(self) -> Mapping[str, Any]:
            return {'args': ['--mute-audio']}

    launch = AsyncMock(side_effect=ConnectionError('launch failed'))
    playwright = Mock()
    playwright.chromium.name = 'chromium'
    playwright.chromium.launch = launch
    playwright.chromium.launch_persistent_context = launch
    context_manager = AsyncMock()
    context_manager.__aenter__.return_value = playwright
    monkeypatch.setattr(
        'crawlee.browsers._playwright_browser_plugin.async_playwright', Mock(return_value=context_manager)
    )

    async with ArgsOnlyPlugin(user_data_dir=tmp_path, use_incognito_pages=use_incognito_pages) as plugin:
        with pytest.raises(ConnectionError, match='launch failed'):
            await (await plugin.new_browser()).new_page()

    assert launch.call_args.kwargs['args'] == ['--mute-audio']
    assert 'headless' not in launch.call_args.kwargs


def test_custom_launcher_without_base_init_has_no_persistent_profile() -> None:
    """A subclass that overrides `new_browser()` and skips the base `__init__()` reports no fixed profile."""

    class CustomPlugin(PlaywrightBrowserPlugin):
        def __init__(self) -> None:
            pass

        async def new_browser(self) -> PlaywrightBrowserController:
            raise NotImplementedError

    assert CustomPlugin()._persistent_profile is None


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(RuntimeError('playwright failed'), id='failed'),
        pytest.param(asyncio.CancelledError(), id='cancelled'),
    ],
)
async def test_failed_enter_frees_plugin(monkeypatch: pytest.MonkeyPatch, error: BaseException) -> None:
    """A plugin whose entry fails or is cancelled stops Playwright, stays inactive and can be entered again."""
    plugin = PlaywrightBrowserPlugin()
    failing_context_manager = AsyncMock()
    failing_context_manager.__aenter__.side_effect = error
    monkeypatch.setattr(plugin, '_playwright_context_manager', failing_context_manager)
    monkeypatch.setattr('crawlee.browsers._playwright_browser_plugin.async_playwright', Mock(return_value=AsyncMock()))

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
    caplog.set_level(logging.DEBUG, logger='crawlee.browsers._playwright_browser_plugin')
    plugin = PlaywrightBrowserPlugin()
    failing_context_manager = AsyncMock()
    failing_context_manager.__aenter__.side_effect = RuntimeError('start failed')
    failing_context_manager.__aexit__.side_effect = RuntimeError('stop failed')
    monkeypatch.setattr(plugin, '_playwright_context_manager', failing_context_manager)
    monkeypatch.setattr('crawlee.browsers._playwright_browser_plugin.async_playwright', Mock(return_value=AsyncMock()))

    with pytest.raises(RuntimeError, match='start failed'):
        async with plugin:
            pass

    assert not plugin.active
    assert 'Stopping Playwright failed while rolling back the plugin entry.' in caplog.text


async def test_hanging_rollback_stop_keeps_enter_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """An entry rollback stops waiting for a Playwright that doesn't stop, so the entry still raises its own error."""
    monkeypatch.setattr(PlaywrightBrowserPlugin, '_PLAYWRIGHT_STOP_TIMEOUT', timedelta(milliseconds=10))
    plugin = PlaywrightBrowserPlugin()

    async def hang(*_: object) -> None:
        await asyncio.Event().wait()

    failing_context_manager = AsyncMock()
    failing_context_manager.__aenter__.side_effect = RuntimeError('start failed')
    failing_context_manager.__aexit__.side_effect = hang
    monkeypatch.setattr(plugin, '_playwright_context_manager', failing_context_manager)
    monkeypatch.setattr('crawlee.browsers._playwright_browser_plugin.async_playwright', Mock(return_value=AsyncMock()))

    with pytest.raises(RuntimeError, match='start failed'):
        await asyncio.wait_for(plugin.__aenter__(), timeout=10)

    assert not plugin.active


async def test_failed_exit_frees_plugin(monkeypatch: pytest.MonkeyPatch) -> None:
    """A plugin whose exit fails is no longer active and can be entered again."""
    plugin = PlaywrightBrowserPlugin()
    failing_context_manager = AsyncMock()
    failing_context_manager.__aexit__.side_effect = RuntimeError('stop failed')
    monkeypatch.setattr(plugin, '_playwright_context_manager', failing_context_manager)
    monkeypatch.setattr('crawlee.browsers._playwright_browser_plugin.async_playwright', Mock(return_value=AsyncMock()))

    with pytest.raises(RuntimeError, match='stop failed'):
        async with plugin:
            pass

    assert not plugin.active

    async with plugin:
        assert plugin.active


async def test_enter_during_exit_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """A plugin can't be entered again until its exit has stopped Playwright."""
    plugin = PlaywrightBrowserPlugin()
    stop_started = asyncio.Event()
    release_stop = asyncio.Event()

    async def wait_for_release(*_: object) -> None:
        stop_started.set()
        await release_stop.wait()

    playwright_context_manager = AsyncMock()
    playwright_context_manager.__aexit__.side_effect = wait_for_release
    monkeypatch.setattr(plugin, '_playwright_context_manager', playwright_context_manager)
    monkeypatch.setattr('crawlee.browsers._playwright_browser_plugin.async_playwright', Mock(return_value=AsyncMock()))

    await plugin.__aenter__()
    exit_task = asyncio.create_task(plugin.__aexit__(None, None, None))
    await stop_started.wait()

    with pytest.raises(RuntimeError, match='already active'):
        await plugin.__aenter__()

    release_stop.set()
    await exit_task


@pytest.mark.parametrize(
    ('args', 'expected_args'),
    [
        pytest.param(None, ['--disable-blink-features=AutomationControlled'], id='no-args'),
        pytest.param(
            ['--mute-audio'], ['--mute-audio', '--disable-blink-features=AutomationControlled'], id='other-args'
        ),
        pytest.param(
            ['--disable-blink-features=IdleDetection'],
            ['--disable-blink-features=IdleDetection,AutomationControlled'],
            id='other-disabled-blink-feature',
        ),
        pytest.param(
            ['--disable-blink-features=AutomationControlled'],
            ['--disable-blink-features=AutomationControlled'],
            id='already-disabled',
        ),
    ],
)
async def test_chromium_disables_automation_controlled(args: list[str] | None, expected_args: list[str]) -> None:
    """Chromium launches with the `AutomationControlled` blink feature disabled, keeping the args passed in."""
    launch_options = {'args': args} if args is not None else {}
    plugin = PlaywrightBrowserPlugin(browser_type='chromium', browser_launch_options=launch_options)

    assert plugin.browser_launch_options['args'] == expected_args


async def test_firefox_launch_args_unchanged() -> None:
    """Non-Chromium browsers launch with the args passed in, without Chromium-only flags."""
    plugin = PlaywrightBrowserPlugin(browser_type='firefox', browser_launch_options={'args': ['--kiosk']})

    assert plugin.browser_launch_options['args'] == ['--kiosk']


@pytest.mark.parametrize(
    ('context_options', 'expected_user_agent'),
    [
        pytest.param(None, 'MyBot/1.0', id='launch-arg'),
        pytest.param({'user_agent': 'Mine/1.0'}, 'Mine/1.0', id='explicit-context-option'),
    ],
)
async def test_chromium_user_agent_arg_kept_in_contexts(
    context_options: dict[str, str] | None, expected_user_agent: str
) -> None:
    """The user agent of a `--user-agent` launch argument is used for the browser contexts."""
    plugin = PlaywrightBrowserPlugin(
        browser_type='chromium',
        browser_launch_options={'args': ['--user-agent=MyBot/1.0']},
        browser_new_context_options=context_options,
    )

    assert plugin.browser_new_context_options['user_agent'] == expected_user_agent


async def test_chromium_user_agent_arg_not_used_with_fingerprint_generator() -> None:
    """With a fingerprint generator, a `--user-agent` launch argument doesn't replace the fingerprint's user agent."""
    plugin = PlaywrightBrowserPlugin(
        browser_type='chromium',
        browser_launch_options={'args': ['--user-agent=MyBot/1.0']},
        fingerprint_generator=DefaultFingerprintGenerator(),
    )

    assert 'user_agent' not in plugin.browser_new_context_options
