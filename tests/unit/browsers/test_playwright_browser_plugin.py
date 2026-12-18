from __future__ import annotations

import pytest

from crawlee.browsers import PlaywrightBrowserPlugin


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
