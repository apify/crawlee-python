from __future__ import annotations

from unittest.mock import AsyncMock, Mock

import pytest

from crawlee.browsers import StagehandBrowserController, StagehandOptions
from crawlee.errors import BrowserLaunchError


@pytest.mark.parametrize(
    ('options', 'expected_message'),
    [
        pytest.param(
            StagehandOptions(env='LOCAL'),
            "Failed to start a Stagehand session (env='LOCAL', executable_path='/a/chrome'): session failed",
            id='local',
        ),
        pytest.param(
            StagehandOptions(env='BROWSERBASE'),
            "Failed to start a Stagehand session (env='BROWSERBASE'): session failed",
            id='browserbase',
        ),
    ],
)
async def test_failed_session_start_raises(options: StagehandOptions, expected_message: str) -> None:
    """A Stagehand session that fails to start raises a `BrowserLaunchError` with the first line of the error."""
    start_error = RuntimeError('session failed\n<html>')
    stagehand_client = Mock()
    stagehand_client.sessions.start = AsyncMock(side_effect=start_error)
    controller = StagehandBrowserController(
        playwright=Mock(), stagehand_client=stagehand_client, stagehand_options=options
    )

    with pytest.raises(BrowserLaunchError) as exc_info:
        await controller.new_page(browser_new_context_options={'executable_path': '/a/chrome'})

    assert str(exc_info.value) == expected_message
    assert exc_info.value.__cause__ is start_error


async def test_missing_cdp_url_raises() -> None:
    """A Stagehand session without a CDP URL raises a `BrowserLaunchError`."""
    stagehand_client = Mock()
    stagehand_client.sessions.start = AsyncMock(return_value=Mock(**{'data.cdp_url': None}))
    controller = StagehandBrowserController(
        playwright=Mock(), stagehand_client=stagehand_client, stagehand_options=StagehandOptions()
    )

    with pytest.raises(BrowserLaunchError, match='No cdp_url returned from Stagehand'):
        await controller.new_page()


async def test_failed_cdp_attach_raises() -> None:
    """A failed CDP connection raises a `BrowserLaunchError` that hides the CDP URL."""
    connect_error = RuntimeError('connection refused: ws://fake-cdp')
    stagehand_client = Mock()
    stagehand_client.sessions.start = AsyncMock(return_value=Mock(**{'data.cdp_url': 'ws://fake-cdp'}))
    playwright = Mock()
    playwright.chromium.connect_over_cdp = AsyncMock(side_effect=connect_error)
    controller = StagehandBrowserController(
        playwright=playwright, stagehand_client=stagehand_client, stagehand_options=StagehandOptions()
    )

    with pytest.raises(BrowserLaunchError, match='Failed to connect Playwright to the browser') as exc_info:
        await controller.new_page()

    assert 'ws://fake-cdp' not in str(exc_info.value)
    assert exc_info.value.__cause__ is connect_error
