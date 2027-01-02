from __future__ import annotations

import asyncio
import logging
import shutil
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from crawlee.browsers._playwright_browser import PlaywrightPersistentBrowser


async def test_delete_temp_folder_when_files_are_locked(monkeypatch: pytest.MonkeyPatch) -> None:
    """The temp directory is removed even when the first delete attempts fail, as Windows locks the browser files."""
    monkeypatch.setattr(PlaywrightPersistentBrowser, '_TMP_DIR_DELETE_INTERVAL', timedelta(0))

    real_rmtree = shutil.rmtree
    locked_attempts = 3
    rmtree = Mock()

    def rmtree_locked_at_first(path: Any, **kwargs: Any) -> None:
        """Model `rmtree(ignore_errors=True)` silently leaving the directory in place while a file is locked."""
        if rmtree.call_count > locked_attempts:
            real_rmtree(path, **kwargs)

    rmtree.side_effect = rmtree_locked_at_first
    monkeypatch.setattr(shutil, 'rmtree', rmtree)

    # A real browser on Windows can hold the files longer than the whole retry budget, so a fake context stands in.
    # Like Playwright, it runs the `close` listener as a separate task. Letting that task start first makes `close` wait
    # for the removal the listener is running.
    context = Mock()
    listener_tasks = list[asyncio.Task]()

    async def close_context() -> None:
        listener = context.on.call_args.args[1]
        listener_tasks.append(asyncio.create_task(listener(context)))
        await asyncio.sleep(0)

    context.close = close_context
    browser_type = Mock()
    browser_type.launch_persistent_context = AsyncMock(return_value=context)

    persist_browser = PlaywrightPersistentBrowser(browser_type, user_data_dir=None, browser_launch_options={})
    await persist_browser.new_context()
    assert isinstance(persist_browser._temp_dir, Path)
    current_temp_dir = persist_browser._temp_dir
    assert current_temp_dir.exists()
    await persist_browser.close()
    assert not current_temp_dir.exists()
    await asyncio.gather(*listener_tasks)
    # The context's `close` event retries the removal until it succeeds, then `close` runs it once more.
    assert rmtree.call_count == locked_attempts + 2


async def test_delete_temp_folder_recreated_after_close_event(monkeypatch: pytest.MonkeyPatch) -> None:
    """A temp directory the browser writes into after the context's `close` event is removed by `close`."""
    monkeypatch.setattr(PlaywrightPersistentBrowser, '_TMP_DIR_DELETE_INTERVAL', timedelta(0))

    # Playwright emits the `close` event while the browser process is still shutting down, so the fake context lets the
    # listener finish its removal and then writes into the directory again before `close` returns.
    context = Mock()

    async def close_context() -> None:
        listener = context.on.call_args.args[1]
        await listener(context)
        assert not current_temp_dir.exists()
        current_temp_dir.mkdir()
        (current_temp_dir / 'Local State').write_text('{}')

    context.close = close_context
    browser_type = Mock()
    browser_type.launch_persistent_context = AsyncMock(return_value=context)

    persist_browser = PlaywrightPersistentBrowser(browser_type, user_data_dir=None, browser_launch_options={})
    await persist_browser.new_context()
    assert isinstance(persist_browser._temp_dir, Path)
    current_temp_dir = persist_browser._temp_dir
    await persist_browser.close()
    assert not current_temp_dir.exists()


async def test_warn_when_temp_folder_cannot_be_deleted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A temp directory that stays locked for the whole retry budget is reported with a warning."""
    monkeypatch.setattr(PlaywrightPersistentBrowser, '_TMP_DIR_DELETE_ATTEMPTS', 2)
    monkeypatch.setattr(PlaywrightPersistentBrowser, '_TMP_DIR_DELETE_INTERVAL', timedelta(0))
    monkeypatch.setattr(shutil, 'rmtree', Mock())

    persist_browser = PlaywrightPersistentBrowser(Mock(), user_data_dir=None, browser_launch_options={})
    persist_browser._temp_dir = tmp_path

    with caplog.at_level(logging.WARNING, logger='crawlee.browsers._playwright_browser'):
        await persist_browser._delete_temp_dir()

    assert 'Could not remove the temporary user data directory' in caplog.text


async def test_context_close_marks_persistent_browser_disconnected(tmp_path: Path) -> None:
    """Closing the underlying persistent context marks `PlaywrightPersistentBrowser` as disconnected."""
    context = Mock()
    browser_type = Mock()
    browser_type.launch_persistent_context = AsyncMock(return_value=context)

    persist_browser = PlaywrightPersistentBrowser(browser_type, user_data_dir=tmp_path, browser_launch_options={})
    await persist_browser.new_context()
    assert persist_browser.is_connected() is True

    close_listener = context.on.call_args.args[1]
    await close_listener(context)

    assert persist_browser.is_connected() is False


async def test_launch_options_read_at_each_launch(tmp_path: Path) -> None:
    """Launch options that come from a callable are read again when a failed launch is repeated."""
    browser_type = Mock()
    browser_type.launch_persistent_context = AsyncMock(side_effect=[ConnectionError('launch failed'), Mock()])
    launch_options = Mock(side_effect=[{'executable_path': '/a/chrome'}, {'executable_path': '/b/chrome'}])
    persist_browser = PlaywrightPersistentBrowser(
        browser_type, user_data_dir=tmp_path, browser_launch_options=launch_options
    )

    with pytest.raises(ConnectionError, match='launch failed'):
        await persist_browser.new_context()
    await persist_browser.new_context()

    launches = browser_type.launch_persistent_context.await_args_list
    assert [launch.kwargs['executable_path'] for launch in launches] == ['/a/chrome', '/b/chrome']
