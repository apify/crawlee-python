from __future__ import annotations

import logging
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

from crawlee.storage_backends import MemoryStorageBackend

if TYPE_CHECKING:
    import pytest


async def test_close_awaits_each_callback_once(caplog: pytest.LogCaptureFixture) -> None:
    """`close` awaits each callback registered with `on_close` once, and one that fails is logged."""
    storage_backend = MemoryStorageBackend()
    failing_callback = AsyncMock(side_effect=RuntimeError('callback failed'))
    callback = AsyncMock()
    storage_backend.on_close(failing_callback)
    storage_backend.on_close(callback)

    with caplog.at_level(logging.ERROR):
        await storage_backend.close()
        await storage_backend.close()

    failing_callback.assert_awaited_once()
    callback.assert_awaited_once()
    assert caplog.messages == ['A close callback of the storage backend failed.']
