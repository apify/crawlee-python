from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from functools import partial
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest

from crawlee._utils.wait import wait_for, wait_for_all_tasks_to_finish, wait_for_extendable

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable


async def test_zero_timeout_cancels_right_away() -> None:
    """A zero timeout cancels the unfinished tasks without waiting for them."""
    task = asyncio.create_task(asyncio.Event().wait())

    # Capped, as a zero timeout taken for no limit would wait for the task forever.
    await asyncio.wait_for(
        wait_for_all_tasks_to_finish([task], logger=logging.getLogger(__name__), timeout=timedelta(0)),
        timeout=5,
    )

    assert task.cancelled()


@pytest.mark.parametrize(
    'wait',
    [
        pytest.param(partial(wait_for, timeout_message='Internal timeout'), id='wait-for'),
        pytest.param(
            partial(wait_for_extendable, timeout_message=lambda _timeout: 'Internal timeout'), id='wait-for-extendable'
        ),
    ],
)
@pytest.mark.parametrize(
    ('operation', 'message'),
    [
        pytest.param(lambda: asyncio.Event().wait(), 'Internal timeout', id='timeout-expired'),
        pytest.param(
            AsyncMock(side_effect=TimeoutError('Driver timed out')), 'Driver timed out', id='operation-timeout'
        ),
    ],
)
async def test_wait_for_timeout_message(
    wait: Callable[..., Awaitable[object]], operation: Callable[[], Awaitable[object]], message: str
) -> None:
    """The `timeout_message` replaces only the message of a timeout that the wait function raises itself."""
    with pytest.raises(TimeoutError, match=message):
        await wait(operation, timeout=timedelta(seconds=0.05))
