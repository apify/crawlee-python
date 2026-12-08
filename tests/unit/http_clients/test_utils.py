from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, Mock

import pytest

from crawlee.http_clients._utils import ClientCache

if TYPE_CHECKING:
    from crawlee.http_clients._utils import ClientLease


def _get_or_add(cache: ClientCache[str, Mock], key: str) -> ClientLease[Mock]:
    return cache.get(key) or cache.add(key, Mock())


async def test_evicts_least_recently_used_client() -> None:
    """Test that a client over the limit evicts the least recently used one, which is closed without a lease."""
    close = AsyncMock()
    cache = ClientCache[str, Mock](2, close=close)
    first = _get_or_add(cache, 'a').client
    second = _get_or_add(cache, 'b').client

    _get_or_add(cache, 'a')
    _get_or_add(cache, 'c')
    await asyncio.sleep(0)

    close.assert_awaited_once_with(second)
    assert _get_or_add(cache, 'a').client is first


async def test_evicted_client_closed_after_lease() -> None:
    """Test that a client evicted while leased is closed on the next `get` after its lease is gone."""
    close = AsyncMock()
    cache = ClientCache[str, Mock](1, close=close)
    lease = _get_or_add(cache, 'a')
    client = lease.client

    _get_or_add(cache, 'b')
    await asyncio.sleep(0)
    close.assert_not_awaited()

    del lease
    await asyncio.sleep(0)
    close.assert_not_awaited()

    cache.get('b')
    await asyncio.sleep(0)
    close.assert_awaited_once_with(client)


async def test_zero_size_creates_client_per_use() -> None:
    """Test that with a size of 0 every use gets a client of its own, which is closed after its lease is gone."""
    close = AsyncMock()
    cache = ClientCache[str, Mock](0, close=close)
    first = _get_or_add(cache, 'a')
    second = _get_or_add(cache, 'a')
    assert first.client is not second.client

    await asyncio.sleep(0)
    close.assert_not_awaited()

    client = first.client
    del first
    cache.get('a')
    await asyncio.sleep(0)
    close.assert_awaited_once_with(client)


def test_no_size_keeps_every_client() -> None:
    """Test that without a size the cache keeps every client."""
    cache = ClientCache[str, Mock](None, close=None)

    # One more than the default `client_cache_size` of the HTTP clients.
    for index in range(257):
        _get_or_add(cache, str(index))

    assert len(cache) == 257


async def test_close_all_closes_leased_clients() -> None:
    """Test that `close_all` closes the cached clients and the evicted leased ones, each once, and empties the cache."""
    close = AsyncMock()
    cache = ClientCache[str, Mock](1, close=close)
    lease = _get_or_add(cache, 'a')
    evicted = lease.client
    cached = _get_or_add(cache, 'b').client

    await cache.close_all()
    assert {await_call.args[0] for await_call in close.await_args_list} == {evicted, cached}

    del lease
    assert cache.get('b') is None
    await asyncio.sleep(0)
    assert close.await_count == 2


async def test_failed_close_logged(caplog: pytest.LogCaptureFixture) -> None:
    """Test that a client that fails to close is logged, and `close_all` still closes the others."""
    close = AsyncMock(side_effect=[RuntimeError('boom'), None])
    cache = ClientCache[str, Mock](2, close=close)
    _get_or_add(cache, 'a')
    _get_or_add(cache, 'b')

    with caplog.at_level(logging.WARNING):
        await cache.close_all()

    assert close.await_count == 2
    assert [(record.levelno, record.getMessage()) for record in caplog.records] == [
        (logging.WARNING, 'Failed to close a client of the HTTP library.')
    ]


def test_negative_size_raises() -> None:
    """Test that a negative size is rejected."""
    with pytest.raises(ValueError, match='must not be negative'):
        ClientCache[str, Mock](-1, close=None)
