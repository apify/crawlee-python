from __future__ import annotations

from typing import TYPE_CHECKING
from unittest.mock import Mock

import pytest
from curl_cffi.requests.exceptions import RequestException

from crawlee.http_clients._curl_impersonate import _CurlImpersonateResponse

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


async def test_read_stream_consumed_after_failure() -> None:
    """A stream that failed while being read cannot be read again."""

    async def aiter_content() -> AsyncIterator[bytes]:
        yield b'first'
        raise RequestException('Connection lost')

    response = Mock()
    response.aiter_content = aiter_content
    http_response = _CurlImpersonateResponse(response, is_stream=True)

    with pytest.raises(RequestException):
        [chunk async for chunk in http_response.read_stream()]

    with pytest.raises(RuntimeError, match='already consumed'):
        [chunk async for chunk in http_response.read_stream()]
