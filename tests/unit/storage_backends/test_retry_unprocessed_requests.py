from __future__ import annotations

from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, Mock, call

from crawlee import Request
from crawlee.storage_backends._utils import retry_unprocessed_requests
from crawlee.storage_backends.models import AddRequestsResponse, ProcessedRequest, UnprocessedRequest

if TYPE_CHECKING:
    import pytest


def _response(*, processed: list[Request], unprocessed: list[Request]) -> AddRequestsResponse:
    return AddRequestsResponse(
        processed_requests=[
            ProcessedRequest(unique_key=request.unique_key, was_already_present=False, was_already_handled=False)
            for request in processed
        ],
        unprocessed_requests=[
            UnprocessedRequest(unique_key=request.unique_key, url=request.url, method=request.method)
            for request in unprocessed
        ],
    )


async def test_retries_only_unprocessed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that each retry adds only the requests left unprocessed, with the same options and a longer wait."""
    a, b, c = (Request.from_url(f'https://example.com/{name}') for name in 'abc')
    add_batch = AsyncMock(
        side_effect=[
            _response(processed=[a], unprocessed=[b, c]),
            _response(processed=[b], unprocessed=[c]),
            _response(processed=[c], unprocessed=[]),
        ]
    )
    sleep = AsyncMock()
    monkeypatch.setattr('crawlee.storage_backends._utils._retry_sleep', sleep)
    backend = Mock()

    response = await retry_unprocessed_requests(add_batch)(backend, [a, b, c], forefront=True)

    assert add_batch.await_args_list == [
        call(backend, [a, b, c], forefront=True),
        call(backend, [b, c], forefront=True),
        call(backend, [c], forefront=True),
    ]
    assert sleep.await_args_list == [call(1), call(2)]
    assert [request.unique_key for request in response.processed_requests] == [a.unique_key, b.unique_key, c.unique_key]
    assert response.unprocessed_requests == []


async def test_unprocessed_after_all_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a request still unprocessed after 5 retries comes back as unprocessed."""
    request = Request.from_url('https://example.com')
    add_batch = AsyncMock(return_value=_response(processed=[], unprocessed=[request]))
    sleep = AsyncMock()
    monkeypatch.setattr('crawlee.storage_backends._utils._retry_sleep', sleep)

    response = await retry_unprocessed_requests(add_batch)(Mock(), [request])

    assert add_batch.await_count == 6
    assert sleep.await_args_list == [call(1), call(2), call(3), call(4), call(5)]
    assert [unprocessed.unique_key for unprocessed in response.unprocessed_requests] == [request.unique_key]
