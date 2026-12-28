from __future__ import annotations

from functools import partial
from unittest.mock import create_autospec

import pytest

from crawlee import Request
from crawlee.request_loaders import RequestManager
from crawlee.storage_backends.models import ProcessedRequest

STORED_URL = 'https://a.placeholder.com/stored'


def _processed(request: str | Request, *, forefront: bool) -> ProcessedRequest:  # noqa: ARG001
    url = request.url if isinstance(request, Request) else request
    return ProcessedRequest(unique_key=url, was_already_present=url == STORED_URL, was_already_handled=False)


@pytest.mark.parametrize(
    ('urls', 'expected_processed', 'expected_over_limit'),
    [
        pytest.param(
            [STORED_URL, 'https://a.placeholder.com/1', 'https://a.placeholder.com/2'],
            [STORED_URL, 'https://a.placeholder.com/1'],
            ['https://a.placeholder.com/2'],
            id='stored-request-not-counted',
        ),
        pytest.param(
            ['https://a.placeholder.com/1', 'https://a.placeholder.com/1', 'https://a.placeholder.com/2'],
            ['https://a.placeholder.com/1'],
            ['https://a.placeholder.com/2'],
            id='added-duplicate-not-over-limit',
        ),
    ],
)
async def test_add_requests_stops_at_max_new(
    urls: list[str], expected_processed: list[str], expected_over_limit: list[str]
) -> None:
    """The default `add_requests` adds requests until `max_new_requests` new ones are added and returns the others."""
    manager = create_autospec(RequestManager, instance=True, spec_set=True)
    manager.add_request.side_effect = _processed
    manager._transform_request.side_effect = Request.from_url
    manager._transform_requests.side_effect = partial(RequestManager._transform_requests, manager)

    result = await RequestManager.add_requests(manager, urls, max_new_requests=1)

    assert [request.unique_key for request in result.processed_requests] == expected_processed
    assert [request.url for request in result.requests_over_limit] == expected_over_limit
    assert manager.add_request.await_count == len(expected_processed)


async def test_negative_max_new_raises() -> None:
    """The default `add_requests` raises for a negative `max_new_requests` before adding any request."""
    manager = create_autospec(RequestManager, instance=True, spec_set=True)

    with pytest.raises(ValueError, match='must not be negative'):
        await RequestManager.add_requests(manager, ['https://a.placeholder.com/1'], max_new_requests=-1)

    manager.add_request.assert_not_awaited()
