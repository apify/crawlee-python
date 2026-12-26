from __future__ import annotations

import pytest

from crawlee import CrawlingRequest, Request


def test_from_url_does_not_mutate_caller_user_data() -> None:
    """Verify `from_url` leaves the caller's `user_data` dict and its nested `__crawlee` block untouched."""
    user_data = {'__crawlee': {'crawlDepth': 2}}
    original_crawlee_data = user_data['__crawlee']

    Request.from_url('https://example.com', user_data=user_data, enqueue_strategy='same-domain')

    assert user_data['__crawlee'] is original_crawlee_data
    assert user_data['__crawlee'] == {'crawlDepth': 2}


def test_from_url_can_reuse_same_user_data_dict() -> None:
    """Verify the same `user_data` dict object can be passed to `from_url` twice without raising."""
    user_data = {'__crawlee': {'crawlDepth': 2}}

    # The first call used to replace the nested `__crawlee` value with a model that rejects item assignment.
    Request.from_url('https://example.com', user_data=user_data, enqueue_strategy='same-domain')
    Request.from_url('https://example.com', user_data=user_data, enqueue_strategy='same-domain')


def test_from_url_omits_crawlee_data_when_empty() -> None:
    """Verify `from_url` does not write a `__crawlee` block when no crawlee-specific options are supplied."""
    request = Request.from_url('https://example.com')

    assert '__crawlee' not in request.model_dump()['user_data']


def test_from_url_keeps_crawlee_data_when_supplied() -> None:
    """Verify `from_url` serializes the supplied crawler options into the `__crawlee` block."""
    request = Request.from_url(
        'https://example.com', max_retries=3, enqueue_strategy='same-hostname', session_id='session-1'
    )

    assert request.model_dump()['user_data']['__crawlee'] == {
        'maxRetries': 3,
        'enqueueStrategy': 'same-hostname',
        'sessionId': 'session-1',
    }
    crawling_request = CrawlingRequest.from_request(request)
    assert crawling_request.max_retries == 3
    assert crawling_request.enqueue_strategy == 'same-hostname'


@pytest.mark.parametrize(
    'key',
    [
        pytest.param('sessionId', id='camel-case'),
        pytest.param('session_id', id='snake-case'),
    ],
)
def test_stored_session_id_is_read(key: str) -> None:
    """Verify a stored request keeps its session ID under the current key and under the one that v1 wrote."""
    record = {
        'url': 'https://example.com',
        'uniqueKey': 'https://example.com',
        'userData': {'__crawlee': {key: 'session-1'}},
    }

    assert CrawlingRequest.model_validate(record).session_id == 'session-1'


def test_from_url_session_id_overrides_user_data() -> None:
    """Verify the `session_id` argument of `from_url` wins over the session ID in the passed `user_data`."""
    user_data = {'__crawlee': {'sessionId': 'session-1'}}

    request = CrawlingRequest.from_url('https://example.com', user_data=user_data, session_id='session-2')

    assert request.session_id == 'session-2'


def test_crawling_request_from_request_exposes_crawlee_data() -> None:
    """`CrawlingRequest.from_request` exposes the crawler options that `Request.from_url` stored."""
    request = Request.from_url('https://example.com', label='detail', session_id='session-1', max_retries=2)

    crawling_request = CrawlingRequest.from_request(request)

    assert crawling_request.unique_key == request.unique_key
    assert crawling_request.label == 'detail'
    assert crawling_request.session_id == 'session-1'
    assert crawling_request.max_retries == 2
    assert crawling_request.crawl_depth == 0
    assert crawling_request.model_dump() == request.model_dump()


def test_crawling_request_from_request_copies_data() -> None:
    """Changes to a `CrawlingRequest` made by `from_request` don't change the source `Request`."""
    request = Request.from_url('https://example.com', user_data={'key': 'value'})

    crawling_request = CrawlingRequest.from_request(request)
    crawling_request.crawl_depth = 3
    crawling_request.user_data['key'] = 'changed'
    crawling_request.retry_count = 1

    assert request.user_data['key'] == 'value'
    assert '__crawlee' not in request.model_dump()['user_data']
    assert request.retry_count == 0


def test_request_equals_crawling_request_with_same_data() -> None:
    """A `Request` and a `CrawlingRequest` with the same data are equal in both directions."""
    request = Request.from_url('https://example.com', label='detail', user_data={'key': 'value'})

    crawling_request = CrawlingRequest.from_request(request)

    assert crawling_request == request
    assert request == crawling_request

    crawling_request.crawl_depth = 1

    assert crawling_request != request


def test_deserialized_request_keeps_label_in_user_data() -> None:
    """Verify a request restored from JSON exposes its label as `user_data['label']`, like the original request."""
    request = Request.from_url('https://example.com', label='DETAIL', user_data={'source': 'test'})

    restored = Request.model_validate_json(request.model_dump_json(by_alias=True))

    assert restored.label == 'DETAIL'
    assert restored.user_data.get('label') == 'DETAIL'
    assert dict(restored.user_data) == {'source': 'test', 'label': 'DETAIL'}
    assert restored == request
