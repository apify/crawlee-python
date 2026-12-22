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
    """Verify `from_url` serializes supplied `max_retries` and `enqueue_strategy` into the `__crawlee` block."""
    request = Request.from_url('https://example.com', max_retries=3, enqueue_strategy='same-hostname')

    assert request.model_dump()['user_data']['__crawlee'] == {
        'maxRetries': 3,
        'enqueueStrategy': 'same-hostname',
    }
    crawling_request = CrawlingRequest.from_request(request)
    assert crawling_request.max_retries == 3
    assert crawling_request.enqueue_strategy == 'same-hostname'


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


@pytest.mark.parametrize(
    ('stored', 'expected'),
    [
        pytest.param({'errorMessages': ['Error: first', 'Error: second']}, ['Error: first', 'Error: second'], id='set'),
        pytest.param({'errorMessages': None}, [], id='null'),
        pytest.param({}, [], id='missing'),
    ],
)
def test_error_messages_read_from_stored_request(stored: dict, expected: list[str]) -> None:
    """The error messages of a request stored by Crawlee JS are kept, and unset ones are read as an empty list."""
    request = Request.model_validate({'url': 'https://example.com', 'uniqueKey': 'key', **stored})

    assert request.error_messages == expected
    assert request.model_dump(by_alias=True)['errorMessages'] == expected


def test_crawling_request_from_request_copies_error_messages() -> None:
    """Error messages added to a `CrawlingRequest` don't show up in the source `Request`."""
    request = Request.from_url('https://example.com')

    crawling_request = CrawlingRequest.from_request(request)
    crawling_request.error_messages.append('Error: first')

    assert request.error_messages == []
