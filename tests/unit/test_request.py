from __future__ import annotations

from crawlee import Request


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
    assert request.max_retries == 3
    assert request.enqueue_strategy == 'same-hostname'


def test_assigned_user_data_keeps_label_and_crawlee_data() -> None:
    """Verify a plain dict assigned to `user_data` replaces the user's values, but not the label and Crawlee's data."""
    request = Request.from_url('https://example.com', label='DETAIL', user_data={'old': 1}, max_retries=3)

    request.user_data = {'new': 2}

    assert dict(request.user_data) == {'new': 2, 'label': 'DETAIL'}
    assert request.label == 'DETAIL'
    assert request.max_retries == 3
    assert Request.model_validate_json(request.model_dump_json(by_alias=True)).model_dump() == request.model_dump()


def test_assigned_user_data_can_change_label() -> None:
    """Verify a label in the dict assigned to `user_data` replaces the label of the request."""
    request = Request.from_url('https://example.com', label='LIST')

    request.user_data = {'label': 'DETAIL'}
    assert request.label == request.user_data['label'] == 'DETAIL'

    request.user_data = {'label': None}
    assert request.label is None
