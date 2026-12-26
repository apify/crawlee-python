from __future__ import annotations

import pytest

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


@pytest.mark.parametrize(
    'payload',
    [
        pytest.param(None, id='none'),
        pytest.param(b'', id='empty'),
        pytest.param(b'{"key": "value"}', id='json'),
        pytest.param('\u00e9clair'.encode(), id='utf-8-text'),
        pytest.param('\u00e9clair'.encode('latin-1'), id='latin-1-text'),
        pytest.param(bytes(range(256)), id='all-byte-values'),
        pytest.param(b'__crawlee_base64__:gP8=', id='text-that-looks-encoded'),
        pytest.param(b'__crawlee_base64__:not base64', id='text-with-prefix-only'),
        pytest.param(b'__crawlee_base64__:\xff', id='binary-with-prefix'),
    ],
)
def test_payload_survives_serialization(payload: bytes | None) -> None:
    """Verify that a payload with any bytes is the same after the request is serialized and loaded back."""
    request = Request.from_url('https://example.com', method='POST', payload=payload)

    assert Request.model_validate(request.model_dump()).payload == payload
    assert Request.model_validate_json(request.model_dump_json()).payload == payload


def test_text_payload_is_serialized_as_plain_text() -> None:
    """Verify that a UTF-8 payload is stored as readable text, the same as in the older versions."""
    request = Request.from_url('https://example.com', method='POST', payload='name=\u00e9clair')

    assert request.model_dump()['payload'] == 'name=\u00e9clair'


@pytest.mark.parametrize(
    'payload',
    [
        pytest.param('\u00e9clair', id='text'),
        pytest.param('__crawlee_base64__:gP8=', id='text-that-looks-encoded'),
    ],
)
def test_string_payload_from_model_copy_survives_serialization(payload: str) -> None:
    """Verify that a string payload set with `model_copy`, which skips validation, can be serialized."""
    request = Request.from_url('https://example.com', method='POST').model_copy(update={'payload': payload})

    assert Request.model_validate(request.model_dump()).payload == payload.encode()
    assert Request.model_validate_json(request.model_dump_json()).payload == payload.encode()


@pytest.mark.parametrize(
    'stored_payload',
    [
        pytest.param('name=value', id='text'),
        pytest.param('__crawlee_base64__:some text', id='prefix-without-base64'),
        pytest.param('__crawlee_base64__:\u00e9clair', id='prefix-with-non-ascii-text'),
    ],
)
def test_stored_text_payload_is_loaded_unchanged(stored_payload: str) -> None:
    """Verify that a stored payload that isn't base64-encoded is loaded as text."""
    request = Request.from_url('https://example.com', method='POST')
    stored_request = {**request.model_dump(), 'payload': stored_payload}

    assert Request.model_validate(stored_request).payload == stored_payload.encode()
