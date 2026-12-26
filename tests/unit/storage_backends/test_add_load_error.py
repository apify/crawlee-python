from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from crawlee.storage_backends._utils import add_load_error


@pytest.mark.parametrize(
    ('stored', 'expected_errors'),
    [
        pytest.param({}, ["ValueError('broken')"], id='no-errors'),
        pytest.param({'errorMessages': 5}, ["ValueError('broken')"], id='errors-not-a-list'),
        pytest.param({'errorMessages': ['earlier']}, ['earlier', "ValueError('broken')"], id='earlier-errors'),
    ],
)
def test_error_added_to_json_object(stored: dict, expected_errors: list[str]) -> None:
    """The error and the handling time are added, and the other stored fields stay as they were."""
    before = datetime.now(UTC)

    data = json.dumps({'url': 'https://example.com', **stored})
    record = json.loads(add_load_error(data, ValueError('broken')))

    assert record['url'] == 'https://example.com'
    assert record['errorMessages'] == expected_errors
    assert before <= datetime.fromisoformat(record['handledAt']) <= datetime.now(UTC)


@pytest.mark.parametrize(
    'data',
    [
        pytest.param('not a JSON', id='text'),
        pytest.param(b'\xff', id='non-utf-8-bytes'),
        pytest.param('["https://example.com"]', id='json-array'),
        pytest.param('[' * 100_000, id='too-deep'),
    ],
)
def test_other_data_unchanged(data: str | bytes) -> None:
    """Data that isn't a JSON object has no place for the error and is returned as it is."""
    assert add_load_error(data, ValueError('broken')) == data
