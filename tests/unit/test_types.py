from __future__ import annotations

from unittest.mock import Mock

import pytest

from crawlee import ConcurrencySettings, HttpHeaders
from crawlee._types import KeyValueStoreChangeRecords


@pytest.mark.parametrize(
    ('kwargs', 'expected_desired_concurrency'),
    [
        pytest.param({}, 10, id='no-args-keeps-default'),
        pytest.param({'max_concurrency': 5}, 5, id='clamped-down-to-max'),
        pytest.param({'min_concurrency': 20}, 20, id='clamped-up-to-min'),
        pytest.param({'max_concurrency': 10}, 10, id='max-equals-default'),
    ],
)
def test_concurrency_settings_default_desired_concurrency(
    kwargs: dict[str, int], expected_desired_concurrency: int
) -> None:
    """Test that the implicit `desired_concurrency` default is clamped to the min/max bounds."""
    settings = ConcurrencySettings(**kwargs)
    assert settings.desired_concurrency == expected_desired_concurrency


@pytest.mark.parametrize(
    ('kwargs', 'match'),
    [
        pytest.param(
            {'max_concurrency': 5, 'desired_concurrency': 8},
            'desired_concurrency cannot be greater than max_concurrency',
            id='explicit-above-max',
        ),
        pytest.param(
            {'min_concurrency': 5, 'desired_concurrency': 2},
            'desired_concurrency cannot be less than min_concurrency',
            id='explicit-below-min',
        ),
    ],
)
def test_concurrency_settings_explicit_desired_concurrency_out_of_bounds(kwargs: dict[str, int], match: str) -> None:
    """Test that an explicitly passed `desired_concurrency` outside the min/max bounds raises `ValueError`."""
    with pytest.raises(ValueError, match=match):
        ConcurrencySettings(**kwargs)


@pytest.mark.parametrize(
    ('headers', 'expected'),
    [
        pytest.param(
            HttpHeaders({'User-Agent': 'agent', 'Accept': '*/*', 'Cookie': 'a=1'}),
            [('user-agent', 'agent'), ('accept', '*/*'), ('cookie', 'a=1')],
            id='passed-to-constructor',
        ),
        pytest.param(
            HttpHeaders({'x-b': '1', 'x-a': '2'}) | HttpHeaders({'x-c': '3', 'x-b': '4'}),
            [('x-b', '4'), ('x-a', '2'), ('x-c', '3')],
            id='overridden-with-or',
        ),
    ],
)
def test_http_headers_keep_order(headers: HttpHeaders, expected: list[tuple[str, str]]) -> None:
    """Test that `HttpHeaders` keeps the headers in the given order, and `|` overrides a header in place."""
    assert list(headers.items()) == expected


@pytest.mark.parametrize(
    ('key', 'value'),
    [
        pytest.param('a/b', 'value', id='invalid-key'),
        pytest.param('', None, id='empty-key-deletion'),
    ],
)
async def test_change_records_reject_invalid_key(key: str, value: str | None) -> None:
    """A `set_value` in a request handler raises for an invalid key and records no change."""
    change_records = KeyValueStoreChangeRecords(Mock())

    with pytest.raises(ValueError, match='A key-value store key must'):
        await change_records.set_value(key, value)

    assert change_records.updates == {}
