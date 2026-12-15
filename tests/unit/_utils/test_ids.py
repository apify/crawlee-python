from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from crawlee._utils.ids import MAX_ID_LENGTH, MAX_KEY_LENGTH, validate_id, validate_key
from crawlee.crawlers._adaptive_playwright._rendering_type_predictor import DefaultRenderingTypePredictor
from crawlee.sessions import SessionPool
from crawlee.statistics import Statistics

if TYPE_CHECKING:
    from collections.abc import Callable


@pytest.mark.parametrize(
    'value',
    [
        pytest.param('my-id', id='hyphen'),
        pytest.param("a.b_c!(1)'", id='all-allowed-special-characters'),
        pytest.param('x' * MAX_ID_LENGTH, id='max-length'),
    ],
)
def test_validate_id_accepts_valid_id(value: str) -> None:
    """An ID that can be part of a key-value store key passes."""
    validate_id(value, 'Owner')


@pytest.mark.parametrize(
    'value',
    [
        pytest.param('a/b', id='slash'),
        pytest.param('', id='empty'),
        pytest.param('x' * (MAX_ID_LENGTH + 1), id='too-long'),
    ],
)
def test_validate_id_rejects_invalid_id(value: str) -> None:
    """An ID that can't be part of a key-value store key raises `ValueError` naming the owner."""
    with pytest.raises(ValueError, match='The `id` of `Owner` must'):
        validate_id(value, 'Owner')


def test_validate_id_rejects_non_string() -> None:
    """An ID that isn't a string raises `TypeError` naming the owner and the type."""
    with pytest.raises(TypeError, match='The `id` of `Owner` must be a string, got int'):
        validate_id(5, 'Owner')


@pytest.mark.parametrize(
    'create_component',
    [
        pytest.param(lambda id: SessionPool(id=id), id='session-pool'),
        pytest.param(lambda id: Statistics.with_default_state(id=id), id='statistics'),
        pytest.param(lambda id: DefaultRenderingTypePredictor(id=id), id='rendering-type-predictor'),
    ],
)
def test_components_reject_invalid_id(create_component: Callable[[str], object]) -> None:
    """The components that use their ID in a key-value store key reject an invalid ID."""
    with pytest.raises(ValueError, match='must be at most'):
        create_component('a/b')


def test_longest_key_of_max_length_id_fits_key_limit() -> None:
    """The longest key built from an ID of the maximum length is a valid 256-character key."""
    predictor = DefaultRenderingTypePredictor(id='x' * MAX_ID_LENGTH)
    assert len(predictor._state._persist_state_key) == 256


@pytest.mark.parametrize(
    'key',
    [
        pytest.param("a.b_c!(1)'-", id='all-allowed-special-characters'),
        pytest.param('..', id='dots-only'),
        pytest.param('x' * MAX_KEY_LENGTH, id='max-length'),
    ],
)
def test_validate_key_accepts_valid_key(key: str) -> None:
    """A valid key-value store key passes."""
    validate_key(key)


@pytest.mark.parametrize(
    'key',
    [
        pytest.param('a/b', id='slash'),
        pytest.param('a b', id='space'),
        pytest.param('caf\u00e9', id='non-ascii'),
        pytest.param('', id='empty'),
        pytest.param('x' * (MAX_KEY_LENGTH + 1), id='too-long'),
    ],
)
def test_validate_key_rejects_invalid_key(key: str) -> None:
    """An invalid key-value store key raises `ValueError`."""
    with pytest.raises(ValueError, match='A key-value store key must be at most 256 characters'):
        validate_key(key)
