from __future__ import annotations

import re

from crawlee._utils.docs import docs_group

MAX_KEY_LENGTH = 256
"""The longest valid key-value store key."""

MAX_ID_LENGTH = 217
"""The longest ID that keeps every key built from it within the 256-character key-value store key limit. The longest
key prefix is `CRAWLEE_RENDERING_TYPE_PREDICTOR_STATE_`, with 39 characters."""

_KEY_CHARACTERS = r"a-zA-Z0-9!\-_.'()"

_KEY_PATTERN = re.compile(rf'[{_KEY_CHARACTERS}]{{1,{MAX_KEY_LENGTH}}}')

_ID_PATTERN = re.compile(rf'[{_KEY_CHARACTERS}]{{1,{MAX_ID_LENGTH}}}')

_INVALID_KEY_CHARACTER_PATTERN = re.compile(rf'[^{_KEY_CHARACTERS}]')


@docs_group('Functions')
def sanitize_key(value: str) -> str:
    """Replace every character that a key-value store key can't contain with `_`.

    It doesn't shorten the value or fill in an empty one.

    Args:
        value: The text to build a key from, such as a URL or a file name.
    """
    return _INVALID_KEY_CHARACTER_PATTERN.sub('_', value)


def validate_key(key: str) -> None:
    """Check that a key is a valid key-value store key.

    Raises:
        ValueError: If the key is empty, too long, or contains a character other than `a-zA-Z0-9!-_.'()`.
    """
    validate_key_not_empty(key)

    if not _KEY_PATTERN.fullmatch(key):
        raise ValueError(
            f'A key-value store key must be at most {MAX_KEY_LENGTH} characters long and contain only the characters '
            f"a-zA-Z0-9!-_.'(), got {key!r}."
        )


def validate_key_not_empty(key: str) -> None:
    """Check that a key isn't empty, which is all that reading or deleting a record requires."""
    if not key:
        raise ValueError('A key-value store key must not be empty.')


def validate_id(value: object, owner: str) -> None:
    """Check that an ID can be part of a key-value store key.

    Args:
        value: The ID to check.
        owner: The name of the class the ID belongs to, used in the error message.

    Raises:
        TypeError: If the ID isn't a string.
        ValueError: If the ID is empty, too long, or contains a character that a key can't contain.
    """
    if not isinstance(value, str):
        raise TypeError(f'The `id` of `{owner}` must be a string, got {type(value).__name__}.')

    if not _ID_PATTERN.fullmatch(value):
        raise ValueError(
            f'The `id` of `{owner}` must be at most {MAX_ID_LENGTH} characters long and contain only the characters '
            f"a-zA-Z0-9!-_.'(), got {value!r}."
        )
