from __future__ import annotations

import re

MAX_ID_LENGTH = 217
"""The longest ID that keeps every key built from it within the 256-character key-value store key limit. The longest
key prefix is `CRAWLEE_RENDERING_TYPE_PREDICTOR_STATE_`, with 39 characters."""

_ID_PATTERN = re.compile(rf"[a-zA-Z0-9!\-_.'()]{{1,{MAX_ID_LENGTH}}}")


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
