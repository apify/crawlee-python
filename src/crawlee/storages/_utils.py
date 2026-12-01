from __future__ import annotations

import asyncio
import codecs
import json
import re
from collections import UserString
from collections.abc import Mapping, Sequence
from typing import Any

from pydantic_core import PydanticSerializationError, to_jsonable_python

from crawlee._types import JsonSerializable
from crawlee._utils.file import infer_mime_type, parse_content_type_charset

NAME_REGEX = re.compile(r'^([a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9-]*[a-zA-Z0-9])$')


def validate_storage_name(name: str | None) -> None:
    if name and not NAME_REGEX.match(name):
        raise ValueError(
            f'Invalid storage name "{name}". Name can only contain letters "a" through "z", the digits "0" through'
            '"9", and the hyphen ("-") but only in the middle of the string (e.g. "my-value-1")'
        )


def validate_storage_alias(alias: str | None) -> None:
    """Validate a storage alias that is used as an on-disk subdirectory name.

    Unlike storage names, aliases may contain underscores and dots (e.g. the reserved `__default__` alias),
    but must not contain path separators or parent-directory references, so an alias always maps to a single
    directory under the storage directory.
    """
    if alias is None:
        return

    if not alias or '/' in alias or '\\' in alias or '\x00' in alias or alias in {'.', '..'}:
        raise ValueError(
            f'Invalid storage alias "{alias}". Alias must not be empty, contain path separators ("/", "\\") or '
            f'null bytes, or be a directory reference (".", "..").'
        )


_JSON_MEDIA_TYPE = 'application/json'

_TEXT_MEDIA_TYPE_PATTERN = re.compile(r'text/.*|application/.*xml')

_V1_NONE_MEDIA_TYPE = 'application/x-none'
"""The content type Crawlee v1 stored a `None` value under, instead of deleting the record."""


async def serialize_value(value: Any, content_type: str | None) -> tuple[bytes, str]:
    """Serialize a value into the bytes a KVS backend stores, and resolve its content type.

    Bytes-like and string values are stored as they are, under the given content type. Any other value is stored as
    JSON. Without a content type, bytes-like values get `application/octet-stream`, strings `text/plain` and other
    values `application/json`.

    Objects JSON doesn't support, such as a `datetime` or a Pydantic model, are converted with
    `pydantic_core.to_jsonable_python`.

    Raises:
        TypeError: If the value is neither a string nor bytes-like, and the content type isn't JSON, or if it holds an
            object that can't be converted to JSON.
    """
    content_type = content_type or infer_mime_type(value)

    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value), content_type

    charset = parse_content_type_charset(content_type) or 'utf-8'

    if isinstance(value, str):
        return value.encode(charset), content_type

    if _get_media_type(content_type) != _JSON_MEDIA_TYPE:
        raise TypeError(
            f'A value of type {type(value).__name__} can only be stored as JSON, but the content type is '
            f'"{content_type}". Pass the value as `str` or `bytes`, or use a JSON content type.'
        )

    serialized_value = await asyncio.to_thread(
        json.dumps, value, ensure_ascii=False, indent=2, default=_to_json_compatible
    )
    return serialized_value.encode(charset), content_type


def _to_json_compatible(value: Any) -> Any:
    try:
        return to_jsonable_python(value)
    except (PydanticSerializationError, UnicodeDecodeError) as exc:
        raise TypeError(f'Object of type {type(value).__name__} is not JSON serializable: {exc}') from exc


def parse_value(value: bytes, content_type: str) -> Any:
    """Parse the bytes read from a KVS backend according to their content type.

    JSON, text and XML are decoded with the charset of the content type, replacing the bytes it can't decode. JSON is
    then parsed, and text and XML are returned as a string. A record that Crawlee v1 stored for a `None` value is
    read as `None`. A value with any other content type, or with a charset Python can't decode text with, is returned
    as bytes.

    Raises:
        ValueError: If the value has a JSON content type but isn't valid JSON.
    """
    media_type = _get_media_type(content_type)
    if media_type == _V1_NONE_MEDIA_TYPE:
        return None

    is_json = media_type == _JSON_MEDIA_TYPE

    if not is_json and not _TEXT_MEDIA_TYPE_PATTERN.fullmatch(media_type):
        return value

    charset = parse_content_type_charset(content_type) or 'utf-8'
    try:
        # `bytes.decode` doesn't look the charset up for an empty value.
        codec_name = codecs.lookup(charset).name
        # A UTF-8 byte order mark isn't part of a JSON document.
        if is_json and codec_name == 'utf-8':
            charset = 'utf-8-sig'
        text = value.decode(charset, errors='replace')
    except LookupError:
        return value

    return json.loads(text) if is_json else text


def _get_media_type(content_type: str) -> str:
    return content_type.partition(';')[0].strip().lower()


class DatasetItemSnapshots(list[Mapping[str, JsonSerializable]]):
    """Dataset items that `snapshot_dataset_items` checked and copied, which `Dataset.push_data` stores as they are."""


def snapshot_dataset_items(
    data: Sequence[Mapping[str, JsonSerializable]] | Mapping[str, JsonSerializable],
) -> DatasetItemSnapshots:
    """Check the data pushed to a dataset, and return a JSON snapshot of each of its items as a dict.

    The data is a single item or a sequence of items. A string or bytes value counts as a single item. A mapping that
    isn't a dict becomes a dict, a `UserString` becomes a string, another sequence that isn't a list becomes a list,
    `NaN` and infinite numbers become `None` as with `JSON.stringify` in JavaScript, and dict keys that aren't strings
    become strings.

    The snapshot runs in the calling thread. On a build with the GIL, the JSON encoder and decoder hold it while they
    run, so a worker thread wouldn't let the event loop run meanwhile.

    Raises:
        TypeError: If an item isn't a dict or another mapping, holds a value JSON doesn't support, such as a `datetime`
            or `bytes`, or has a key JSON can't represent, such as a tuple.
        ValueError: If an item contains a circular reference, or a string with an unpaired surrogate.
    """
    is_sequence = isinstance(data, Sequence) and not isinstance(data, (str, bytes, bytearray, memoryview))
    items = list(data) if is_sequence else [data]

    for index, item in enumerate(items):
        if not isinstance(item, Mapping):
            position = f' at index {index}' if is_sequence else ''
            raise TypeError(f'Data item{position} is not a dict. You can push only dicts into a dataset.')

    try:
        return DatasetItemSnapshots(_json_round_trip(items))
    except (TypeError, ValueError):
        # The items are serialized all at once, so the one that fails is looked up to name it in the error.
        for index, item in enumerate(items):
            try:
                _json_round_trip(item)
            except (TypeError, ValueError) as exc:
                position = f' at index {index}' if is_sequence else ''
                exc.add_note(f'Data item{position} is not serializable to JSON.')
                # The error of the whole batch is the same error without the note.
                raise exc from None
        raise


def _json_round_trip(value: Any) -> Any:
    serialized = json.dumps(value, ensure_ascii=False, default=_json_default)

    # A string with an unpaired surrogate can't be written as UTF-8, and only text that isn't ASCII can hold one.
    if not serialized.isascii():
        serialized.encode('utf-8')

    return json.loads(serialized, parse_constant=lambda _: None)


def _json_default(value: Any) -> Any:
    if isinstance(value, Mapping):
        return dict(value)
    # Each character of a `UserString` is a `UserString` again, so it's turned into the text it wraps.
    if isinstance(value, UserString):
        return str(value)
    # Bytes are sequences of ints too, but a list of byte values is never what the caller meant.
    if isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray, memoryview)):
        return list(value)
    raise TypeError(f'Object of type {type(value).__name__} is not JSON serializable')
