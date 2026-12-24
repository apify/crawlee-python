from __future__ import annotations

import asyncio
import csv
import errno
import json
import os
import re
import sys
import tempfile
from asyncio import sleep as _retry_sleep  # Using alias for testing purposes
from datetime import timedelta
from logging import getLogger
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping
    from typing import Any, TextIO, Unpack

    from crawlee._types import ExportDataCsvKwargs, ExportDataJsonKwargs, JsonSerializable

logger = getLogger(__name__)

_WRITE_ATTEMPTS = 3
"""How many attempts `atomic_write` makes at a write that keeps failing with a transient error."""

_WRITE_RETRY_DELAY = timedelta(milliseconds=500)
"""The wait before the second attempt at a write, doubled before each later one."""

if sys.platform == 'win32':

    def _write_file(path: Path, data: str | bytes) -> None:
        """Windows-specific file write implementation.

        This implementation writes directly to the file without using a temporary file, because
        they are problematic due to permissions issues on Windows.
        """
        if isinstance(data, bytes):
            path.write_bytes(data)
        elif isinstance(data, str):
            path.write_text(data, encoding='utf-8')
        else:
            raise TypeError(f'Unsupported data type: {type(data)}. Expected str or bytes.')
else:

    def _write_file(path: Path, data: str | bytes) -> None:
        """Linux/Unix-specific file write implementation using temporary files."""
        dir_path = path.parent
        fd, tmp_path = tempfile.mkstemp(
            suffix=f'{path.suffix}.tmp',
            prefix=f'{path.name}.',
            dir=str(dir_path),
        )

        if not isinstance(data, (str, bytes)):
            raise TypeError(f'Unsupported data type: {type(data)}. Expected str or bytes.')

        try:
            if isinstance(data, bytes):
                with os.fdopen(fd, 'wb') as tmp_file:
                    tmp_file.write(data)
            else:
                with os.fdopen(fd, 'w', encoding='utf-8') as tmp_file:
                    tmp_file.write(data)

            # Atomically replace the destination file with the temporary file
            Path(tmp_path).replace(path)
        except Exception:
            Path(tmp_path).unlink(missing_ok=True)
            raise


def validate_subdirectory(base_dir: Path, subdirectory: str) -> Path:
    """Resolve a storage subdirectory inside a base directory.

    Joins `subdirectory` onto `base_dir` and verifies that the result is a direct child of `base_dir`, so a
    storage name or alias always maps to a single subdirectory under the storage directory rather than a nested
    path (e.g. `nested/inside`) or somewhere else entirely (e.g. a value containing `..` or an absolute path).

    Args:
        base_dir: The base storage directory (e.g. the `key_value_stores` directory).
        subdirectory: The storage name or alias to use as the subdirectory.

    Returns:
        The validated full path to the storage subdirectory.

    Raises:
        ValueError: If the resolved path is not a direct child of `base_dir`.
    """
    # Normalize lexically (no filesystem access), so symlinks are not followed and the check is deterministic.
    base_resolved = Path(os.path.normpath(base_dir))
    target_resolved = Path(os.path.normpath(base_dir / subdirectory))

    # The target must be a direct child of the base directory, so it maps to a single subdirectory - reject path
    # separators, parent directory references ("..") and absolute paths.
    if target_resolved.parent != base_resolved:
        raise ValueError(
            f'Invalid storage name or alias "{subdirectory}". It must map to a single subdirectory under the '
            f'storage directory and must not contain path separators, parent directory references ("..") or '
            f'absolute paths.'
        )

    return target_resolved


def infer_mime_type(value: Any) -> str:
    """Infer the MIME content type from the value.

    Args:
        value: The value to infer the content type from.

    Returns:
        The inferred MIME content type.
    """
    if isinstance(value, (bytes, bytearray, memoryview)):
        return 'application/octet-stream'

    if isinstance(value, str):
        return 'text/plain; charset=utf-8'

    # Any other value is stored as JSON.
    return 'application/json; charset=utf-8'


_CHARSET_PATTERN = re.compile(r'(?:^|;)\s*charset\s*=\s*(?:"([^"]*)"|([^;\s]*))', re.IGNORECASE)


def parse_content_type_charset(value: str | None) -> str | None:
    """Get the `charset` parameter of a MIME content type, such as a `Content-Type` header value, if it has one."""
    if not value:
        return None
    match = _CHARSET_PATTERN.search(value)
    if match is None:
        return None
    return (match.group(1) or match.group(2) or '').strip() or None


async def json_dumps(obj: Any) -> str:
    """Serialize an object to a JSON-formatted string with specific settings.

    Args:
        obj: The object to serialize.

    Returns:
        A string containing the JSON representation of the input object.
    """
    return await asyncio.to_thread(json.dumps, obj, ensure_ascii=False, indent=2, default=str)


def _is_transient_write_error(error: OSError) -> bool:
    """Return whether another attempt at the write can get past the error."""
    # Windows refuses the write while another process, such as a virus scanner, holds the file open.
    if sys.platform == 'win32' and isinstance(error, PermissionError):
        return True
    return isinstance(error, TimeoutError) or error.errno in {errno.EMFILE, errno.ENFILE}


async def atomic_write(
    path: Path,
    data: str | bytes,
) -> None:
    """Write data to a file atomically to prevent data corruption or partial writes.

    This function handles both text and binary data. The binary mode is automatically
    detected based on the data type (bytes = binary, str = text). It ensures atomic
    writing by creating a temporary file and then atomically replacing the target file,
    which prevents data corruption if the process is interrupted during the write operation.

    A write that fails with a transient error, such as too many open files, is tried again up to 2 times.

    Args:
        path: The path to the destination file.
        data: The data to write to the file (string or bytes).
    """
    for attempt in range(_WRITE_ATTEMPTS):
        try:
            # Use the platform-specific write function resolved at import time.
            await asyncio.to_thread(_write_file, path, data)
        except OSError as error:
            if attempt == _WRITE_ATTEMPTS - 1 or not _is_transient_write_error(error):
                raise
            delay = (_WRITE_RETRY_DELAY * 2**attempt).total_seconds()
            logger.debug(
                'Writing %s: attempt %s/%s failed. Retrying in %.2f seconds.',
                path,
                attempt + 1,
                _WRITE_ATTEMPTS,
                delay,
                exc_info=error,
            )
            await _retry_sleep(delay)
        else:
            return


async def export_json_to_stream(
    iterator: AsyncIterator[Mapping[str, JsonSerializable]],
    dst: TextIO,
    **kwargs: Unpack[ExportDataJsonKwargs],
) -> None:
    items = [item async for item in iterator]
    json.dump(items, dst, **kwargs)


def _to_csv_row(item: Mapping[str, JsonSerializable]) -> dict[str, JsonSerializable]:
    """Copy the item with its dicts and lists written as JSON, as Crawlee JS does."""
    row = dict(item)
    for key, value in item.items():
        if isinstance(value, (dict, list)):
            text = json.dumps(value, ensure_ascii=False, separators=(',', ':'), default=str)
            # A dataset from the SQL storage of Crawlee v1 or from Crawlee JS v3 can hold an unpaired surrogate, such as
            # an emoji cut in half. It can't be written as UTF-8, so it becomes a JSON escape.
            row[key] = text.encode('utf-8', 'backslashreplace').decode()
    return row


async def export_csv_to_stream(
    iterator: AsyncIterator[Mapping[str, JsonSerializable]],
    dst: TextIO,
    *,
    collect_all_keys: bool = False,
    **writer_kwargs: Unpack[ExportDataCsvKwargs],
) -> None:
    # Rows end with '\n' unless `lineterminator` or `dialect` is given. The `csv` module default is '\r\n'.
    if 'lineterminator' not in writer_kwargs and 'dialect' not in writer_kwargs:
        writer_kwargs['lineterminator'] = '\n'

    # The real writer cannot be built until the first item's keys are known, so construct a throwaway one up front
    # to validate the options. Without this, an export configured with e.g. `delimiter='ab'` would raise only when
    # the dataset happens to contain an item, and silently succeed on a run that scraped nothing.
    csv.DictWriter(dst, fieldnames=[], extrasaction='ignore', **writer_kwargs)

    if collect_all_keys:
        items = [item async for item in iterator if item]
        if not items:
            return

        fieldnames = list(dict.fromkeys(key for item in items for key in item))
        writer = csv.DictWriter(dst, fieldnames=fieldnames, extrasaction='ignore', **writer_kwargs)
        writer.writeheader()
        for item in items:
            writer.writerow(_to_csv_row(item))
        return

    writer = None
    header_keys: set[str] = set()
    dropped_keys: set[str] = set()

    async for item in iterator:
        if not item:
            continue

        if writer is None:
            writer = csv.DictWriter(dst, fieldnames=list(item), extrasaction='ignore', **writer_kwargs)
            writer.writeheader()
            header_keys = set(writer.fieldnames)

        dropped_keys.update(item.keys() - header_keys)
        writer.writerow(_to_csv_row(item))

    # The header comes from the first item, so any key introduced by a later item is dropped. Dropping them is
    # intentional and matches Crawlee for JS. Doing it silently is not, so report it once for the whole export.
    if dropped_keys:
        logger.warning(
            'CSV export dropped %d key(s) not present in the first item: %s. '
            'Pass collect_all_keys=True to include keys from all items as columns.',
            len(dropped_keys),
            # The keys are annotated as `str`, but nothing enforces that at runtime, and a storage backend that
            # does not round-trip items through JSON hands them over as pushed. Stringify them so building the
            # message cannot fail on a key that is not a string, or on a set mixing several key types.
            ', '.join(sorted(str(key) for key in dropped_keys)),
        )
