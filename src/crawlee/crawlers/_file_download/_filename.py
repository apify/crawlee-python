from __future__ import annotations

import re
import unicodedata
from email.message import EmailMessage
from pathlib import PurePosixPath

from yarl import URL

_MAX_FILENAME_BYTES = 255

# The stdlib header parser takes time quadratic in the header length and runs on the event loop, so longer headers
# are not parsed. The limit fits a 255-byte name in both `filename*` and `filename`.
_MAX_CONTENT_DISPOSITION_LENGTH = 4096

# Characters that Windows does not allow in file names. A `:` would also make a drive-relative path or an NTFS
# alternate data stream.
_WINDOWS_INVALID_CHARS = re.compile(r'[<>:"|?*]')

# Names that Windows maps to devices, such as the null device, with or without an extension.
_WINDOWS_RESERVED_NAMES = frozenset(
    {'CON', 'PRN', 'AUX', 'NUL'}
    | {f'{prefix}{digit}' for prefix in ('COM', 'LPT') for digit in '0123456789\u00b9\u00b2\u00b3'}
)


def get_suggested_filename(*, content_disposition: str | None, url: str) -> str | None:
    """Get a file name for a downloaded file that is safe to use as a single path component.

    The name comes from the `filename*` or `filename` parameter of the `Content-Disposition` header, or from the last
    path segment of the URL when the header gives no usable name.

    Args:
        content_disposition: The value of the `Content-Disposition` response header.
        url: The URL the file was downloaded from.

    Returns:
        The sanitized file name, or `None` if neither source gives a usable name.
    """
    if content_disposition:
        filename = _sanitize_filename(_parse_content_disposition_filename(content_disposition))
        if filename is not None:
            return filename

    return _sanitize_filename(URL(url).name)


def _parse_content_disposition_filename(content_disposition: str) -> str | None:
    """Get the `filename*` or `filename` parameter from a `Content-Disposition` header value."""
    if len(content_disposition) > _MAX_CONTENT_DISPOSITION_LENGTH:
        return None

    # The header comes from the server, and the stdlib parser raises various exceptions on malformed values, such as
    # `ValueError`, `IndexError`, or `RecursionError`.
    message = EmailMessage()
    try:
        message['content-disposition'] = content_disposition
        return message.get_filename()
    except Exception:
        return None


def _sanitize_filename(filename: str | None) -> str | None:
    """Reduce a file name from an untrusted source to a single safe path component."""
    if not filename:
        return None

    # Keep only the last path component for both POSIX and Windows separators.
    filename = re.split(r'[/\\]', filename)[-1]

    # Drop control and format characters, such as NUL or the right-to-left override used to fake file extensions.
    filename = ''.join(char for char in filename if unicodedata.category(char) not in {'Cc', 'Cf'})
    filename = _WINDOWS_INVALID_CHARS.sub('_', filename)

    # Windows drops trailing dots and spaces. Stripping them also turns `.` and `..` into an empty name.
    filename = filename.strip().rstrip('. ')
    if not filename:
        return None

    base_name = filename.split('.', 1)[0].rstrip(' ')
    if base_name.upper() in _WINDOWS_RESERVED_NAMES:
        filename = f'_{filename}'

    # Truncation can leave a trailing dot or space at the new end of the name.
    filename = _truncate_filename(filename).rstrip('. ')
    return filename or None


def _truncate_filename(filename: str) -> str:
    """Shorten a file name to the length most file systems allow, keeping its extension."""
    if len(filename.encode()) <= _MAX_FILENAME_BYTES:
        return filename

    path = PurePosixPath(filename)
    stem, extension = path.stem, path.suffix
    if len(extension.encode()) >= _MAX_FILENAME_BYTES:
        stem, extension = filename, ''

    max_stem_bytes = _MAX_FILENAME_BYTES - len(extension.encode())
    return stem.encode()[:max_stem_bytes].decode(errors='ignore') + extension
