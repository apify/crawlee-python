from __future__ import annotations

from urllib.parse import quote

import pytest

from crawlee.crawlers._file_download._filename import get_suggested_filename


@pytest.mark.parametrize(
    ('content_disposition', 'url', 'expected'),
    [
        pytest.param(None, 'https://example.com/files/report.pdf', 'report.pdf', id='url-last-segment'),
        pytest.param(None, 'https://example.com/files/report.pdf?token=abc#top', 'report.pdf', id='url-query-ignored'),
        pytest.param(None, 'https://example.com/files/my%20report.pdf', 'my report.pdf', id='url-percent-decoded'),
        pytest.param(None, 'https://example.com/files/..%2F..%2Fsecret.txt', 'secret.txt', id='url-encoded-traversal'),
        pytest.param(None, 'https://example.com/files/..%5C..%5Csecret.txt', 'secret.txt', id='url-encoded-backslash'),
        pytest.param(None, 'https://example.com/files/%2E%2E', None, id='url-dot-dot'),
        pytest.param(None, 'https://example.com/files/', None, id='url-trailing-slash'),
        pytest.param(None, 'https://example.com', None, id='url-no-path'),
        pytest.param(
            'attachment; filename="report.pdf"',
            'https://example.com/download?id=1',
            'report.pdf',
            id='header-filename',
        ),
        pytest.param(
            "attachment; filename*=UTF-8''%C5%BElu%C5%A5.pdf; filename=fallback.pdf",
            'https://example.com/download',
            '\u017elu\u0165.pdf',
            id='header-extended-filename-wins',
        ),
        pytest.param(
            'inline; filename=photo.jpg',
            'https://example.com/download',
            'photo.jpg',
            id='header-inline',
        ),
        pytest.param(
            'attachment; filename="../../etc/passwd"',
            'https://example.com/download',
            'passwd',
            id='header-traversal',
        ),
        pytest.param(
            'attachment; filename="C:\\\\Windows\\\\evil.dll"',
            'https://example.com/download',
            'evil.dll',
            id='header-windows-path',
        ),
        pytest.param(
            'attachment',
            'https://example.com/files/report.pdf',
            'report.pdf',
            id='header-without-filename-falls-back-to-url',
        ),
        pytest.param(
            'attachment; filename=".."',
            'https://example.com/files/report.pdf',
            'report.pdf',
            id='header-unusable-falls-back-to-url',
        ),
        pytest.param(
            'attachment; filename="a\nb.pdf"',
            'https://example.com/files/report.pdf',
            'report.pdf',
            id='header-invalid-falls-back-to-url',
        ),
        pytest.param(
            'attachment; filename*',
            'https://example.com/files/report.pdf',
            'report.pdf',
            id='header-parameter-without-value-falls-back-to-url',
        ),
        pytest.param(
            'attachment; filename=x ' + '(' * 600,
            'https://example.com/files/report.pdf',
            'report.pdf',
            id='header-deeply-nested-comment-falls-back-to-url',
        ),
        pytest.param(
            'attachment; filename="' + 'a' * 5000 + '.pdf"',
            'https://example.com/files/report.pdf',
            'report.pdf',
            id='header-too-long-falls-back-to-url',
        ),
    ],
)
def test_get_suggested_filename(content_disposition: str | None, url: str, expected: str | None) -> None:
    """The name comes from `Content-Disposition`, then the URL, and is reduced to one path component."""
    assert get_suggested_filename(content_disposition=content_disposition, url=url) == expected


@pytest.mark.parametrize(
    ('filename', 'expected'),
    [
        pytest.param('a\x00b.txt', 'ab.txt', id='nul'),
        pytest.param('invoice\u202efdp.exe', 'invoicefdp.exe', id='right-to-left-override'),
        pytest.param('a<b>c:d"e|f?g*h.txt', 'a_b_c_d_e_f_g_h.txt', id='windows-invalid-chars'),
        pytest.param('  report.pdf. . ', 'report.pdf', id='trailing-dots-and-spaces'),
        pytest.param('.hidden', '.hidden', id='leading-dot-kept'),
        pytest.param('...', None, id='only-dots'),
        pytest.param(' ', None, id='only-whitespace'),
        pytest.param('CON', '_CON', id='windows-reserved-name'),
        pytest.param('nul.txt', '_nul.txt', id='windows-reserved-name-with-extension'),
        pytest.param('COM1 .tar.gz', '_COM1 .tar.gz', id='windows-reserved-name-with-space'),
        pytest.param('LPT\u00b9.txt', '_LPT\u00b9.txt', id='windows-reserved-name-with-superscript'),
        pytest.param('CONSOLE.txt', 'CONSOLE.txt', id='windows-reserved-name-as-prefix'),
    ],
)
def test_suggested_filename_sanitization(filename: str, expected: str | None) -> None:
    """Characters that are unsafe or invalid in file names are removed or replaced."""
    content_disposition = f"attachment; filename*=UTF-8''{quote(filename, safe='')}"
    assert get_suggested_filename(content_disposition=content_disposition, url='https://example.com/') == expected


@pytest.mark.parametrize(
    ('filename', 'expected'),
    [
        pytest.param('a' * 300 + '.pdf', 'a' * 251 + '.pdf', id='keeps-extension'),
        pytest.param('\u017e' * 200 + '.pdf', '\u017e' * 125 + '.pdf', id='multibyte-not-split'),
        pytest.param('a.' + 'b' * 300, 'a.' + 'b' * 253, id='long-extension'),
        pytest.param('a' * 254 + ' ' + 'b' * 5, 'a' * 254, id='trailing-space-after-cut'),
        pytest.param('a' * 254 + '.' + 'b' * 300, 'a' * 254, id='trailing-dot-after-cut'),
        pytest.param('.' + ' ' * 300 + 'b', None, id='nothing-left-after-cut'),
    ],
)
def test_suggested_filename_truncation(filename: str, expected: str | None) -> None:
    """Long names are shortened to 255 UTF-8 bytes, keep the extension when it fits, and end without a dot or space."""
    content_disposition = f"attachment; filename*=UTF-8''{quote(filename, safe='')}"
    result = get_suggested_filename(content_disposition=content_disposition, url='https://example.com/')
    assert result == expected
    assert result is None or len(result.encode()) <= 255
