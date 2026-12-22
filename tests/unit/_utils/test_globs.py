from __future__ import annotations

import fnmatch
import glob
import re
import sys
from typing import Any

import pytest

from crawlee._utils.globs import Glob, _translate, matches_url_pattern

# Single-segment lowercase names without `/` or a leading `.`, so the path-aware, case-insensitive `Glob` and plain
# `fnmatch` must agree on them.
CANDIDATES = ['a', 'b', 'c', 'd', 'e', 'z', '-', ']', '[', '!', '^', '&', '_', '\\', 'ab', 'a[b', '[!]', '[]']


def test_asterisk() -> None:
    glob = Glob('foo/*')
    assert glob.regexp.match('bar/') is None
    assert glob.regexp.match('foo/bar') is not None
    assert glob.regexp.match('foo/bar/baz') is None


def test_double_asteritsk() -> None:
    glob = Glob('foo/**')
    assert glob.regexp.match('bar/') is None
    assert glob.regexp.match('foo/bar') is not None
    assert glob.regexp.match('foo/bar/baz') is not None


@pytest.mark.parametrize(
    ('pattern', 'expected'),
    [
        pytest.param('[abc]', {'a', 'b', 'c'}, id='set'),
        pytest.param('[!abc]', set(CANDIDATES) - {'a', 'b', 'c', 'ab', 'a[b', '[!]', '[]'}, id='negated-set'),
        pytest.param('[a-c]', {'a', 'b', 'c'}, id='range'),
        pytest.param('[!a-c]', set(CANDIDATES) - {'a', 'b', 'c', 'ab', 'a[b', '[!]', '[]'}, id='negated-range'),
        pytest.param('[a-c-e]', {'a', 'b', 'c', '-', 'e'}, id='range-then-literal-hyphen'),
        pytest.param('[a--c]', {'c'}, id='empty-range-is-dropped'),
        pytest.param('[z-a]', set(), id='reversed-range-matches-nothing'),
        pytest.param(
            '[!z-a]', set(CANDIDATES) - {'ab', 'a[b', '[!]', '[]'}, id='negated-reversed-range-matches-any-char'
        ),
        pytest.param('[a-]', {'a', '-'}, id='trailing-hyphen-is-literal'),
        pytest.param('[-a]', {'a', '-'}, id='leading-hyphen-is-literal'),
        pytest.param('[]]', {']'}, id='leading-closing-bracket-is-literal'),
        pytest.param('[!]]', set(CANDIDATES) - {']', 'ab', 'a[b', '[!]', '[]'}, id='negated-leading-closing-bracket'),
        pytest.param('[', {'['}, id='unclosed-bracket-is-literal'),
        pytest.param('a[b', {'a[b'}, id='unclosed-bracket-inside-text-is-literal'),
        pytest.param('[!]', {'[!]'}, id='unclosed-negated-bracket-is-literal'),
        pytest.param('[]', {'[]'}, id='empty-brackets-are-literal'),
        pytest.param('[^a]', {'a', '^'}, id='caret-is-literal'),
        pytest.param('[[a]', {'a', '['}, id='opening-bracket-in-set'),
        pytest.param(
            '[a&&b]',
            {'a', 'b', '&'},
            id='set-operation-is-literal',
            # An unescaped `&&` matches the same names, but `re` warns that it may become a set operation.
            marks=pytest.mark.filterwarnings('error::FutureWarning'),
        ),
        pytest.param('[\\]', {'\\'}, id='backslash-is-literal'),
        pytest.param('[\\-a]', {'\\', ']', '^', '_', 'a'}, id='range-from-backslash'),
    ],
)
def test_character_class_matches_like_fnmatch(pattern: str, expected: set[str]) -> None:
    """A `[...]` character class in a glob matches the same names as in `fnmatch`."""
    regexp = Glob(pattern).regexp

    matched = {name for name in CANDIDATES if regexp.match(name) is not None}

    assert matched == expected
    assert matched == {name for name in CANDIDATES if fnmatch.fnmatchcase(name, pattern)}


@pytest.mark.skipif(sys.version_info < (3, 13), reason='`glob.translate` is available since Python 3.13.')
@pytest.mark.parametrize(
    'pattern',
    [
        pytest.param('*.html', id='leading-asterisk'),
        pytest.param('docs/**/intro', id='double-asterisk-segment'),
        pytest.param('docs/**/**/intro', id='repeated-double-asterisk'),
        pytest.param('docs/**', id='trailing-double-asterisk'),
        pytest.param('v[0-9]/?/[!.]*', id='character-classes-and-wildcards'),
    ],
)
@pytest.mark.parametrize(
    'kwargs',
    [
        pytest.param({}, id='defaults'),
        pytest.param({'recursive': True}, id='recursive'),
        pytest.param({'recursive': True, 'include_hidden': True}, id='recursive-include-hidden'),
        pytest.param({'include_hidden': True, 'seps': ('/', '\\')}, id='include-hidden-custom-seps'),
    ],
)
def test_translate_matches_stdlib(pattern: str, kwargs: dict[str, Any]) -> None:
    """The copied `_translate` builds the same regular expression as `glob.translate` from the standard library."""
    # Python 3.14 ends the expression with `\z`, an alias of `\Z`.
    expected = re.sub(r'\\z$', r'\\Z', glob.translate(pattern, **kwargs))  # ty: ignore[missing-attribute]

    assert _translate(pattern, **kwargs) == expected


@pytest.mark.parametrize(
    ('pattern', 'url', 'matches'),
    [
        pytest.param('https://crawlee.dev/docs/*', 'https://crawlee.dev/docs/intro', True, id='asterisk-one-segment'),
        pytest.param(
            'https://crawlee.dev/docs/*', 'https://crawlee.dev/docs/guides/proxy', False, id='asterisk-not-nested'
        ),
        pytest.param('https://crawlee.dev/docs/*', 'https://crawlee.dev/docs/', False, id='asterisk-not-empty'),
        pytest.param(
            'https://crawlee.dev/docs/**', 'https://crawlee.dev/docs/guides/proxy', True, id='double-asterisk-nested'
        ),
        pytest.param(
            'https://crawlee.dev/**/proxy', 'https://crawlee.dev/docs/guides/proxy', True, id='double-asterisk-middle'
        ),
        pytest.param(
            'https://crawlee.dev/**/proxy', 'https://crawlee.dev/proxy', True, id='double-asterisk-middle-zero-segments'
        ),
        pytest.param(
            'https://crawlee.dev/**/**/proxy',
            'https://crawlee.dev/docs/guides/proxy',
            True,
            id='repeated-double-asterisk',
        ),
        pytest.param(
            'https://crawlee.dev/docs/*.html', 'https://crawlee.dev/docs/intro.html', True, id='asterisk-with-suffix'
        ),
        pytest.param(
            'https://crawlee.dev/docs/*.html',
            'https://crawlee.dev/docs/.intro.html',
            False,
            id='asterisk-skips-dot-segment',
        ),
        pytest.param(
            'https://crawlee.dev/**',
            'https://crawlee.dev/.well-known/security.txt',
            False,
            id='double-asterisk-skips-dot-segment',
        ),
        pytest.param('https://crawlee.dev/docs/page?', 'https://crawlee.dev/docs/page1', True, id='question-mark'),
        pytest.param(
            'https://crawlee.dev/docs/page?', 'https://crawlee.dev/docs/page12', False, id='question-mark-one-char'
        ),
        pytest.param('https://crawlee.dev/docs/v[0-9]/*', 'https://crawlee.dev/docs/v3/intro', True, id='range'),
        pytest.param(
            'https://crawlee.dev/docs/v[0-9]/*', 'https://crawlee.dev/docs/vx/intro', False, id='range-no-match'
        ),
        pytest.param(
            'https://crawlee.dev/docs/page-[!0-9]', 'https://crawlee.dev/docs/page-a', True, id='negated-range'
        ),
        pytest.param(
            'https://crawlee.dev/docs/page-[!0-9]',
            'https://crawlee.dev/docs/page-1',
            False,
            id='negated-range-no-match',
        ),
        pytest.param(
            'https://crawlee.dev/search?q=*',
            'https://crawlee.dev/search?q=python',
            True,
            id='question-mark-matches-query-separator',
        ),
        pytest.param('http://crawlee.dev/**', 'https://crawlee.dev/docs', False, id='scheme-is-literal'),
    ],
)
def test_glob_matches_urls(pattern: str, url: str, *, matches: bool) -> None:
    """A `Glob` built from a URL pattern matches whole URLs segment by segment."""
    assert (Glob(pattern).regexp.match(url) is not None) is matches


@pytest.mark.parametrize(
    ('glob', 'url'),
    [
        pytest.param('**', 'https://example.com/a/b', id='only-globstar'),
        pytest.param('**/*.pdf', 'https://example.com/docs/report.pdf', id='leading-globstar-file-extension'),
        pytest.param('**/login', 'http://example.com/login', id='leading-globstar-last-segment'),
        pytest.param('**/docs/**', 'https://example.com/docs/a/intro', id='leading-and-trailing-globstar'),
        pytest.param('https://example.com/**', 'https://example.com/a//b', id='trailing-globstar-empty-segment'),
    ],
)
def test_globstar_matches_across_the_scheme_separator(glob: str, url: str) -> None:
    """A `**` matches any segments of a URL, including the empty one between the slashes of `https://`."""
    assert matches_url_pattern(Glob(glob), url)


@pytest.mark.parametrize(
    ('glob', 'url'),
    [
        pytest.param('**/*.pdf', 'https://example.com/docs/report.html', id='other-file-extension'),
        pytest.param('**/docs/**', 'https://example.com/blog/a', id='other-segment'),
        pytest.param('**/*', 'https://example.com/.well-known/x', id='dot-segment'),
    ],
)
def test_globstar_does_not_match_other_urls(glob: str, url: str) -> None:
    """A `**` still requires the rest of the glob to match and skips segments starting with a dot."""
    assert not matches_url_pattern(Glob(glob), url)


def test_backslash_is_not_a_separator() -> None:
    """Only `/` separates URL segments, so a backslash in a glob does not match `/` on any platform."""
    assert not matches_url_pattern(Glob('https://example.com/a\\b'), 'https://example.com/a/b')


@pytest.mark.parametrize(
    'url',
    [
        pytest.param('https://example.com/products/abc', id='same-casing'),
        pytest.param('https://example.com/Products/ABC', id='uppercase-path'),
        pytest.param('HTTPS://EXAMPLE.COM/PRODUCTS/ABC', id='uppercase-url'),
    ],
)
def test_glob_is_case_insensitive(url: str) -> None:
    """A glob matches a URL regardless of its casing."""
    assert matches_url_pattern(Glob('https://example.com/products/*'), url)


@pytest.mark.parametrize(
    ('pattern', 'expected'),
    [
        pytest.param(re.compile(r'/products/'), True, id='regex-in-the-middle'),
        pytest.param(re.compile(r'\d+$'), True, id='regex-at-the-end'),
        pytest.param(re.compile(r'^/products/'), False, id='regex-anchored-at-the-start'),
        pytest.param(re.compile(r'/Products/'), False, id='regex-is-case-sensitive'),
        pytest.param(Glob('/products/*'), False, id='glob-must-match-the-whole-url'),
        pytest.param(Glob('https://example.com/products'), False, id='glob-prefix-of-the-url'),
        pytest.param(Glob('https://example.com/products/*'), True, id='glob-matching-the-whole-url'),
    ],
)
def test_matches_url_pattern(pattern: re.Pattern[str] | Glob, *, expected: bool) -> None:
    """A regex may match anywhere in the URL, while a glob must match the whole URL."""
    assert matches_url_pattern(pattern, 'https://example.com/products/123') is expected
