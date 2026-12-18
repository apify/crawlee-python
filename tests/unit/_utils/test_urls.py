from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from pydantic import ValidationError

from crawlee._utils.urls import (
    convert_to_absolute_url,
    filter_url,
    is_url_absolute,
    to_absolute_url_iterator,
    validate_http_url,
)

if TYPE_CHECKING:
    from crawlee._types import EnqueueStrategy


def test_is_url_absolute() -> None:
    assert is_url_absolute('http://example.com/path') is True
    assert is_url_absolute('https://example.com/path') is True
    assert is_url_absolute('ftp://example.com/path') is True
    assert is_url_absolute('//example.com/path') is False
    assert is_url_absolute('/path/to/resource') is False
    assert is_url_absolute('relative/path/to/resource') is False
    assert is_url_absolute('example.com/path') is False


def test_convert_to_absolute_url() -> None:
    base_url = 'http://example.com'
    relative_url = '/path/to/resource'
    absolute_url = convert_to_absolute_url(base_url, relative_url)
    assert absolute_url == 'http://example.com/path/to/resource'

    base_url = 'http://example.com'
    relative_url = '//example.com/path/to/resource'
    absolute_url = convert_to_absolute_url(base_url, relative_url)
    assert absolute_url == 'http://example.com/path/to/resource'

    base_url = 'http://example.com/base/'
    relative_url = '../path/to/resource'
    absolute_url = convert_to_absolute_url(base_url, relative_url)
    assert absolute_url == 'http://example.com/path/to/resource'


@pytest.mark.parametrize(
    ('url', 'expected'),
    [
        pytest.param('https://example.com/page', ['https://example.com/page'], id='absolute'),
        pytest.param('/page', ['https://base.com/page'], id='relative'),
        pytest.param('mailto:test@test.com', [], id='mailto'),
        pytest.param('http://tel:+911234567890', [], id='port-out-of-range'),
        pytest.param('http://[::1', [], id='unclosed-ipv6-bracket'),
        pytest.param('http://xn--a.com/', [], id='invalid-idna-host'),
        pytest.param('http://[]@', [], id='empty-host-after-bracketed-userinfo'),
        pytest.param('//[]@', [], id='protocol-relative-empty-host-after-bracketed-userinfo'),
    ],
)
def test_to_absolute_url_iterator(url: str, expected: list[str]) -> None:
    """Relative URLs are resolved against the base URL, and URLs that cannot be used are skipped."""
    assert list(to_absolute_url_iterator('https://base.com/dir/', iter([url]))) == expected


def test_convert_to_absolute_url_rejects_unparsable_url() -> None:
    """A relative URL that cannot be parsed raises `ValueError`."""
    with pytest.raises(ValueError, match='Invalid URL'):
        convert_to_absolute_url('https://base.com/', '//[]@')


def test_validate_http_url() -> None:
    assert validate_http_url(None) is None

    valid_url = 'https://example.com'
    assert validate_http_url(valid_url) == valid_url


@pytest.mark.parametrize(
    'invalid_url',
    [
        pytest.param('htp://invalid-url', id='misspelled-scheme'),
        pytest.param('gopher://127.0.0.1:6379/_PING', id='gopher'),
        pytest.param('file:///etc/passwd', id='file'),
        pytest.param('dict://127.0.0.1:11211/stat', id='dict'),
        pytest.param('ftp://example.com/secret.txt', id='ftp'),
        pytest.param('javascript:alert(1)', id='javascript'),
        pytest.param('example.com/path', id='no-scheme'),
    ],
)
def test_validate_http_url_rejects_non_http_scheme(invalid_url: str) -> None:
    with pytest.raises(ValidationError):
        validate_http_url(invalid_url)


@pytest.mark.parametrize(
    ('strategy', 'origin', 'target', 'expected'),
    [
        # 'all' lets http(s) through across hosts, but rejects non-http(s) schemes
        pytest.param('all', 'https://example.com/', 'https://other.test/', True, id='all-other-host'),
        pytest.param('all', 'https://example.com/', 'gopher://internal:6379/_PING', False, id='all-gopher'),
        pytest.param('all', 'https://example.com/', 'mailto:foo@bar.com', False, id='all-mailto'),
        pytest.param('all', 'https://example.com/', 'javascript:alert(1)', False, id='all-javascript'),
        pytest.param('all', 'https://example.com/', 'ftp://example.com/', False, id='all-ftp'),
        # 'same-hostname' is exact host equality
        pytest.param(
            'same-hostname', 'https://example.com/a', 'https://example.com/b', True, id='same-hostname-same-host'
        ),
        pytest.param(
            'same-hostname', 'https://example.com/', 'https://www.example.com/', False, id='same-hostname-subdomain'
        ),
        pytest.param(
            'same-hostname', 'https://example.com/', 'https://other.test/', False, id='same-hostname-other-host'
        ),
        pytest.param(
            'same-hostname', 'https://example.com/', 'mailto:foo@example.com', False, id='same-hostname-mailto'
        ),
        # 'same-domain' allows subdomains under the same registrable domain
        pytest.param(
            'same-domain', 'https://example.com/', 'https://www.example.com/', True, id='same-domain-www-subdomain'
        ),
        pytest.param(
            'same-domain', 'https://example.com/', 'https://api.example.com/', True, id='same-domain-api-subdomain'
        ),
        pytest.param(
            'same-domain', 'https://example.com/', 'https://other.test/', False, id='same-domain-other-domain'
        ),
        pytest.param('same-domain', 'https://example.com/', 'ftp://www.example.com/', False, id='same-domain-ftp'),
        # 'same-origin' requires scheme + host + port match
        pytest.param('same-origin', 'https://example.com/', 'https://example.com/path', True, id='same-origin-match'),
        pytest.param(
            'same-origin', 'https://example.com/', 'http://example.com/', False, id='same-origin-other-scheme'
        ),
        pytest.param(
            'same-origin', 'https://example.com/', 'https://example.com:8443/', False, id='same-origin-other-port'
        ),
        # missing hostname rejects everything except 'all'
        pytest.param(
            'same-hostname', 'https://example.com/', 'not-a-url', False, id='same-hostname-target-without-host'
        ),
        pytest.param('same-domain', 'not-a-url', 'https://example.com/', False, id='same-domain-origin-without-host'),
    ],
)
def test_filter_url(strategy: EnqueueStrategy, origin: str, target: str, *, expected: bool) -> None:
    ok, reason = filter_url(target=target, strategy=strategy, origin=origin)
    assert ok is expected
    assert (reason is None) is expected


@pytest.mark.parametrize(
    ('origin', 'target', 'expected'),
    [
        pytest.param('https://www.example.co.uk/', 'https://shop.example.co.uk/', True, id='multi-label-suffix'),
        pytest.param('https://example.co.uk/', 'https://other.co.uk/', False, id='sibling-under-suffix'),
        pytest.param('http://127.0.0.1:8000/', 'http://127.0.0.1:8000/page', True, id='ip-same-origin'),
        pytest.param('http://127.0.0.1:8000/', 'https://127.0.0.1:8000/', True, id='ip-other-scheme'),
        pytest.param('http://127.0.0.1:8000/', 'http://127.0.0.1:9000/', False, id='ip-other-port'),
        pytest.param('http://127.0.0.1/', 'https://127.0.0.1/', False, id='ip-other-default-port'),
        pytest.param('http://127.0.0.1:8000/', 'http://10.0.0.1:8000/', False, id='ip-other-host'),
        pytest.param('http://localhost:3000/', 'http://localhost:3000/page', True, id='localhost-same-origin'),
        pytest.param('http://localhost:3000/', 'http://example.com/', False, id='localhost-other-host'),
        pytest.param('http://a.example.local/', 'http://b.other.local/', False, id='unknown-tld-other-domain'),
    ],
)
def test_filter_url_same_domain(origin: str, target: str, *, expected: bool) -> None:
    """`same-domain` compares registrable domains, or host and port for hosts without one."""
    ok, _ = filter_url(target=target, strategy='same-domain', origin=origin)
    assert ok is expected


@pytest.mark.parametrize(
    'strategy',
    [
        pytest.param('all', id='all'),
        pytest.param('same-hostname', id='same-hostname'),
        pytest.param('same-domain', id='same-domain'),
        pytest.param('same-origin', id='same-origin'),
    ],
)
@pytest.mark.parametrize(
    'target',
    [
        pytest.param('http://example.com:99999/', id='port-out-of-range'),
        pytest.param('http://[::1', id='unclosed-ipv6-bracket'),
        pytest.param('http://xn--a.com/', id='invalid-idna-host'),
        pytest.param('http://[]@', id='empty-host-after-bracketed-userinfo'),
    ],
)
def test_filter_url_rejects_unparsable_target(strategy: EnqueueStrategy, target: str) -> None:
    """A target URL that cannot be parsed is rejected with a reason under every strategy."""
    ok, reason = filter_url(target=target, strategy=strategy, origin='http://example.com/')
    assert ok is False
    assert reason is not None
    assert reason.startswith('cannot be parsed')
