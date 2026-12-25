from __future__ import annotations

import re
from functools import lru_cache
from typing import TYPE_CHECKING, assert_never

from pydantic import AnyHttpUrl, AnyUrl, TypeAdapter
from yarl import URL

from crawlee._utils.public_suffix import public_suffix_list

if TYPE_CHECKING:
    from collections.abc import Iterator
    from logging import Logger

    from crawlee._types import EnqueueStrategy


_ALLOWED_SCHEMES: frozenset[str] = frozenset({'http', 'https'})
"""URL schemes Crawlee accepts for fetching and enqueuing."""

UNSUPPORTED_SCHEME_MESSAGE = 'unsupported URL scheme (only http and https are allowed).'
"""Reusable suffix for log messages explaining why a non-`http(s)` URL was rejected."""

REDACTED_PROXY_PASSWORD = '**********'
"""Stands in place of a proxy password in the persisted session state."""

_HTTP_URL_ADAPTER: TypeAdapter[AnyHttpUrl] = TypeAdapter(AnyHttpUrl)
"""Pydantic validator for HTTP and HTTPS URLs."""


def is_url_absolute(url: str) -> bool:
    """Check if a URL is absolute."""
    url_parsed = _to_url(url)

    # We don't use .absolute because in yarl.URL, it is always True for links that start with '//'
    return bool(url_parsed.scheme) and bool(url_parsed.raw_authority)


def convert_to_absolute_url(base_url: str, relative_url: str) -> str:
    """Convert a relative URL to an absolute URL using a base URL."""
    return str(_to_url(base_url).join(_to_url(relative_url)))


def resolve_url(base_url: str, url: str) -> str:
    """Resolve a URL against a base URL and normalize it the way browsers do.

    The scheme and host are lowercased, the default port and dot segments are removed, and characters that a URL can't
    contain, such as spaces and non-ASCII ones, are encoded.

    Args:
        base_url: The absolute URL that a relative `url` is resolved against.
        url: The relative or absolute URL.

    Raises:
        ValueError: If the URL cannot be parsed.
    """
    url = _replace_backslashes(url)
    if not is_url_absolute(url):
        # The base is normalized first, since its backslashes and dot segments change the directory to join with.
        # `encoded=True` keeps the characters as written, since yarl encodes more of them than browsers do.
        base = URL(str(AnyUrl(base_url)), encoded=True).with_fragment(None)
        relative_url = URL(url, encoded=True)
        if relative_url.raw_path:
            # yarl decodes the directories of a base path without a slash at the end, so `%2F` would become `/`.
            directory = base.raw_path.rpartition('/')[0]
            base = base.with_path(f'{directory}/', encoded=True)
        elif url.startswith('?'):
            # yarl keeps the query of the base for a lone `?`, which clears it in browsers.
            base = base.with_query(None)
        url = str(base.join(relative_url))
    return str(AnyUrl(url))


def to_absolute_url_iterator(base_url: str, urls: Iterator[str], logger: Logger | None = None) -> Iterator[str]:
    """Convert an iterator of URLs to normalized absolute URLs using a base URL."""
    for url in urls:
        try:
            converted_url = resolve_url(base_url, url)
            _parse_url(converted_url)
        except ValueError as error:
            # The URL cannot be parsed, for example because its port is out of range or its host is invalid.
            if logger:
                logger.debug('Could not parse URL "%s": %s. Skipping it.', url, error)
            continue

        # Skip the URL if conversion fails, probably due to an incorrect format, such as 'mailto:'.
        if not is_url_absolute(converted_url):
            if logger:
                logger.debug('Could not convert URL "%s" to absolute using base URL "%s". Skipping it.', url, base_url)
            continue
        yield converted_url


def validate_http_url(value: str | None) -> str | None:
    """Validate the given HTTP URL.

    Args:
        value: The URL to validate, or `None` to skip validation.

    Raises:
        pydantic.ValidationError: If the URL is malformed or its scheme is not `http`/`https`.
    """
    if value is not None:
        _HTTP_URL_ADAPTER.validate_python(value)

    return value


def filter_url(
    *,
    target: str | URL,
    strategy: EnqueueStrategy,
    origin: str | URL,
) -> tuple[bool, str | None]:
    """Check whether `target` is eligible to be enqueued under `strategy` relative to `origin`.

    Combines the checks every enqueue site needs: the URL must be parsable, it must use a supported
    scheme (`http` or `https`), and it must match `strategy` relative to `origin`. Callers that need to
    distinguish a scheme rejection from the other reasons (for different log levels or dedup)
    can compare the returned reason against `UNSUPPORTED_SCHEME_MESSAGE`. A URL that cannot be parsed
    is rejected with a reason that starts with `cannot be parsed`.

    Args:
        target: The URL being evaluated.
        strategy: The enqueue strategy to apply.
        origin: The reference URL the target is compared against.

    Returns:
        `(True, None)` if `target` is eligible. Otherwise `(False, reason)` where `reason` is
        a human-readable rejection message suitable for log output.
    """
    try:
        target_url = _parse_url(target)
    except ValueError as error:
        return False, f'cannot be parsed ({error})'

    if not _is_supported_url_scheme(target_url):
        return False, UNSUPPORTED_SCHEME_MESSAGE

    if not _matches_enqueue_strategy(strategy, target_url=target_url, origin_url=_to_url(origin)):
        return False, f'does not match enqueue strategy {strategy!r}'

    return True, None


def redact_proxy_url(url: str) -> str:
    """Put `'**********'` in place of the password of a proxy URL."""
    parsed_url = URL(url)
    return str(parsed_url.with_password(REDACTED_PROXY_PASSWORD)) if parsed_url.password else url


def _is_supported_url_scheme(url: str | URL) -> bool:
    """Return whether `url` uses a scheme Crawlee accepts (http or https)."""
    return _to_url(url).scheme in _ALLOWED_SCHEMES


def _matches_enqueue_strategy(
    strategy: EnqueueStrategy,
    *,
    target_url: URL,
    origin_url: URL,
) -> bool:
    """Check whether `target_url` matches `origin_url` under `strategy`. Scheme is not considered."""
    if strategy == 'all':
        return True

    if origin_url.host is None or target_url.host is None:
        return False

    if strategy == 'same-hostname':
        return target_url.host == origin_url.host

    if strategy == 'same-domain':
        origin_domain = _get_registrable_domain(origin_url.host)
        if origin_domain is None:
            # No registrable domain (e.g. an IP address), fall back to comparing host and port.
            return (target_url.host, target_url.port) == (origin_url.host, origin_url.port)
        return origin_domain == _get_registrable_domain(target_url.host)

    if strategy == 'same-origin':
        return (
            target_url.host == origin_url.host
            and target_url.scheme == origin_url.scheme
            and target_url.port == origin_url.port
        )

    assert_never(strategy)


def _replace_backslashes(url: str) -> str:
    """Replace the backslashes before the query and fragment with slashes, which is how browsers read them."""
    path = re.split(r'[?#]', url, maxsplit=1)[0]
    query_and_fragment = url[len(path) :]
    return path.replace('\\', '/') + query_and_fragment


def _to_url(value: str | URL) -> URL:
    """Parse `value` into a `URL`, raising `ValueError` if it cannot be parsed."""
    if isinstance(value, URL):
        return value
    try:
        return URL(value)
    # TODO: Drop the `IndexError` handling once yarl raises `ValueError` for malformed authorities such as `//[]@`.
    # https://github.com/aio-libs/yarl/issues/1822
    except IndexError as error:
        raise ValueError('Invalid URL') from error


def _parse_url(value: str | URL) -> URL:
    """Parse `value` and read its host, raising `ValueError` if either step fails.

    Decoding an IDNA host such as `xn--a.com` happens only when the host is read, and raises for an invalid one.
    """
    url = _to_url(value)
    _ = url.host
    return url


@lru_cache(maxsize=2048)
def _get_registrable_domain(host: str) -> str | None:
    """Return the registrable domain for `host`, cached to avoid re-running the PSL lookup."""
    return public_suffix_list.get_registrable_domain(host)
