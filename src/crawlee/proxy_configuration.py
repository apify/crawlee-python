from __future__ import annotations

import inspect
from dataclasses import dataclass, field, fields
from typing import TYPE_CHECKING, Protocol

from pydantic import AnyHttpUrl, TypeAdapter
from yarl import URL

from crawlee._utils.docs import docs_group
from crawlee._utils.urls import REDACTED_PROXY_PASSWORD, redact_proxy_url

if TYPE_CHECKING:
    from collections.abc import Awaitable

__all__ = ['NewUrlFunction', 'ProxyConfiguration', 'ProxyConfigurationInterface', 'ProxyInfo']


@dataclass
@docs_group('Other')
class ProxyInfo:
    """Provides information about a proxy connection that is used for requests.

    The persisted session state keeps only the fields of `ProxyInfo`, with `'**********'` in place of the password. A
    proxy configuration that returns a subclass restores the extra fields of the subclass in `new_proxy_info`. `repr`
    also shows `'**********'` in place of the password.
    """

    # `repr=False` keeps the password out of the `repr` that a dataclass subclass generates for itself.
    url: str = field(repr=False)
    """The URL of the proxy."""

    scheme: str
    """The scheme of the proxy."""

    hostname: str
    """The hostname of the proxy."""

    port: int
    """The proxy port."""

    username: str = ''
    """The username for the proxy."""

    password: str = field(default='', repr=False)
    """The password for the proxy."""

    ignore_tls_errors: bool = False
    """Whether the proxy intercepts HTTPS traffic, so that `BaseHttpClient.send_request` and the browser contexts of
    `PlaywrightBrowserController` ignore TLS certificate errors for the requests sent through it. `ProxyConfiguration`
    never sets it, so a subclass or another proxy configuration that knows its proxy intercepts HTTPS sets it in
    `new_proxy_info`."""

    @property
    def has_redacted_password(self) -> bool:
        """Whether `'**********'` stands in place of the password, as in a proxy restored from the persisted state."""
        return REDACTED_PROXY_PASSWORD in (self.password, URL(self.url).password)

    def __repr__(self) -> str:
        """Get a string representation with `'**********'` in place of the password."""
        values = [f'{item.name}={getattr(self, item.name)!r}' for item in fields(self) if item.repr]
        return f'{type(self).__name__}(url={redact_proxy_url(self.url)!r}, {", ".join(values)})'


@docs_group('Configuration')
class ProxyConfigurationInterface(Protocol):
    """The contract between a session pool and the source of the proxies of its sessions.

    `ProxyConfiguration` is the built-in implementation. Anything matching this contract can take its place, such as a
    client of a proxy provider.
    """

    async def new_proxy_info(self, proxy_info: ProxyInfo | None, /) -> ProxyInfo | None:
        """Get the proxy of a session that the pool creates or restores.

        Args:
            proxy_info: The proxy that the session already has, such as the saved proxy of a restored session, or `None`
                for a session without one. The persisted state doesn't store proxy passwords, so a restored proxy that
                had a password `has_redacted_password`.

        Returns:
            The proxy of the session, or `None` for no proxy. For a passed proxy, return it or an equivalent one that
            works in the current environment, so that the session keeps its IP address. If it `has_redacted_password`,
            put its password back into both `url` and `password`, or return another proxy, since the pool drops a
            restored session whose proxy still `has_redacted_password`.
        """


@docs_group('Configuration')
class ProxyConfiguration:
    """Configures connection to a proxy server with the provided options.

    Proxy servers are used to prevent target websites from blocking your crawlers based on IP address rate limits or
    blacklists. Setting proxy configuration in your crawlers automatically configures them to use the selected proxies
    for all connections. The request handler gets the proxy of the current request in `context.proxy_info`, with its URL
    and other attributes.

    To use your own proxies, pass their URLs in `proxy_urls`, and the configuration rotates them.
    """

    def __init__(
        self,
        *,
        proxy_urls: list[str | None] | None = None,
        new_url_function: NewUrlFunction | None = None,
    ) -> None:
        """Initialize a new instance.

        Exactly one of `proxy_urls` or `new_url_function` must be specified.

        Args:
            proxy_urls: A list of URLs of proxies that will be rotated in a round-robin fashion
            new_url_function: A function, sync or async, that returns a new proxy URL, or `None` to use no proxy. This
                provides full control over the proxy selection mechanism.
        """
        self._next_custom_url_index = 0

        # The next index into the URLs that match a restored proxy, by its scheme, host, port and username.
        self._next_matching_url_indexes = dict[tuple[str, str, int, str], int]()

        self._url_validator = TypeAdapter(AnyHttpUrl)

        # Unlike Crawlee JS, a configuration without proxies raises. JS accepts it only as a base for the Apify SDK
        # subclass, and a bare instance fails on its first proxy pick. A custom proxy source implements
        # `ProxyConfigurationInterface` instead.
        if sum(map(bool, (proxy_urls, new_url_function))) != 1:
            raise ValueError('Exactly one of `proxy_urls` and `new_url_function` must be specified (and non-empty).')

        self._proxy_urls = [self._create_url(url) for url in proxy_urls] if proxy_urls else []
        self._new_url_function = new_url_function

    def _create_url(self, url: str | None) -> URL | None:
        """Create URL from input string. None means that intentionally no proxy should be used."""
        if url is None:
            return None

        self._url_validator.validate_python(url)
        return URL(url)

    async def new_proxy_info(self, proxy_info: ProxyInfo | None = None) -> ProxyInfo | None:
        """Pick a `ProxyInfo` by the configured proxy rotation strategy, or return the passed one.

        Args:
            proxy_info: A previously created `ProxyInfo`, such as the one of a restored session. It's returned
                unchanged, unless it `has_redacted_password`. Such a proxy is replaced by a URL in `proxy_urls` with
                the same scheme, host, port and username, or by a new proxy when there's no such URL or with
                `new_url_function`. URLs that differ only in the password are used in turn. A subclass whose proxies
                depend on the environment returns an equivalent `ProxyInfo` that works in the current one.
        """
        if proxy_info is not None and not proxy_info.has_redacted_password:
            return proxy_info

        url = self._find_proxy_url(proxy_info) if proxy_info is not None else None
        if url is None:
            url = await self._pick_url()

        if url is None:
            return None

        if url.port is None:
            raise ValueError(f'Port is None for URL: {url}')

        if url.host is None:
            raise ValueError(f'Host is None for URL: {url}')

        return ProxyInfo(
            url=str(url),
            scheme=url.scheme,
            hostname=url.host,
            port=url.port,
            username=url.user or '',
            password=url.password or '',
        )

    async def new_url(self) -> str | None:
        """Return a proxy URL string based on the configured proxy rotation strategy."""
        proxy_info = await self.new_proxy_info()
        return proxy_info.url if proxy_info else None

    def _find_proxy_url(self, proxy_info: ProxyInfo) -> URL | None:
        """Find a URL in `proxy_urls` with the scheme, host, port and username of `proxy_info`.

        URLs that differ only in the password, such as sticky sessions of some providers, can't be told apart, so the
        restored proxies get them in turn and spread over them.
        """
        proxy_key = (proxy_info.scheme, proxy_info.hostname, proxy_info.port, proxy_info.username)
        matching_urls = [
            url
            for url in self._proxy_urls
            if url is not None and (url.scheme, url.host, url.port, url.user or '') == proxy_key
        ]
        if not matching_urls:
            return None

        index = self._next_matching_url_indexes.get(proxy_key, 0)
        self._next_matching_url_indexes[proxy_key] = index + 1
        return matching_urls[index % len(matching_urls)]

    async def _pick_url(self) -> URL | None:
        if self._new_url_function:
            try:
                result = self._new_url_function()
                if inspect.isawaitable(result):
                    result = await result

                return URL(str(result)) if result is not None else None
            except Exception as e:
                raise ValueError('The provided "new_url_function" did not return a valid URL') from e

        if not self._proxy_urls:
            raise RuntimeError('Invalid state')

        urls = self._proxy_urls
        url = urls[self._next_custom_url_index % len(urls)]
        self._next_custom_url_index += 1
        return url


@docs_group('Functions')
class NewUrlFunction(Protocol):
    """A function that `ProxyConfiguration` calls for a new proxy URL."""

    def __call__(self) -> str | Awaitable[str | None] | None:
        """Return a new proxy URL, or `None` to use no proxy. The function can be sync or async."""
