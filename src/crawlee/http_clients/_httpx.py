from __future__ import annotations

import asyncio
import warnings
from datetime import timedelta
from functools import cached_property
from http.cookiejar import CookieJar, DefaultCookiePolicy
from logging import DEBUG, NOTSET, WARNING, getLogger
from typing import TYPE_CHECKING, Any, ClassVar, Literal

import httpx2
from typing_extensions import override

from crawlee._log_config import get_configured_log_level
from crawlee._types import HttpHeaders
from crawlee._utils.blocked import ROTATE_PROXY_ERRORS
from crawlee._utils.docs import docs_group
from crawlee._utils.http import drain_small_body
from crawlee.errors import ProxyError
from crawlee.fingerprint_suite import HeaderGenerator
from crawlee.http_clients import HttpClient, HttpResponse

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from crawlee._types import HttpMethod, HttpPayload
    from crawlee.proxy_configuration import ProxyInfo
    from crawlee.sessions import SessionCookies
    from crawlee.sessions._types import SessionInterface

logger = getLogger(__name__)


class _HttpxResponse(HttpResponse):
    """Adapter class for `httpx2.Response` to implement `HttpResponse`."""

    def __init__(self, response: httpx2.Response, *, deadline: float | None) -> None:
        self._response = response
        self._deadline = deadline
        self._streamed = False

    @property
    def url(self) -> str:
        return str(self._response.url)

    @property
    def http_version(self) -> str:
        return self._response.http_version

    @property
    def status_code(self) -> int:
        return self._response.status_code

    @cached_property
    def headers(self) -> HttpHeaders:
        return HttpHeaders(dict(self._response.headers))

    @property
    def headers_set_cookie(self) -> list[str]:
        return self._response.headers.get_list('set-cookie')

    async def read(self) -> bytes:
        if self._streamed:
            raise RuntimeError('Stream is already consumed.')
        try:
            async with asyncio.timeout_at(self._deadline):
                return await self._response.aread()
        except httpx2.TimeoutException as exc:
            raise TimeoutError from exc

    async def read_stream(self) -> AsyncIterator[bytes]:
        if self._streamed or self._response.is_stream_consumed:
            raise RuntimeError('Stream is already consumed.')
        self._streamed = True
        chunks = self._response.aiter_bytes()
        while True:
            try:
                async with asyncio.timeout_at(self._deadline):
                    chunk = await anext(chunks)
            except StopAsyncIteration:
                return
            except httpx2.TimeoutException as exc:
                raise TimeoutError from exc
            yield chunk

    async def aclose(self) -> None:
        try:
            await drain_small_body(self)
        finally:
            await self._response.aclose()


@docs_group('HTTP clients')
class HttpxHttpClient(HttpClient):
    """HTTP client based on the `HTTPX2` library.

    This client uses the `HTTPX2` library to perform HTTP requests in crawlers (`BasicCrawler` subclasses)
    and to manage sessions, proxies, and error handling.

    See the `HttpClient` class for more common information about HTTP clients.

    ### Usage

    ```python
    from crawlee.crawlers import HttpCrawler  # or any other HTTP client-based crawler
    from crawlee.http_clients import HttpxHttpClient

    http_client = HttpxHttpClient()
    crawler = HttpCrawler(http_client=http_client)

    async with http_client:
        await crawler.run(['https://crawlee.dev/'])
    ```
    """

    _httpx2_log_level: ClassVar[int | None] = None
    """The `httpx2` logger level the last client set, so a later client can tell it apart from a level the user set."""

    _DEFAULT_HEADER_GENERATOR = HeaderGenerator()

    def __init__(
        self,
        *,
        http1: bool = True,
        http2: bool = True,
        ignore_tls_errors: bool = False,
        header_generator: HeaderGenerator | None = _DEFAULT_HEADER_GENERATOR,
        follow_redirects: bool = True,
        **async_client_kwargs: Any,
    ) -> None:
        """Initialize a new instance.

        Args:
            http1: Whether to enable HTTP/1.1 support.
            http2: Whether to enable HTTP/2 support.
            ignore_tls_errors: Whether to ignore TLS certificate errors for every request.
            header_generator: Header generator instance to use for generating browser-like headers.
            follow_redirects: Whether to follow HTTP redirects.
            async_client_kwargs: Additional keyword arguments for `httpx2.AsyncClient`. Some of them are ignored with a
                warning. The `mounts` and `transport` arguments would bypass the proxy of a `ProxyInfo`. Cookies are
                kept in sessions, so `cookies` is ignored. The `auth` and `params` arguments would reach every request
                of a redirect chain, so pass credentials in the `Authorization` header and the query in the URL instead.
                Redirects are followed by `send_request`, so `max_redirects` is ignored. Use `ignore_tls_errors`
                instead of `verify`. The `proxy` argument covers only the requests made without a `ProxyInfo`, a
                `ProxyConfiguration` takes precedence over it. The `limits` argument applies per proxy and TLS setting,
                because each combination gets a connection pool of its own.
        """
        super().__init__(
            follow_redirects=follow_redirects,
            headers=async_client_kwargs.pop('headers', None),
        )

        # `httpx2` logs one INFO line per request, which is too noisy for the default log level. Silence it down to
        # WARNING unless the user has explicitly opted into DEBUG, or has set a level on the `httpx2` logger already.
        httpx_logger = getLogger('httpx2')
        if httpx_logger.level in (NOTSET, HttpxHttpClient._httpx2_log_level):
            level = DEBUG if get_configured_log_level() <= DEBUG else WARNING
            httpx_logger.setLevel(level)
            HttpxHttpClient._httpx2_log_level = level

        self._http1 = http1
        self._http2 = http2

        # `httpx2.AsyncClient` turns a `proxy` into a mount of its own, so it is handed to the transport instead. It
        # covers the requests that carry no `ProxyInfo` of their own.
        self._proxy = async_client_kwargs.pop('proxy', None)

        for ignored_kwarg in ('mounts', 'transport', 'cookies', 'auth', 'params', 'max_redirects'):
            if async_client_kwargs.pop(ignored_kwarg, None) is not None:
                warnings.warn(
                    f'The `{ignored_kwarg}` argument of `HttpxHttpClient` is ignored.',
                    UserWarning,
                    stacklevel=2,
                )

        if async_client_kwargs.pop('verify', None) is not None:
            warnings.warn(
                'The `verify` argument of `HttpxHttpClient` is ignored. Use `ignore_tls_errors` instead.',
                UserWarning,
                stacklevel=2,
            )

        self._async_client_kwargs = async_client_kwargs
        self._header_generator = header_generator
        self._ignore_tls_errors = ignore_tls_errors

        self._ssl_context = httpx2.create_ssl_context()
        self._unverified_ssl_context = httpx2.create_ssl_context(verify=False)

        # The certificates are verified per transport, so the clients are kept per proxy URL and TLS setting.
        self._clients = dict[tuple[str | None, bool], httpx2.AsyncClient]()

    @override
    async def send_request(
        self,
        url: str,
        *,
        method: HttpMethod = 'GET',
        headers: HttpHeaders | dict[str, str] | None = None,
        payload: HttpPayload | None = None,
        session: SessionInterface | None = None,
        cookies: SessionCookies | None = None,
        proxy_info: ProxyInfo | None = None,
        timeout: timedelta | Literal['default'] | None = 'default',
        ignore_tls_errors: bool = False,
    ) -> HttpResponse:
        # The headers are generated once per call, so that every request of a redirect chain carries the same browser
        # profile.
        if not isinstance(headers, HttpHeaders):
            headers = HttpHeaders(headers or {})

        return await super().send_request(
            url,
            method=method,
            headers=self._combine_headers(headers),
            payload=payload,
            session=session,
            cookies=cookies,
            proxy_info=proxy_info,
            timeout=timeout,
            ignore_tls_errors=ignore_tls_errors,
        )

    @override
    async def _fetch(
        self,
        url: str,
        *,
        method: HttpMethod,
        headers: HttpHeaders,
        payload: HttpPayload | None,
        proxy_info: ProxyInfo | None,
        timeout: timedelta | Literal['default'] | None,
        ignore_tls_errors: bool,
    ) -> _HttpxResponse:
        client = self._get_client(
            proxy_info.url if proxy_info else None,
            ignore_tls_errors=ignore_tls_errors or self._ignore_tls_errors,
        )

        # With `'default'`, the request gets the default timeout of the client.
        deadline = None
        timeout_kwargs: dict[str, Any] = {}
        if isinstance(timeout, timedelta):
            deadline = asyncio.get_running_loop().time() + timeout.total_seconds()
            timeout_kwargs['timeout'] = httpx2.Timeout(timeout.total_seconds())
        elif timeout is None:
            timeout_kwargs['timeout'] = httpx2.Timeout(None)

        http_request = client.build_request(
            url=url,
            method=method,
            headers=dict(headers) or None,
            content=payload,
            **timeout_kwargs,
        )

        try:
            response = await client.send(http_request, stream=True)
        except httpx2.TimeoutException as exc:
            raise TimeoutError from exc
        except httpx2.TransportError as exc:
            if self._is_proxy_error(exc):
                raise ProxyError(str(exc)) from exc
            raise

        return _HttpxResponse(response, deadline=deadline)

    def _get_client(self, proxy_url: str | None, *, ignore_tls_errors: bool) -> httpx2.AsyncClient:
        """Retrieve or create an HTTP client for the given proxy URL and TLS setting.

        If such a client does not exist, create and store a new one.
        """
        key = (proxy_url, ignore_tls_errors)
        if key not in self._clients:
            ssl_context = self._unverified_ssl_context if ignore_tls_errors else self._ssl_context

            # A client built with `proxy=` mounts its own transport and never calls the one given to `transport=`,
            # so the proxy goes on the transport.
            transport = self._create_transport(
                http1=self._http1,
                http2=self._http2,
                verify=ssl_context,
                proxy=proxy_url or self._proxy,
                # Above the `httpx2` default of 20 kept-alive connections every request pays a TCP and TLS handshake.
                limits=self._async_client_kwargs.get(
                    'limits',
                    httpx2.Limits(max_connections=1000, max_keepalive_connections=200),
                ),
            )

            # Prepare a default kwargs for the new client.
            kwargs: dict[str, Any] = {
                'http1': self._http1,
                'http2': self._http2,
            }

            # Update the default kwargs with any additional user-provided kwargs.
            kwargs.update(self._async_client_kwargs)

            kwargs.update(
                {
                    'transport': transport,
                    'verify': ssl_context,
                    # Redirects are followed hop by hop by `send_request`, which also handles the cookies.
                    'follow_redirects': False,
                    # With both cookie protocols off, the jar of the client never stores a cookie.
                    'cookies': CookieJar(policy=DefaultCookiePolicy(netscape=False, rfc2965=False)),
                }
            )

            self._clients[key] = self._create_client(**kwargs)

        return self._clients[key]

    def _create_transport(self, **kwargs: Any) -> httpx2.AsyncHTTPTransport:
        """Create the `httpx2.AsyncHTTPTransport` from the prepared keyword arguments.

        A subclass can override it to change the arguments, for example to pass its own CA in `verify`. For a request
        that ignores TLS errors, `verify` is an `SSLContext` with `verify_mode` set to `ssl.CERT_NONE`. Keep that one,
        or TLS errors are no longer ignored.
        """
        return httpx2.AsyncHTTPTransport(**kwargs)

    def _create_client(self, **kwargs: Any) -> httpx2.AsyncClient:
        """Create the `httpx2.AsyncClient` from the prepared keyword arguments.

        A subclass can override it to change the arguments.
        """
        return httpx2.AsyncClient(**kwargs)

    def _combine_headers(self, explicit_headers: HttpHeaders) -> HttpHeaders:
        """Merge generated headers with the headers of the client and explicit headers for an HTTP request.

        The generated headers come from a single browser profile, so that the set stays consistent. The headers of the
        client win over the generated ones, and explicit headers win over both.
        """
        if self._header_generator:
            generated_headers = self._header_generator.get_specific_headers(
                header_names={'Accept', 'Accept-Language', 'User-Agent'},
            )
        else:
            generated_headers = HttpHeaders()

        return generated_headers | self._headers | explicit_headers

    @staticmethod
    def _is_proxy_error(error: httpx2.TransportError) -> bool:
        """Determine whether the given error is related to a proxy issue.

        Check if the error is an instance of `httpx2.ProxyError` or if its message contains known proxy-related
        error keywords.
        """
        if isinstance(error, httpx2.ProxyError):
            return True

        if any(needle in str(error) for needle in ROTATE_PROXY_ERRORS):  # noqa: SIM103
            return True

        return False

    async def cleanup(self) -> None:
        for client in self._clients.values():
            await client.aclose()
        self._clients.clear()
