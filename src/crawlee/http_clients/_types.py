from __future__ import annotations

from typing import TYPE_CHECKING, Literal, Protocol

from crawlee._utils.context import ICollaborator
from crawlee._utils.docs import docs_group

if TYPE_CHECKING:
    from datetime import timedelta

    from crawlee._types import HttpHeaders, HttpMethod, HttpPayload
    from crawlee.http_clients._base import HttpResponse
    from crawlee.proxy_configuration import ProxyInfo
    from crawlee.sessions import SessionCookies
    from crawlee.sessions._types import ISession


@docs_group('HTTP clients')
class IHttpClient(ICollaborator, Protocol):
    """The contract between a crawler and the HTTP client it sends requests with.

    `BaseHttpClient` is the base class of the built-in clients and handles redirects and cookies for its subclasses.
    Anything matching this contract can take its place, such as a client of another HTTP library. An implementation is
    an async context manager, and a crawler refuses to run with a passed client that isn't entered.
    """

    async def send_request(
        self,
        url: str,
        *,
        method: HttpMethod = 'GET',
        headers: HttpHeaders | dict[str, str] | None = None,
        payload: HttpPayload | None = None,
        session: ISession | None = None,
        cookies: SessionCookies | None = None,
        proxy_info: ProxyInfo | None = None,
        timeout: timedelta | Literal['default'] | None = 'default',
        ignore_tls_errors: bool = False,
        follow_redirects: bool | None = None,
    ) -> HttpResponse:
        """Send an HTTP request and return the response without reading its body.

        The request follows redirects unless `follow_redirects` disables it, and `url` of the response is the final URL,
        which the crawler takes as the loaded URL. The request sends the cookies of `session`, or `cookies`, and stores
        the cookies the server sets in them. The call, or a read of the returned response, can be cancelled, for example
        when a timeout of the crawler runs out, so cancelling it must release the connection.

        Args:
            url: The URL to send the request to.
            method: The HTTP method to use.
            headers: The headers to include in the request.
            payload: The data to be sent as the request body.
            session: The session whose cookies are sent and stored, and whose proxy the request goes through.
            cookies: The cookies to send and store instead of the cookies of `session`.
            proxy_info: The proxy to send the request through instead of the proxy of `session`.
            timeout: Maximum time allowed to receive the response and read its body. With `'default'`, the default
                timeout of the client applies. With `None`, apply no timeout and let the caller bound the request by
                cancelling it.
            ignore_tls_errors: Whether to ignore TLS certificate errors. Ignore them also when the proxy of the request
                sets `ignore_tls_errors`.
            follow_redirects: Whether to follow redirects. Without following them, return the first response as it is.
                With `None`, the setting of the client applies.

        Returns:
            The HTTP response. The caller reads its body or calls `aclose` on it to release the connection.

        Raises:
            ProxyError: Raised if a proxy-related error occurs.
            TimeoutError: If the response does not arrive within `timeout`. Reading the body raises it as well.
        """
