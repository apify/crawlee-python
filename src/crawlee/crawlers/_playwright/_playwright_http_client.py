from __future__ import annotations

import contextvars
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import TYPE_CHECKING, Literal

from typing_extensions import override

from crawlee.crawlers._playwright._types import PlaywrightHttpResponse
from crawlee.http_clients import BaseHttpClient
from crawlee.sessions._cookies import PlaywrightCookieParam, SessionCookies

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from playwright.async_api import Page

    from crawlee._types import HttpHeaders, HttpMethod, HttpPayload
    from crawlee.http_clients import HttpResponse
    from crawlee.proxy_configuration import ProxyInfo
    from crawlee.sessions._types import ISession


_browser_page_context_var: contextvars.ContextVar[Page | None] = contextvars.ContextVar('browser_context', default=None)

# Set while `send_request` sends the cookies passed by the caller instead of the cookies of the browser context.
_caller_cookies_var: contextvars.ContextVar[bool] = contextvars.ContextVar('caller_cookies', default=False)


@asynccontextmanager
async def browser_page_context(page: Page) -> AsyncGenerator[None, None]:
    """Asynchronous context manager for setting the current Playwright page in the context variable."""
    token = _browser_page_context_var.set(page)
    try:
        yield
    finally:
        _browser_page_context_var.reset(token)


class PlaywrightHttpClient(BaseHttpClient):
    """HTTP client based on the Playwright library.

    This client uses the Playwright library to perform HTTP requests in crawlers (`BasicCrawler` subclasses)
    and to manage sessions, proxies, and error handling.

    See the `BaseHttpClient` class for more common information about HTTP clients.

    Note: This class is pre-designated for use in `PlaywrightCrawler` only
    """

    @override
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
    ) -> HttpResponse:
        # TODO: Use `session` to restore all the fingerprint headers according to the `BrowserContext`, after resolved
        # https://github.com/apify/crawlee-python/issues/1055

        page = _browser_page_context_var.get()
        token = _caller_cookies_var.set(cookies is not None)

        try:
            # The browser context holds the cookies of the session, added before the navigation, with the changes the
            # page made since. The browser stores the response cookies there too, and the crawler saves them to the
            # session after the navigation and around the request handler unless `save_response_cookies` is disabled.
            if page is not None and cookies is None:
                context_cookies = await page.context.cookies()
                cookies = SessionCookies()
                cookies.set_cookies_from_playwright_format(
                    [PlaywrightCookieParam(**cookie) for cookie in context_cookies]
                )

            return await super().send_request(
                url,
                method=method,
                headers=headers,
                payload=payload,
                session=session,
                cookies=cookies,
                # The proxy of the browser context is used, so the TLS setting of the passed one must not apply.
                proxy_info=None,
                timeout=timeout,
                ignore_tls_errors=ignore_tls_errors,
            )
        finally:
            _caller_cookies_var.reset(token)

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
    ) -> HttpResponse:
        # `proxy_info` are not used because `APIRequestContext` inherits the proxy from `BrowserContext`
        browser_context = _browser_page_context_var.get()

        if browser_context is None:
            raise RuntimeError('Unable to create an `APIRequestContext` outside the browser context')

        fetch_headers = dict(headers)
        if _caller_cookies_var.get():
            # Without a `Cookie` header, Playwright sends the cookies of the browser context.
            fetch_headers.setdefault('cookie', '')

        # Playwright applies its default timeout to `None`, and reads 0 as no timeout.
        fetch_timeout: float | None = None
        if isinstance(timeout, timedelta):
            fetch_timeout = timeout.total_seconds() * 1000
        elif timeout is None:
            fetch_timeout = 0

        # Proxies appropriate to the browser context are used
        response = await browser_context.request.fetch(
            url_or_request=url,
            method=method.lower(),
            headers=fetch_headers or None,
            data=payload,
            timeout=fetch_timeout,
            # Without the flag, the TLS setting of the browser context applies.
            ignore_https_errors=True if ignore_tls_errors else None,
            # Redirects are followed hop by hop by `send_request`.
            max_redirects=0,
        )

        return await PlaywrightHttpResponse.from_playwright_response(response, protocol='')

    async def cleanup(self) -> None:
        # The `browser_page_context` is responsible for resource cleanup
        return
