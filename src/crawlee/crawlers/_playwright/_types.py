from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Literal, Protocol, TypedDict

from playwright.async_api import APIResponse

from crawlee import HttpHeaders
from crawlee._utils.docs import docs_group
from crawlee._utils.html import restore_html_body
from crawlee.http_clients import HttpResponse

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Mapping
    from datetime import timedelta
    from typing import NotRequired, Self, Unpack

    from playwright.async_api import Position, Response

    from crawlee import RequestTransformAction
    from crawlee._request import RequestOptions
    from crawlee._types import EnqueueLinksKwargs, JsonSerializable


@docs_group('Functions')
class BlockRequestsFunction(Protocol):
    """A function for blocking unwanted HTTP requests during page loads in PlaywrightCrawler.

    It simplifies the process of blocking specific HTTP requests during page navigation.
    The function allows blocking both default resource types (like images, fonts, stylesheets) and custom URL patterns.
    """

    async def __call__(
        self, *, url_patterns: list[str] | None = None, extra_url_patterns: list[str] | None = None
    ) -> None:
        """Call dunder method.

        Args:
            url_patterns: List of URL patterns to block. If None, uses default patterns.
            extra_url_patterns: Additional URL patterns to append to the main patterns list.
        """


@docs_group('Functions')
class EnqueueLinksByClickingElementsFunction(Protocol):
    """A function for enqueueing the URLs that a page navigates to when its elements are clicked.

    Some pages navigate from click handlers, so their links have no `href` attribute that `enqueue_links` could
    extract. This function clicks all the elements matching a selector, one by one. It enqueues the navigation requests
    of the page and of the opened popups, and the URLs passed to the History API. The method and the payload of a
    request are kept, and so are its headers unless it is a GET request. The page itself stays where it is.

    Requests other than GET are deduplicated by their method, URL, payload and some of the headers, because forms often
    share the URL and differ in the payload only. A form whose payload is different on each page, for example because of
    a CSRF token, is therefore enqueued from every page. To deduplicate such a form by its URL only, set
    `use_extended_unique_key` to `False` in `transform_request_function`.

    The navigation requests don't reach the server during the clicking, with the exception of popups that open after
    the page was considered idle. Such popups are not enqueued, and they are closed when the request ends. Navigations
    of iframes are not handled either: a form or a link that targets an iframe sends its request to the server, and the
    request is not enqueued.

    Pages of a crawler can share a browser context. While the elements are clicked, a popup that another page of the
    context opens can get an empty page, when it sends no `referer` or only the origin of the clicked page.

    The clicked elements are moved and restyled so that the mouse can reach them, and the click handlers can change
    the page too. Call this function as the last operation on the page.

    Clicking takes time, so use a selector that matches only the elements expected to navigate. The clicks count
    towards the request handler timeout, which `extend_timeout` can extend. In a headful browser only the elements of
    the focused tab can be clicked reliably, so limit the crawler to one page at a time there.
    """

    async def __call__(
        self,
        *,
        selector: str,
        click_options: ClickOptions | None = None,
        wait_for_page_idle: timedelta = ...,
        max_wait_for_page_idle: timedelta = ...,
        label: str | None = None,
        user_data: Mapping[str, JsonSerializable] | None = None,
        transform_request_function: Callable[[RequestOptions], RequestOptions | RequestTransformAction] | None = None,
        rq_id: str | None = None,
        rq_name: str | None = None,
        rq_alias: str | None = None,
        **kwargs: Unpack[EnqueueLinksKwargs],
    ) -> None:
        """Call dunder method.

        Args:
            selector: A CSS or XPath selector of the elements to click.
            click_options: Options for Playwright's `ElementHandle.click()` method. The `timeout` of a click defaults to
                2 seconds here, so that elements which can't be clicked don't use up the request handler timeout.
            wait_for_page_idle: How long the page has to be without a request, a navigation or a new popup after the
                last click. Defaults to 1 second. Increase it when the page navigates later than that.
            max_wait_for_page_idle: The maximum time to wait for the page to become idle. Defaults to 5 seconds.
            label: Label for the newly created `Request` objects, used for request routing.
            user_data: User data to be provided to the newly created `Request` objects.
            transform_request_function: A function that takes `RequestOptions` and returns either:
                - Modified `RequestOptions` to update the request configuration,
                - `'skip'` to exclude the request from being enqueued,
                - `'unchanged'` to use the original request options without modification.
            rq_id: ID of the `RequestQueue` to add the requests to. Only one of `rq_id`, `rq_name` or `rq_alias` can be
                provided.
            rq_name: Name of the `RequestQueue` to add the requests to. Only one of `rq_id`, `rq_name` or `rq_alias`
                can be provided.
            rq_alias: Alias of the `RequestQueue` to add the requests to. Only one of `rq_id`, `rq_name` or `rq_alias`
                can be provided.
            **kwargs: Options for filtering the requests. As with `enqueue_links`, the `strategy` defaults to
                `same-hostname`.
        """


class PlaywrightHttpResponse(HttpResponse):
    """Wrapper class for playwright `Response` and `APIResponse` objects to implement `HttpResponse`."""

    def __init__(
        self,
        *,
        url: str,
        http_version: str,
        status_code: int,
        headers: HttpHeaders,
        headers_set_cookie: list[str],
        content: bytes,
    ) -> None:
        self._url = url
        self._http_version = http_version
        self._status_code = status_code
        self._headers = headers
        self._headers_set_cookie = headers_set_cookie
        self._content = content

    @property
    def url(self) -> str:
        return self._url

    @property
    def http_version(self) -> str:
        return self._http_version

    @property
    def status_code(self) -> int:
        return self._status_code

    @property
    def headers(self) -> HttpHeaders:
        return self._headers

    @property
    def headers_set_cookie(self) -> list[str]:
        return self._headers_set_cookie

    async def read(self) -> bytes:
        return self._content

    async def read_stream(self) -> AsyncGenerator[bytes, None]:
        # Playwright does not support `streaming` responses.
        # This is a workaround to make it compatible with `HttpResponse`.
        yield self._content

    async def aclose(self) -> None:
        # The body is read when the instance is created, so there is no connection to release.
        return

    @classmethod
    async def from_playwright_response(
        cls, response: Response | APIResponse, protocol: str, *, forced_encoding: str | None = None
    ) -> Self:
        """Initialize a new instance from a Playwright response.

        Args:
            response: The response of a page navigation or of an API request.
            protocol: The HTTP protocol version, which isn't available in the Playwright response.
            forced_encoding: The Python codec the body is going to be decoded with, whatever encoding it declares.
        """
        headers = HttpHeaders(response.headers)
        # Unlike `headers`, the headers array lists every `Set-Cookie` header separately.
        headers_array = response.headers_array if isinstance(response, APIResponse) else await response.headers_array()
        headers_set_cookie = [header['value'] for header in headers_array if header['name'].lower() == 'set-cookie']
        status_code = response.status
        # Used http protocol version cannot be obtained from `Response` and has to be passed as additional argument.
        http_version = protocol
        _content = await response.body()
        # If not called then the body will stay in memory until the context closes.
        if isinstance(response, APIResponse):
            await response.dispose()
        # The browser of a persistent context is not known in older Playwright versions.
        elif (browser := response.frame.page.context.browser) is None or browser.browser_type.name == 'chromium':
            document_url, document_type, document_charset = await response.frame.evaluate(
                '() => [document.URL, document.contentType, document.characterSet]'
            )
            # The page may have already navigated elsewhere.
            is_same_document = document_url.partition('#')[0] == response.url.partition('#')[0]
            _content = await asyncio.to_thread(
                restore_html_body,
                _content,
                headers.get('content-type'),
                document_type=document_type if is_same_document else None,
                document_charset=document_charset if is_same_document else None,
                forced=forced_encoding,
            )

        return cls(
            url=response.url,
            http_version=http_version,
            status_code=status_code,
            headers=headers,
            headers_set_cookie=headers_set_cookie,
            content=_content,
        )


class GotoOptions(TypedDict):
    """Keyword arguments for Playwright's `Page.goto()` method."""

    wait_until: NotRequired[Literal['domcontentloaded', 'load', 'networkidle', 'commit']]
    """When to consider operation succeeded, defaults to 'load' event."""

    referer: NotRequired[str]
    """Referer header value."""


class ClickOptions(TypedDict):
    """Keyword arguments for Playwright's `ElementHandle.click()` method.

    The middle button and the `modifiers` argument are not supported. Such clicks open a link in a new tab that the
    browser doesn't report as a popup of the page, or download it, so the link would not be enqueued.
    """

    button: NotRequired[Literal['left', 'right']]
    """The mouse button to click with, defaults to 'left'."""

    click_count: NotRequired[int]
    """The number of clicks, defaults to 1."""

    delay: NotRequired[float]
    """Time between pressing and releasing the mouse button in milliseconds, defaults to 0."""

    force: NotRequired[bool]
    """Whether to skip the checks that the element can be clicked, defaults to `False`."""

    position: NotRequired[Position]
    """A point to click, relative to the top-left corner of the element. Defaults to the center of the element."""

    timeout: NotRequired[float]
    """Maximum time in milliseconds to wait until the element can be clicked."""
