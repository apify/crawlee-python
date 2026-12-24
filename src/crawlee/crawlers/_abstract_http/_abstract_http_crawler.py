from __future__ import annotations

import asyncio
from abc import ABC
from datetime import timedelta
from typing import TYPE_CHECKING, Generic, NotRequired

from more_itertools import partition
from pydantic import ValidationError
from typing_extensions import TypeVar, override

from crawlee._request import CrawlingRequest, Request, RequestOptions, RequestState
from crawlee._utils.docs import docs_group
from crawlee._utils.html import get_declared_html_encoding, resolve_encoding_option
from crawlee._utils.log import request_log_extra
from crawlee._utils.time import SharedTimeout
from crawlee._utils.urls import convert_to_absolute_url, is_url_absolute, to_absolute_url_iterator
from crawlee.crawlers._basic import BasicCrawler, BasicCrawlerOptions, ContextPipeline
from crawlee.errors import RequestThrottledError, SessionError
from crawlee.sessions import SessionCookies
from crawlee.statistics import StatisticsState

from ._http_crawling_context import HttpCrawlingContext, ParsedHttpCrawlingContext, TParseResult, TSelectResult

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Iterator, Mapping
    from typing import Unpack

    from crawlee import RequestTransformAction
    from crawlee._types import BasicCrawlingContext, EnqueueLinksKwargs, ExtractLinksFunction, JsonSerializable
    from crawlee.http_clients import HttpResponse

    from ._abstract_http_parser import AbstractHttpParser

TCrawlingContext = TypeVar('TCrawlingContext', bound=HttpCrawlingContext)
TStatisticsState = TypeVar('TStatisticsState', bound=StatisticsState, default=StatisticsState)


class HttpCrawlerOptions(
    BasicCrawlerOptions[TCrawlingContext, TStatisticsState],
    Generic[TCrawlingContext, TStatisticsState],
):
    """Arguments for the `AbstractHttpCrawler` constructor.

    It is intended for typing forwarded `__init__` arguments in the subclasses.
    """

    navigation_timeout: NotRequired[timedelta | None]
    """Timeout for the HTTP request."""

    save_response_cookies: NotRequired[bool]
    """Whether to save the cookies set by the responses to the session. The session cookies are sent either way. The
    option doesn't apply to `context.send_request`.
    """

    suggest_response_encoding: NotRequired[str | None]
    """Encoding of the pages that declare none, neither in the `Content-Type` header nor in the page itself. Accepts
    the encoding labels that browsers know and the names of Python text encodings.
    """

    force_response_encoding: NotRequired[str | None]
    """Encoding of all pages, used even if a page declares a different one. Accepts the same names as
    `suggest_response_encoding`, and takes precedence over it.
    """


@docs_group('Crawlers')
class AbstractHttpCrawler(
    BasicCrawler[TCrawlingContext, TStatisticsState],
    ABC,
    Generic[TCrawlingContext, TParseResult, TSelectResult, TStatisticsState],
):
    """A web crawler for performing HTTP requests.

    The `AbstractHttpCrawler` builds on top of the `BasicCrawler`, inheriting all its features. Additionally,
    it implements HTTP communication using HTTP clients. The class allows integration with any HTTP client,
    such as a subclass of `BaseHttpClient`, provided as an input parameter to the constructor.

    `AbstractHttpCrawler` is a generic class intended to be used with a specific parser for parsing HTTP responses
    and the expected type of `TCrawlingContext` available to the user function. Examples of specific versions include
    `BeautifulSoupCrawler`, `ParselCrawler`, and `HttpCrawler`.

    HTTP client-based crawlers are ideal for websites that do not require JavaScript execution. For websites that
    require client-side JavaScript execution, consider using a browser-based crawler like the `PlaywrightCrawler`.
    """

    def __init__(
        self,
        *,
        parser: AbstractHttpParser[TParseResult, TSelectResult],
        navigation_timeout: timedelta | None = None,
        save_response_cookies: bool = True,
        suggest_response_encoding: str | None = None,
        force_response_encoding: str | None = None,
        **kwargs: Unpack[BasicCrawlerOptions[TCrawlingContext, TStatisticsState]],
    ) -> None:
        self._parser = parser
        self._navigation_timeout = navigation_timeout or timedelta(minutes=1)
        self._save_response_cookies = save_response_cookies
        self._suggested_encoding = resolve_encoding_option(suggest_response_encoding)
        self._forced_encoding = resolve_encoding_option(force_response_encoding)
        self._pre_navigation_hooks: list[Callable[[BasicCrawlingContext], Awaitable[None]]] = []
        self._post_navigation_hooks: list[Callable[[HttpCrawlingContext], Awaitable[None]]] = []
        self._shared_navigation_timeouts: dict[int, SharedTimeout] = {}

        if '_context_pipeline' not in kwargs:
            raise ValueError(
                'Please pass in a `_context_pipeline`. You should use the '
                'AbstractHttpCrawler._create_static_content_crawler_pipeline() method to initialize it.'
            )

        super().__init__(**kwargs)

        if self._suggested_encoding and self._forced_encoding:
            self._logger.warning(
                'Both `suggest_response_encoding` and `force_response_encoding` are set. Using the forced encoding %s.',
                self._forced_encoding,
            )

    @classmethod
    def create_parsed_http_crawler_class(
        cls,
        static_parser: AbstractHttpParser[TParseResult, TSelectResult],
    ) -> type[AbstractHttpCrawler[ParsedHttpCrawlingContext[TParseResult], TParseResult, TSelectResult]]:
        """Create a specific version of `AbstractHttpCrawler` class.

        This is a convenience factory method for creating a specific `AbstractHttpCrawler` subclass.
        While `AbstractHttpCrawler` allows its two generic parameters to be independent,
        this method simplifies cases where `TParseResult` is used for both generic parameters.
        """

        class _ParsedHttpCrawler(AbstractHttpCrawler):
            def __init__(
                self,
                parser: AbstractHttpParser[TParseResult, TSelectResult] = static_parser,  # ty: ignore[invalid-parameter-default]
                **kwargs: Unpack[HttpCrawlerOptions[ParsedHttpCrawlingContext[TParseResult]]],
            ) -> None:
                kwargs['_context_pipeline'] = self._create_static_content_crawler_pipeline()
                super().__init__(
                    parser=parser,
                    **kwargs,
                )

        return _ParsedHttpCrawler

    def _create_static_content_crawler_pipeline(self) -> ContextPipeline[ParsedHttpCrawlingContext[TParseResult]]:
        """Create static content crawler context pipeline with expected pipeline steps."""
        return (
            ContextPipeline()
            .compose(self._manage_shared_navigation_timeout)
            .compose(self._execute_pre_navigation_hooks)
            .compose(self._make_http_request)
            .compose(self._execute_post_navigation_hooks)
            .compose(self._handle_status_code_response)
            .compose(self._read_http_response)
            .compose(self._parse_http_response)
            .compose(self._handle_blocked_request_by_content)
        )

    async def _manage_shared_navigation_timeout(
        self, context: BasicCrawlingContext
    ) -> AsyncGenerator[BasicCrawlingContext, None]:
        """Initialize and clean up the shared navigation timeout for the current request."""
        request_id = id(context.request)
        self._shared_navigation_timeouts[request_id] = SharedTimeout(self._navigation_timeout)

        try:
            yield context
        finally:
            self._shared_navigation_timeouts.pop(request_id, None)

    @override
    def _get_max_processing_time(self) -> timedelta:
        # The navigation phase runs before the request handler, under its own timeout.
        return self._navigation_timeout + super()._get_max_processing_time()

    async def _execute_pre_navigation_hooks(
        self, context: BasicCrawlingContext
    ) -> AsyncGenerator[BasicCrawlingContext, None]:
        request_id = id(context.request)

        for hook in self._pre_navigation_hooks:
            async with self._shared_navigation_timeouts[request_id]:
                await hook(context)

        yield context

    async def _execute_post_navigation_hooks(
        self, context: HttpCrawlingContext
    ) -> AsyncGenerator[HttpCrawlingContext, None]:
        request_id = id(context.request)

        for hook in self._post_navigation_hooks:
            async with self._shared_navigation_timeouts[request_id]:
                await hook(context)

        yield context

    async def _parse_http_response(
        self, context: HttpCrawlingContext
    ) -> AsyncGenerator[ParsedHttpCrawlingContext[TParseResult], None]:
        """Parse HTTP response and create context enhanced by the parsing result and enqueue links function.

        Args:
            context: The current crawling context, that includes HTTP response.

        Yields:
            The original crawling context enhanced by the parsing result and enqueue links function.
        """
        encoding = await self._get_configured_encoding(context.http_response)
        if encoding is None:
            parsed_content = await self._parser.parse(context.http_response)
        else:
            parsed_content = await self._parser.parse_with_encoding(context.http_response, encoding)

        extract_links = self._create_extract_links_function(context, parsed_content)
        yield ParsedHttpCrawlingContext.from_http_crawling_context(
            context=context,
            parsed_content=parsed_content,
            enqueue_links=self._create_enqueue_links_function(context, extract_links),
            extract_links=extract_links,
        )

    async def _get_configured_encoding(self, response: HttpResponse) -> str | None:
        """Get the encoding set by the crawler options, or `None` if they don't apply to the response."""
        if self._forced_encoding or not self._suggested_encoding:
            return self._forced_encoding

        declared_encoding = get_declared_html_encoding(await response.read(), response.headers.get('content-type'))
        return None if declared_encoding else self._suggested_encoding

    def _create_extract_links_function(
        self, context: HttpCrawlingContext, parsed_content: TParseResult
    ) -> ExtractLinksFunction:
        """Create a callback function for extracting links from parsed content.

        Args:
            context: The current crawling context.
            parsed_content: The parsed http response.

        Returns:
            Awaitable that is used for extracting links from parsed content.
        """

        async def extract_links(
            *,
            selector: str = 'a',
            attribute: str = 'href',
            label: str | None = None,
            user_data: Mapping[str, JsonSerializable] | None = None,
            transform_request_function: Callable[[RequestOptions], RequestOptions | RequestTransformAction]
            | None = None,
            **kwargs: Unpack[EnqueueLinksKwargs],
        ) -> list[Request]:
            requests = list[Request]()

            base_user_data = user_data or {}

            robots_txt_file = await self._get_robots_txt_file_for_url(context.request.url)

            kwargs.setdefault('strategy', 'same-hostname')
            strategy = kwargs.get('strategy', 'same-hostname')
            limit = kwargs.get('limit')

            links_iterator: Iterator[str] = iter(
                self._parser.find_links(parsed_content, selector=selector, attribute=attribute)
            )

            # A relative `<base href>` is resolved against the page URL, and one that does not resolve to an absolute
            # URL (malformed, `mailto:`, ...) is ignored.
            base_url = context.request.loaded_url or context.request.url
            extracted_base_urls = list(self._parser.find_links(parsed_content, 'base[href]', attribute='href'))
            if extracted_base_urls:
                try:
                    resolved_base_url = convert_to_absolute_url(base_url, extracted_base_urls[0])
                except ValueError:
                    resolved_base_url = ''
                if is_url_absolute(resolved_base_url):
                    base_url = resolved_base_url
                else:
                    context.log.debug('Ignoring invalid base URL "%s", using the page URL.', extracted_base_urls[0])
            links_iterator = to_absolute_url_iterator(base_url, links_iterator, logger=context.log)

            if robots_txt_file:
                skipped, links_iterator = partition(robots_txt_file.is_allowed, links_iterator)
            else:
                skipped = iter([])

            for url in self._enqueue_links_filter_iterator(links_iterator, context.request.url, **kwargs):
                if limit is not None and len(requests) >= limit:
                    break

                request_options = RequestOptions(
                    url=url, user_data={**base_user_data}, label=label, enqueue_strategy=strategy
                )

                if transform_request_function:
                    transform_request_options = transform_request_function(request_options)
                    if transform_request_options == 'skip':
                        continue
                    if transform_request_options != 'unchanged':
                        request_options = transform_request_options

                try:
                    request = CrawlingRequest.from_url(**request_options)
                except ValidationError as exc:
                    context.log.debug(
                        (
                            'Skipping URL "%s" due to invalid format: %s. This may be caused by a malformed '
                            'URL or unsupported URL scheme. Please ensure the URL is correct and retry.'
                        ),
                        url,
                        exc,
                    )
                    continue

                requests.append(request)

            skipped_requests = list[Request]()

            for url in skipped:
                try:
                    skipped_request = Request.from_url(
                        url=url, user_data={**base_user_data}, label=label, enqueue_strategy=strategy
                    )
                except ValidationError as exc:
                    context.log.debug('Skipping URL "%s" disallowed by robots.txt due to invalid format: %s.', url, exc)
                    continue

                skipped_requests.append(skipped_request)

            skipped_tasks = [
                asyncio.create_task(self._handle_skipped_request(request, 'robots_txt')) for request in skipped_requests
            ]
            await asyncio.gather(*skipped_tasks)

            return requests

        return extract_links

    async def _make_http_request(self, context: BasicCrawlingContext) -> AsyncGenerator[HttpCrawlingContext, None]:
        """Make http request and create context enhanced by HTTP response.

        Args:
            context: The current crawling context.

        Yields:
            The original crawling context enhanced by HTTP response.
        """
        # Without saving, the session cookies are still sent, but the response cookies go to a copy.
        cookies = None
        if not self._save_response_cookies:
            cookies = SessionCookies(context.session.cookies)

        async with self._shared_navigation_timeouts[id(context.request)]:
            response = await self._http_client.send_request(
                context.request.url,
                method=context.request.method,
                headers=context.request.headers,
                payload=context.request.payload,
                session=context.session,
                cookies=cookies,
                proxy_info=context.proxy_info,
                # The crawler's timeouts, which `extend_timeout` can extend, bound the request and reading its body.
                timeout=None,
            )

        try:
            self._statistics.register_status_code(response.status_code)
            context.request.loaded_url = response.url
            context.request.state = RequestState.AFTER_NAV
            yield HttpCrawlingContext.from_basic_crawling_context(
                context=context,
                http_response=response,
                suggested_encoding=self._suggested_encoding,
                forced_encoding=self._forced_encoding,
            )
        finally:
            await response.aclose()

    async def _read_http_response(self, context: HttpCrawlingContext) -> AsyncGenerator[HttpCrawlingContext, None]:
        """Read the body of the HTTP response within the navigation timeout."""
        async with self._shared_navigation_timeouts[id(context.request)]:
            await context.http_response.read()

        yield context

    async def _handle_status_code_response(
        self, context: HttpCrawlingContext
    ) -> AsyncGenerator[HttpCrawlingContext, None]:
        """Record rate limiting and validate the HTTP status code, raising appropriate exceptions if needed.

        Args:
            context: The current crawling context containing the HTTP response.

        Raises:
            RequestThrottledError: If the response is a 429 from a domain the crawler's request manager paces.
            SessionError: If the status code indicates the session is blocked.
            HttpStatusCodeError: If the status code represents a server error or is explicitly configured as an error.
            HttpClientStatusCodeError: If the status code represents a client error.

        Yields:
            The original crawling context if no errors are detected.
        """
        status_code = context.http_response.status_code
        context.log.debug(
            'Received a response', extra={**request_log_extra(context.request), 'status_code': status_code}
        )
        if self._record_rate_limit_status_code(
            status_code,
            request_url=context.request.url,
            retry_after_header=context.http_response.headers.get('retry-after'),
        ):
            error = RequestThrottledError(f'{context.request.url} responded with 429.')
            error._reported = True  # noqa: SLF001
            raise error
        if self._retry_on_blocked:
            self._raise_for_session_blocked_status_code(status_code)
        self._raise_for_error_status_code(status_code)
        yield context

    async def _handle_blocked_request_by_content(
        self, context: ParsedHttpCrawlingContext[TParseResult]
    ) -> AsyncGenerator[ParsedHttpCrawlingContext[TParseResult], None]:
        """Try to detect if the request is blocked based on the parsed response content.

        Args:
            context: The current crawling context.

        Raises:
            SessionError: If the request is considered blocked.

        Yields:
            The original crawling context if no blocking is detected.
        """
        if self._retry_on_blocked and (blocked_info := self._parser.is_blocked(context.parsed_content)):
            raise SessionError(blocked_info.reason)
        yield context

    def pre_navigation_hook(self, hook: Callable[[BasicCrawlingContext], Awaitable[None]]) -> None:
        """Register a hook to be called before each navigation.

        Args:
            hook: A coroutine function to be called before each navigation.
        """
        self._pre_navigation_hooks.append(hook)

    def post_navigation_hook(self, hook: Callable[[HttpCrawlingContext], Awaitable[None]]) -> None:
        """Register a hook to be called after each navigation.

        Args:
            hook: A coroutine function to be called after each navigation.
        """
        self._post_navigation_hooks.append(hook)
