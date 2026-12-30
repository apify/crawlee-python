from __future__ import annotations

from dataclasses import dataclass, fields
from datetime import timedelta
from typing import TYPE_CHECKING, Generic, TypeVar

from playwright.async_api import TimeoutError as PlaywrightTimeoutError

from crawlee._types import BasicCrawlingContext
from crawlee._utils.docs import docs_group
from crawlee.crawlers import AbstractHttpParser, ParsedHttpCrawlingContext, PlaywrightCrawlingContext
from crawlee.crawlers._abstract_http._abstract_http_parser import parse_http_response
from crawlee.crawlers._abstract_http._http_crawling_context import HttpCrawlingContext
from crawlee.crawlers._playwright._playwright_post_nav_crawling_context import PlaywrightPostNavCrawlingContext
from crawlee.crawlers._playwright._types import PlaywrightHttpResponse

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence
    from typing import Self

    from playwright.async_api import Download, Page, Response

    from crawlee.crawlers._playwright._types import (
        BlockRequestsFunction,
        EnqueueLinksByClickingElementsFunction,
        GotoOptions,
    )


TStaticParseResult = TypeVar('TStaticParseResult')
TStaticSelectResult = TypeVar('TStaticSelectResult')


class AdaptiveContextError(RuntimeError):
    pass


@dataclass(frozen=True)
@docs_group('Crawling contexts')
class AdaptivePlaywrightCrawlingContext(
    ParsedHttpCrawlingContext[TStaticParseResult],
    Generic[TStaticParseResult, TStaticSelectResult],
):
    _static_parser: AbstractHttpParser[TStaticParseResult, TStaticSelectResult]
    """The crawling context used by `AdaptivePlaywrightCrawler`.

    It provides access to key objects as well as utility functions for handling crawling tasks.
    """

    _response: Response | None = None
    _infinite_scroll: Callable[[], Awaitable[None]] | None = None
    _list_downloads: Callable[[], list[Download]] | None = None
    _enqueue_links_by_clicking_elements: EnqueueLinksByClickingElementsFunction | None = None
    _page: Page | None = None

    @property
    def page(self) -> Page:
        """The Playwright `Page` object for the current page.

        Raises `AdaptiveContextError` if accessed during static crawling.
        """
        if not self._page:
            raise AdaptiveContextError('Page was not crawled with PlaywrightCrawler.')
        return self._page

    @property
    def infinite_scroll(self) -> Callable[[], Awaitable[None]]:
        """A function to perform infinite scrolling on the page.

        This scrolls to the bottom, triggering the loading of additional content if present.
        Raises `AdaptiveContextError` if accessed during static crawling.
        """
        if not self._infinite_scroll:
            raise AdaptiveContextError('Page was not crawled with PlaywrightCrawler.')
        return self._infinite_scroll

    @property
    def list_downloads(self) -> Callable[[], list[Download]]:
        """A function to get the Playwright `Download` objects of the files that the page started to download.

        Raises `AdaptiveContextError` if accessed during static crawling.
        """
        if not self._list_downloads:
            raise AdaptiveContextError('Page was not crawled with PlaywrightCrawler.')
        return self._list_downloads

    @property
    def enqueue_links_by_clicking_elements(self) -> EnqueueLinksByClickingElementsFunction:
        """A function to click elements of the page and enqueue the URLs that the page navigates to.

        Raises `AdaptiveContextError` if accessed during static crawling.
        """
        if not self._enqueue_links_by_clicking_elements:
            raise AdaptiveContextError('Page was not crawled with PlaywrightCrawler.')
        return self._enqueue_links_by_clicking_elements

    @property
    def response(self) -> Response:
        """The Playwright `Response` object containing the response details for the current URL.

        Raises `AdaptiveContextError` if accessed during static crawling.
        """
        if not self._response:
            raise AdaptiveContextError('Page was not crawled with PlaywrightCrawler.')
        return self._response

    async def wait_for_selector(self, selector: str, *, timeout: timedelta = timedelta(seconds=5)) -> None:
        """Locate element by css selector and return `None` once it is found.

        If element is not found within timeout, `TimeoutError` is raised.

        Args:
            selector: Css selector to be used to locate specific element on page.
            timeout: Timeout that defines how long the function wait for the selector to appear.
        """
        if await self._static_parser.select(await self.parse_with_static_parser(), selector):
            return
        await self.page.locator(selector).wait_for(timeout=timeout.total_seconds() * 1000)

    async def query_selector_one(
        self, selector: str, *, timeout: timedelta = timedelta(seconds=5)
    ) -> TStaticSelectResult | None:
        """Locate element by css selector and return first element found.

        If element is not found within timeout, `TimeoutError` is raised.

        Args:
            selector: Css selector to be used to locate specific element on page.
            timeout: Timeout that defines how long the function wait for the selector to appear.

        Returns:
            Result of used static parser `select` method.
        """
        if matches := await self.query_selector_all(selector=selector, timeout=timeout):
            return matches[0]
        return None

    async def query_selector_all(
        self, selector: str, *, timeout: timedelta = timedelta(seconds=5)
    ) -> Sequence[TStaticSelectResult]:
        """Locate element by css selector and return all elements found.

        If element is not found within timeout, `TimeoutError` is raised.

        Args:
            selector: Css selector to be used to locate specific element on page.
            timeout: Timeout that defines how long the function wait for the selector to appear.

        Returns:
            List of results of used static parser `select` method.
        """
        if static_content := await self._static_parser.select(await self.parse_with_static_parser(), selector):
            # Selector found in static content.
            return static_content

        locator = self.page.locator(selector)
        try:
            await locator.wait_for(timeout=timeout.total_seconds() * 1000)
        except PlaywrightTimeoutError:
            # Selector not found at all.
            return ()

        parsed_selector = await self._static_parser.select(
            await self._static_parser.parse_text(await locator.evaluate('el => el.outerHTML')), selector
        )
        if parsed_selector is not None:
            # Selector found by browser after some wait time and selected by static parser.
            return parsed_selector

        # Selector found by browser after some wait time, but could not be selected by static parser.
        raise AdaptiveContextError(
            'Element exists on the page and Playwright was able to locate it, but the static content parser of selected'
            'static crawler does support such selector.'
        )

    async def parse_with_static_parser(
        self, selector: str | None = None, *, timeout: timedelta = timedelta(seconds=5)
    ) -> TStaticParseResult:
        """Parse whole page with static parser. If `selector` argument is used, wait for selector first.

        If element is not found within timeout, TimeoutError is raised.

        Args:
            selector: css selector to be used to locate specific element on page.
            timeout: timeout that defines how long the function wait for the selector to appear.

        Returns:
            Result of used static parser `parse_text` method.
        """
        if selector:
            await self.wait_for_selector(selector, timeout=timeout)
        if self._page:
            return await self._static_parser.parse_text(await self.page.content())
        return self.parsed_content

    @classmethod
    def from_parsed_http_crawling_context(
        cls,
        context: ParsedHttpCrawlingContext[TStaticParseResult],
        parser: AbstractHttpParser[TStaticParseResult, TStaticSelectResult],
    ) -> AdaptivePlaywrightCrawlingContext[TStaticParseResult, TStaticSelectResult]:
        """Initialize a new instance from an existing `ParsedHttpCrawlingContext`."""
        return cls(_static_parser=parser, **{field.name: getattr(context, field.name) for field in fields(context)})

    @classmethod
    async def from_playwright_crawling_context(
        cls,
        context: PlaywrightCrawlingContext,
        parser: AbstractHttpParser[TStaticParseResult, TStaticSelectResult],
        *,
        suggested_encoding: str | None = None,
        forced_encoding: str | None = None,
    ) -> AdaptivePlaywrightCrawlingContext[TStaticParseResult, TStaticSelectResult]:
        """Initialize a new instance from an existing `PlaywrightCrawlingContext`.

        Args:
            context: The context to extend.
            parser: The static parser, which parses the response body.
            suggested_encoding: The Python codec for a page that declares no encoding.
            forced_encoding: The Python codec for the page, whatever encoding it declares.
        """
        context_kwargs = {field.name: getattr(context, field.name) for field in fields(context)}
        # Remove playwright specific attributes and pass them as private instead to be available as property.
        context_kwargs['_response'] = context_kwargs.pop('response')
        context_kwargs['_page'] = context_kwargs.pop('page')
        context_kwargs['_infinite_scroll'] = context_kwargs.pop('infinite_scroll')
        context_kwargs['_list_downloads'] = context_kwargs.pop('list_downloads')
        context_kwargs['_enqueue_links_by_clicking_elements'] = context_kwargs.pop('enqueue_links_by_clicking_elements')
        # This might not be always available.
        protocol_guess = await context_kwargs['_page'].evaluate('() => performance.getEntries()[0]?.nextHopProtocol')
        http_response = await PlaywrightHttpResponse.from_playwright_response(
            response=context.response, protocol=protocol_guess or '', forced_encoding=forced_encoding
        )
        # block_requests and goto_options are useful only on pre-navigation contexts. It is useless here.
        context_kwargs.pop('block_requests')
        context_kwargs.pop('goto_options')
        parsed_content = await parse_http_response(
            parser, http_response, suggested_encoding=suggested_encoding, forced_encoding=forced_encoding
        )
        return cls(
            parsed_content=parsed_content,
            http_response=http_response,
            _suggested_encoding=suggested_encoding,
            _forced_encoding=forced_encoding,
            _static_parser=parser,
            **context_kwargs,
        )


@dataclass(frozen=True)
@docs_group('Crawling contexts')
class AdaptivePlaywrightPreNavCrawlingContext(BasicCrawlingContext):
    """A wrapper around BasicCrawlingContext or AdaptivePlaywrightCrawlingContext.

    Trying to access `page` on this context will raise AdaptiveContextError if wrapped context is BasicCrawlingContext.
    """

    _page: Page | None = None
    block_requests: BlockRequestsFunction | None = None
    """Blocks network requests matching specified URL patterns."""

    goto_options: GotoOptions | None = None
    """Additional options to pass to Playwright's `Page.goto()` method. The `timeout` option is not supported."""

    @property
    def page(self) -> Page:
        """The Playwright `Page` object for the current page.

        Raises `AdaptiveContextError` if accessed during static crawling.
        """
        if self._page is not None:
            return self._page
        raise AdaptiveContextError(
            'Page was crawled with static sub crawler and not with crawled with PlaywrightCrawler. For Playwright only '
            'hooks please use `playwright_only`=True when registering the hook. '
            'For example: @crawler.pre_navigation_hook(playwright_only=True)'
        )

    @classmethod
    def from_pre_navigation_context(cls, context: BasicCrawlingContext) -> Self:
        """Initialize a new instance from an existing pre-navigation `BasicCrawlingContext`."""
        context_kwargs = {field.name: getattr(context, field.name) for field in fields(context)}
        context_kwargs['_page'] = context_kwargs.pop('page', None)

        # For static sub crawler replace block requests by function doing nothing.
        async def dummy_block_requests(
            url_patterns: list[str] | None = None,  # noqa:ARG001
            extra_url_patterns: list[str] | None = None,  # noqa:ARG001
        ) -> None:
            return

        context_kwargs['block_requests'] = context_kwargs.pop('block_requests', dummy_block_requests)
        return cls(**context_kwargs)


@dataclass(frozen=True)
@docs_group('Crawling contexts')
class AdaptivePlaywrightPostNavCrawlingContext(HttpCrawlingContext):
    """A wrapper around HttpCrawlingContext or AdaptivePlaywrightCrawlingContext.

    Trying to access `page` on this context will raise AdaptiveContextError if wrapped context is HttpCrawlingContext.
    """

    _page: Page | None = None
    _response: Response | None = None
    _list_downloads: Callable[[], list[Download]] | None = None

    @property
    def page(self) -> Page:
        """The Playwright `Page` object for the current page.

        Raises `AdaptiveContextError` if accessed during static crawling.
        """
        if not self._page:
            raise AdaptiveContextError('Page was not crawled with PlaywrightCrawler.')
        return self._page

    @property
    def response(self) -> Response:
        """The Playwright `Response` object containing the response details for the current URL.

        Raises `AdaptiveContextError` if accessed during static crawling.
        """
        if not self._response:
            raise AdaptiveContextError('Response was not crawled with PlaywrightCrawler.')
        return self._response

    @property
    def list_downloads(self) -> Callable[[], list[Download]]:
        """A function to get the Playwright `Download` objects of the files that the page started to download.

        Raises `AdaptiveContextError` if accessed during static crawling.
        """
        if not self._list_downloads:
            raise AdaptiveContextError('Page was not crawled with PlaywrightCrawler.')
        return self._list_downloads

    @classmethod
    async def from_post_navigation_context(
        cls,
        context: HttpCrawlingContext | PlaywrightPostNavCrawlingContext,
        *,
        suggested_encoding: str | None = None,
        forced_encoding: str | None = None,
    ) -> Self:
        """Initialize a new instance from an existing post-navigation context.

        Args:
            context: The context to extend.
            suggested_encoding: The Python codec for a page that declares no encoding. An `HttpCrawlingContext` has
                its own.
            forced_encoding: The Python codec for the page, whatever encoding it declares. An `HttpCrawlingContext`
                has its own.
        """
        context_kwargs = {field.name: getattr(context, field.name) for field in fields(context)}

        context_kwargs['_page'] = context_kwargs.pop('page', None)
        context_kwargs['_response'] = context_kwargs.pop('response', None)
        context_kwargs['_list_downloads'] = context_kwargs.pop('list_downloads', None)

        # block_requests and goto_options are useful only on pre-navigation contexts.
        context_kwargs.pop('block_requests', None)
        context_kwargs.pop('goto_options', None)

        if isinstance(context, PlaywrightPostNavCrawlingContext):
            protocol_guess = await context_kwargs['_page'].evaluate(
                '() => performance.getEntries()[0]?.nextHopProtocol'
            )
            context_kwargs['http_response'] = await PlaywrightHttpResponse.from_playwright_response(
                response=context.response, protocol=protocol_guess or '', forced_encoding=forced_encoding
            )
            context_kwargs['_suggested_encoding'] = suggested_encoding
            context_kwargs['_forced_encoding'] = forced_encoding
        return cls(**context_kwargs)
