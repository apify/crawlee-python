from __future__ import annotations

import asyncio
import logging
import warnings
from collections import Counter, defaultdict
from datetime import timedelta
from functools import partial
from typing import TYPE_CHECKING, Any, Generic, Literal, NotRequired, TypedDict, cast

import playwright.async_api
from more_itertools import partition
from pydantic import ValidationError
from typing_extensions import TypeVar, override
from yarl import URL

from crawlee._request import CrawlingRequest, Request, RequestOptions, RequestState
from crawlee._types import BasicCrawlingContext, ConcurrencySettings
from crawlee._utils.blocked import RETRY_CSS_SELECTORS, ROTATE_PROXY_ERRORS
from crawlee._utils.docs import docs_group
from crawlee._utils.log import request_log_extra
from crawlee._utils.time import SharedTimeout
from crawlee._utils.urls import is_url_absolute, to_absolute_url_iterator
from crawlee.browsers import BrowserPool
from crawlee.crawlers._basic import BasicCrawler, BasicCrawlerOptions, ContextPipeline
from crawlee.errors import DownloadStartedError, ProxyError, RequestThrottledError, SessionError
from crawlee.fingerprint_suite import DefaultFingerprintGenerator, FingerprintGenerator, HeaderGeneratorOptions
from crawlee.fingerprint_suite._header_generator import fingerprint_browser_type_from_playwright_browser_type
from crawlee.http_clients import ImpitHttpClient
from crawlee.sessions._cookies import PlaywrightCookieParam
from crawlee.statistics import StatisticsState

from ._click_elements import ClickNavigationInterceptor
from ._playwright_crawling_context import PlaywrightCrawlingContext
from ._playwright_http_client import PlaywrightHttpClient, browser_page_context
from ._playwright_post_nav_crawling_context import PlaywrightPostNavCrawlingContext
from ._playwright_pre_nav_crawling_context import PlaywrightPreNavCrawlingContext
from ._types import BlockRequestsFunction, ClickOptions, EnqueueLinksByClickingElementsFunction, GotoOptions
from ._utils import DownloadCollector, NavigationRequestInterceptor, block_requests, infinite_scroll

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Iterator, Mapping, Sequence
    from pathlib import Path
    from typing import Unpack

    from playwright.async_api import BrowserContext, Download, Page, Response

    from crawlee import RequestTransformAction
    from crawlee._types import (
        EnqueueLinksKwargs,
        ExtractLinksFunction,
        JsonSerializable,
    )
    from crawlee.browsers._types import BrowserType


TPreNavContext = TypeVar(
    'TPreNavContext', bound=PlaywrightPreNavCrawlingContext, default=PlaywrightPreNavCrawlingContext
)
TPostNavContext = TypeVar(
    'TPostNavContext', bound=PlaywrightPostNavCrawlingContext, default=PlaywrightPostNavCrawlingContext
)
TCrawlingContext = TypeVar('TCrawlingContext', bound=PlaywrightCrawlingContext, default=PlaywrightCrawlingContext)
TStatisticsState = TypeVar('TStatisticsState', bound=StatisticsState, default=StatisticsState)

_FIREFOX_PROXY_ERRORS = [
    # Firefox reports proxy failures with its own error codes, such as `NS_ERROR_PROXY_CONNECTION_REFUSED`.
    'NS_ERROR_PROXY_',
    'NS_ERROR_UNKNOWN_PROXY_HOST',
]

_DOWNLOAD_EVENT_TIMEOUT = timedelta(seconds=5)
"""How long to wait for the `download` event, which can come after the error of the navigation that started it."""


@docs_group('Crawlers')
class PlaywrightCrawler(
    BasicCrawler[TCrawlingContext, TStatisticsState],
    Generic[TPreNavContext, TPostNavContext, TCrawlingContext, TStatisticsState],
):
    """A web crawler that leverages the `Playwright` browser automation library.

    The `PlaywrightCrawler` builds on top of the `BasicCrawler`, which means it inherits all of its features.
    On top of that it provides a high level web crawling interface on top of the `Playwright` library. To be more
    specific, it uses the Crawlee's `BrowserPool` to manage the Playwright's browser instances and the pages they
    open. You can create your own `BrowserPool` instance and pass it to the `PlaywrightCrawler` constructor, or let
    the crawler create a new instance with the default settings.

    This crawler is ideal for crawling websites that require JavaScript execution, as it uses real browsers
    to download web pages and extract data. For websites that do not require JavaScript, consider using one of the
    HTTP client-based crawlers, such as the `HttpCrawler`, `ParselCrawler`, or `BeautifulSoupCrawler`. They use
    raw HTTP requests, which means they are much faster.

    ### Usage

    ```python
    from crawlee.crawlers import PlaywrightCrawler, PlaywrightCrawlingContext

    crawler = PlaywrightCrawler()

    # Define the default request handler, which will be called for every request.
    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        context.log.info('Processing %s ...', context.request.url)

        # Extract data from the page.
        data = {
            'url': context.request.url,
            'title': await context.page.title(),
            'response': (await context.response.text())[:100],
        }

        # Push the extracted data to the default dataset.
        await context.push_data(data)

    await crawler.run(['https://crawlee.dev/'])
    ```
    """

    # Define the context classes used in context factory.
    _PRE_NAV_CONTEXT_CLASS = PlaywrightPreNavCrawlingContext
    _POST_NAV_CONTEXT_CLASS = PlaywrightPostNavCrawlingContext
    _CRAWLING_CONTEXT_CLASS = PlaywrightCrawlingContext

    def __init__(
        self,
        *,
        browser_pool: BrowserPool | None = None,
        browser_type: BrowserType | None = None,
        user_data_dir: str | Path | None = None,
        browser_launch_options: Mapping[str, Any] | None = None,
        browser_new_context_options: Mapping[str, Any] | None = None,
        goto_options: GotoOptions | None = None,
        fingerprint_generator: FingerprintGenerator | Literal['default'] | None = 'default',
        headless: bool | None = None,
        use_incognito_pages: bool | None = None,
        browser_per_proxy: bool | None = None,
        navigation_timeout: timedelta | None = None,
        save_response_cookies: bool = True,
        **kwargs: Unpack[BasicCrawlerOptions[TCrawlingContext, TStatisticsState]],
    ) -> None:
        """Initialize a new instance.

        Args:
            browser_pool: A `BrowserPool` instance to be used for launching the browsers and getting pages. Keep it
                open with `async with` until every crawler using it has finished.
            user_data_dir: Path to a user data directory, which stores browser session data like cookies
                and local storage.
            browser_type: The type of browser to launch:
                - 'chromium', 'firefox', 'webkit': Use Playwright-managed browsers
                - 'chrome': Use your locally installed Google Chrome browser. Requires Google Chrome to be installed on
                    the system.
                This option should not be used if `browser_pool` is provided.
            browser_launch_options: Keyword arguments to pass to the browser launch method. These options are provided
                directly to Playwright's `browser_type.launch` method. For more details, refer to the
                [Playwright documentation](https://playwright.dev/python/docs/api/class-browsertype#browser-type-launch).
                This option should not be used if `browser_pool` is provided.
            browser_new_context_options: Keyword arguments to pass to the browser new context method. These options
                are provided directly to Playwright's `browser.new_context` method. For more details, refer to the
                [Playwright documentation](https://playwright.dev/python/docs/api/class-browser#browser-new-context).
                This option should not be used if `browser_pool` is provided.
            fingerprint_generator: An optional instance of implementation of `FingerprintGenerator` that is used
                to generate browser fingerprints together with consistent headers.
            headless: Whether to run the browser in headless mode.
                This option should not be used if `browser_pool` is provided.
            use_incognito_pages: By default pages share the same browser context. If set to True each page uses its
                own context that is destroyed once the page is closed or crashes.
                This option should not be used if `browser_pool` is provided.
            browser_per_proxy: If True, pages reuse only browsers opened with the same proxy URL, as in Crawlee for
                JavaScript. This option should not be used if `browser_pool` is provided.
            navigation_timeout: Timeout for navigation (the process between opening a Playwright page and calling
                the request handler)
            goto_options: Additional options to pass to Playwright's `Page.goto()` method. The `timeout` option is
                not supported, use `navigation_timeout` instead.
            save_response_cookies: Whether to save the cookies of the page and the robots.txt responses to the session.
            kwargs: Additional keyword arguments to pass to the underlying `BasicCrawler`.
        """
        self._shared_navigation_timeouts: dict[int, SharedTimeout] = {}
        self._save_response_cookies = save_response_cookies

        if browser_pool and any(
            param not in [None, 'default']
            for param in (
                user_data_dir,
                use_incognito_pages,
                browser_per_proxy,
                headless,
                browser_type,
                browser_launch_options,
                browser_new_context_options,
                fingerprint_generator,
            )
        ):
            raise ValueError(
                'You cannot provide `headless`, `browser_type`, `browser_launch_options`, '
                '`browser_new_context_options`, `use_incognito_pages`, `browser_per_proxy`, `user_data_dir` or '
                '`fingerprint_generator` arguments when `browser_pool` is provided.'
            )

        # Before `super().__init__()`, so that a failure here doesn't take up a crawler id.
        generator: FingerprintGenerator | None = None
        if fingerprint_generator != 'default':
            generator = fingerprint_generator
        elif browser_pool is None:
            generator_browser_type: list[Literal['chrome', 'firefox', 'safari', 'edge']] | None = (
                [fingerprint_browser_type_from_playwright_browser_type(browser_type)] if browser_type else None
            )

            generator = DefaultFingerprintGenerator(
                header_options=HeaderGeneratorOptions(browsers=generator_browser_type)
            )

        def build_browser_pool() -> BrowserPool:
            return BrowserPool.with_default_plugin(
                headless=headless,
                browser_type=browser_type,
                user_data_dir=user_data_dir,
                browser_launch_options=browser_launch_options,
                browser_new_context_options=browser_new_context_options,
                use_incognito_pages=use_incognito_pages,
                fingerprint_generator=generator,
                browser_per_proxy=bool(browser_per_proxy),
            )

        # Compose the context pipeline with the Playwright-specific context enhancer.
        kwargs['_context_pipeline'] = (
            ContextPipeline()
            .compose(self._manage_shared_navigation_timeout)
            .compose(self._open_page)
            .compose(self._navigate)
            .compose(self._execute_post_navigation_hooks)
            .compose(self._handle_status_code_response)
            .compose(self._handle_blocked_request_by_content)
            .compose(self._create_crawling_context)
        )
        self._pre_navigation_hooks: list[Callable[[TPreNavContext], Awaitable[None]]] = []
        self._post_navigation_hooks: list[Callable[[TPostNavContext], Awaitable[None]]] = []

        # Before `super().__init__()`, which would otherwise build the default `ImpitHttpClient`.
        kwargs['http_client'] = self._own_or_borrow(kwargs.get('http_client'), PlaywrightHttpClient)

        # Lower the default concurrency for browser crawlers, unless the caller configured it themselves.
        if kwargs.get('concurrency_settings') is None and kwargs.get('concurrency_system') is None:
            kwargs['concurrency_settings'] = ConcurrencySettings(desired_concurrency=1)

        self._navigation_timeout = navigation_timeout or timedelta(minutes=1)
        self._goto_options = goto_options or GotoOptions()

        # A subclass can pass `super().__init__()` another configuration than the one the crawler has, and the default
        # browser pool must read that one.
        if (configuration := kwargs.get('configuration')) is not None:
            self._service_locator.set_init_configuration(configuration)

        self._browser_pool = self._own_or_borrow(browser_pool, build_browser_pool)

        # Cookies set from the `Cookie` headers of the requests in progress, as `(context, name, value, domain)`, with
        # the number of requests using each. Pages can share a browser context, so requests can share a cookie too.
        self._header_cookies: Counter[tuple[BrowserContext, str, str, str]] = Counter()
        # The same cookies with all their attributes, as the browser stored them.
        self._stored_header_cookies: dict[tuple[BrowserContext, str, str, str], frozenset[tuple[str, Any]]] = {}

        super().__init__(**kwargs)

        # `PlaywrightHttpClient` sends requests from a browser page, which is not available for robots.txt fetching.
        if isinstance(self._http_client, PlaywrightHttpClient):
            self._robots_txt_http_client = self._own_or_borrow(
                None, lambda: ImpitHttpClient(client_cache_size=self._session_pool.max_pool_size)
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

    def _build_pre_nav_context(
        self,
        context: BasicCrawlingContext,
        page: Page,
    ) -> TPreNavContext:
        """Build the pre-navigation context by adding Playwright page."""
        return cast(
            'TPreNavContext',
            self._PRE_NAV_CONTEXT_CLASS(
                request=context.request,
                session=context.session,
                add_requests=context.add_requests,
                send_request=context.send_request,
                push_data=context.push_data,
                use_state=context.use_state,
                proxy_info=context.proxy_info,
                get_key_value_store=context.get_key_value_store,
                log=context.log,
                register_deferred_cleanup=context.register_deferred_cleanup,
                extend_timeout=context.extend_timeout,
                page=page,
                block_requests=cast('BlockRequestsFunction', partial(block_requests, page=page)),
                goto_options=GotoOptions(**self._goto_options),
            ),
        )

    def _build_post_nav_context(
        self,
        context: TPreNavContext,
        response: Response,
        list_downloads: Callable[[], list[Download]],
    ) -> TPostNavContext:
        """Build the post-navigation context by adding Playwright response and the downloads of the page."""
        return cast(
            'TPostNavContext',
            self._POST_NAV_CONTEXT_CLASS(
                request=context.request,
                session=context.session,
                add_requests=context.add_requests,
                send_request=context.send_request,
                push_data=context.push_data,
                use_state=context.use_state,
                proxy_info=context.proxy_info,
                get_key_value_store=context.get_key_value_store,
                log=context.log,
                register_deferred_cleanup=context.register_deferred_cleanup,
                extend_timeout=context.extend_timeout,
                page=context.page,
                block_requests=context.block_requests,
                goto_options=context.goto_options,
                response=response,
                list_downloads=list_downloads,
            ),
        )

    def _build_crawling_context(
        self,
        context: TPostNavContext,
    ) -> TCrawlingContext:
        """Build the final crawling context by adding Playwright-specific helper methods."""
        extract_links = self._create_extract_links_function(context)

        return cast(
            'TCrawlingContext',
            self._CRAWLING_CONTEXT_CLASS(
                request=context.request,
                session=context.session,
                add_requests=context.add_requests,
                send_request=context.send_request,
                push_data=context.push_data,
                use_state=context.use_state,
                proxy_info=context.proxy_info,
                get_key_value_store=context.get_key_value_store,
                log=context.log,
                register_deferred_cleanup=context.register_deferred_cleanup,
                extend_timeout=context.extend_timeout,
                page=context.page,
                goto_options=context.goto_options,
                response=context.response,
                list_downloads=context.list_downloads,
                infinite_scroll=lambda: infinite_scroll(context.page),
                extract_links=extract_links,
                enqueue_links=self._create_enqueue_links_function(context, extract_links),
                enqueue_links_by_clicking_elements=self._create_enqueue_links_by_clicking_elements_function(context),
                block_requests=context.block_requests,
            ),
        )

    async def _open_page(
        self,
        context: BasicCrawlingContext,
    ) -> AsyncGenerator[TPreNavContext, None]:
        if self._browser_pool is None:
            raise ValueError('Browser pool is not initialized.')

        # Create a new browser page
        crawlee_page = await self._browser_pool.new_page(proxy_info=context.proxy_info)

        pre_navigation_context = self._build_pre_nav_context(context, page=crawlee_page.page)

        request_id = id(pre_navigation_context.request)

        # Only use the page context manager here — it sets the current page in a context variable,
        # making it accessible to PlaywrightHttpClient in subsequent pipeline steps.
        async with browser_page_context(crawlee_page.page):
            for hook in self._pre_navigation_hooks:
                async with self._shared_navigation_timeouts[request_id]:
                    await hook(pre_navigation_context)

            # Yield should be inside the browser_page_context.
            yield pre_navigation_context

    async def _navigate(
        self,
        context: TPreNavContext,
    ) -> AsyncGenerator[TPostNavContext, Exception | None]:
        """Execute an HTTP request utilizing the `BrowserPool` and the `Playwright` library.

        Args:
            context: The basic crawling context to be enhanced.

        Raises:
            ValueError: If the browser pool is not initialized.
            SessionError: If the URL cannot be loaded by the browser.
            ProxyError: If the navigation fails because of the proxy.
            DownloadStartedError: If the navigation starts a file download.
            TimeoutError: If navigation does not succeed within the navigation timeout.

        Yields:
            The enhanced crawling context with the Playwright-specific features (page, response, enqueue_links,
                infinite_scroll and block_requests).
        """
        # Enter the page context manager, but defer its cleanup (page.close()) so the page stays open
        # during error handler execution.
        await context.page.__aenter__()

        request_host = URL(context.request.url).host_subcomponent
        header_cookies = _parse_cookie_header(context.request.headers.get('cookie', '')) if request_host else {}
        if request_host and header_cookies:
            # The cookies are counted together with registering the cleanup, so that a failure before they are set can't
            # release the cookies of another request. Cleanups run in the order of registration, and closing the page
            # can close its browser context too, so this one is registered first.
            keys = [(context.page.context, name, value, request_host) for name, value in header_cookies.items()]
            self._header_cookies.update(keys)
            context.register_deferred_cleanup(lambda: self._remove_header_cookies(context.page, keys))
        context.register_deferred_cleanup(lambda: context.page.__aexit__(None, None, None))

        # A header cookie wins over a session cookie of the same name. Such a session cookie isn't set at all, since in
        # a shared browser context it would replace the header cookie of a concurrent request, even if only briefly.
        accepted_names = set[str]()
        if request_host and header_cookies:
            accepted_names = await self._set_header_cookies(
                context.page, header_cookies, context.request.url, request_host
            )

        session_cookies = context.session.cookies.get_cookies_as_playwright_format()
        # A cookie without a domain applies to any domain, but a browser stores every cookie under one, so such a cookie
        # is set for the host of the request.
        if request_host:
            for cookie in session_cookies:
                if not cookie.get('domain'):
                    cookie['domain'] = request_host
            session_cookies = [
                cookie
                for cookie in session_cookies
                if cookie.get('name') not in accepted_names or not _applies_to_host(cookie, request_host)
            ]
        await self._update_cookies(context.page, session_cookies)

        if context.request.method != 'GET':
            # Call the notification only once
            warnings.warn(
                'Using other request methods than GET or adding payloads has a high impact on performance'
                ' in recent versions of Playwright. Use only when necessary.',
                category=UserWarning,
                stacklevel=2,
            )

        # Apply the custom method, headers, and payload to the navigation request only; the details of doing
        # that correctly live in `NavigationRequestInterceptor`.
        interceptor = None
        headers = {name: value for name, value in context.request.headers.items() if name != 'cookie'}
        if headers or context.request.method != 'GET':
            interceptor = NavigationRequestInterceptor(
                context.page,
                method=context.request.method,
                headers=headers,
                payload=context.request.payload,
            )
            await interceptor.register()

        download_collector = DownloadCollector(context.page)

        try:
            async with self._shared_navigation_timeouts[id(context.request)] as remaining_timeout:
                response = await context.page.goto(
                    context.request.url, timeout=remaining_timeout.total_seconds() * 1000, **context.goto_options
                )
            context.request.state = RequestState.AFTER_NAV
        except playwright.async_api.TimeoutError as exc:
            raise TimeoutError from exc
        except playwright.async_api.Error as exc:
            if any(needle in exc.message for needle in (*ROTATE_PROXY_ERRORS, *_FIREFOX_PROXY_ERRORS)):
                raise ProxyError(exc.message) from exc
            if 'Download is starting' in exc.message:
                download = await download_collector.wait_for_download(_DOWNLOAD_EVENT_TIMEOUT)
                raise DownloadStartedError(exc.message, download=download) from exc
            raise
        finally:
            if interceptor is not None:
                interceptor.stop()

        if response is None:
            raise SessionError(f'Failed to load the URL: {context.request.url}')

        # Set the loaded URL to the actual URL after redirection.
        context.request.loaded_url = context.page.url

        yield self._build_post_nav_context(context, response=response, list_downloads=download_collector.list_downloads)

    def _create_extract_links_function(self, context: TPostNavContext) -> ExtractLinksFunction:
        """Create a callback function for extracting links from context.

        Args:
            context: The current crawling context.

        Returns:
            Awaitable that is used for extracting links from context.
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
            """Extract links from the current page.

            The `PlaywrightCrawler` implementation of the `ExtractLinksFunction` function.
            """
            requests = list[Request]()

            base_user_data = user_data or {}

            robots_txt_file = await self._get_robots_txt_file_for_url(context.request.url)

            kwargs.setdefault('strategy', 'same-hostname')
            strategy = kwargs.get('strategy', 'same-hostname')
            limit = kwargs.get('limit')

            elements = await context.page.query_selector_all(selector)
            # Browsers ignore the whitespace around a URL, as `find_links` of the HTTP parsers does.
            links_iterator: Iterator[str] = iter(
                [url.strip() for element in elements if (url := await element.get_attribute(attribute)) is not None]
            )

            # The browser resolves `<base href>` itself. Chromium reports an invalid one as `about:blank` and a
            # `mailto:`-like one as-is, so the page URL is used whenever the base is not an absolute URL.
            extracted_base_url = await context.page.evaluate('document.baseURI')
            base_url = context.request.loaded_url or context.request.url
            if is_url_absolute(extracted_base_url):
                base_url = extracted_base_url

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

                request = self._create_request_from_options(context, request_options, transform_request_function)
                if request is not None:
                    requests.append(request)

            await self._handle_requests_skipped_by_robots_txt(
                context,
                [
                    RequestOptions(url=url, user_data={**base_user_data}, label=label, enqueue_strategy=strategy)
                    for url in skipped
                ],
            )

            return requests

        return extract_links

    def _create_enqueue_links_by_clicking_elements_function(
        self, context: TPostNavContext
    ) -> EnqueueLinksByClickingElementsFunction:
        """Create a callback function for clicking elements and enqueuing the navigations they trigger.

        Args:
            context: The current crawling context.

        Returns:
            Awaitable that is used for clicking elements and enqueuing the navigations they trigger.
        """

        async def enqueue_links_by_clicking_elements(
            *,
            selector: str,
            click_options: ClickOptions | None = None,
            wait_for_page_idle: timedelta = timedelta(seconds=1),
            max_wait_for_page_idle: timedelta = timedelta(seconds=5),
            label: str | None = None,
            user_data: Mapping[str, JsonSerializable] | None = None,
            transform_request_function: Callable[[RequestOptions], RequestOptions | RequestTransformAction]
            | None = None,
            rq_id: str | None = None,
            rq_name: str | None = None,
            rq_alias: str | None = None,
            **kwargs: Unpack[EnqueueLinksKwargs],
        ) -> None:
            kwargs.setdefault('strategy', 'same-hostname')
            strategy = kwargs.get('strategy', 'same-hostname')
            limit = kwargs.get('limit')

            robots_txt_file = await self._get_robots_txt_file_for_url(context.request.url)

            interceptor = ClickNavigationInterceptor(
                context.page,
                logger=context.log,
                logger_once=self._logger_once,
                register_deferred_cleanup=context.register_deferred_cleanup,
            )
            navigations = await interceptor.click_elements(
                selector,
                click_options=click_options or ClickOptions(),
                wait_for_page_idle=wait_for_page_idle,
                max_wait_for_page_idle=max_wait_for_page_idle,
            )

            # Requests with the same URL can differ in the method or the payload.
            options_by_url = defaultdict[str, list[RequestOptions]](list)
            skipped = list[RequestOptions]()
            for options in navigations:
                options.update(user_data={**(user_data or {})}, label=label, enqueue_strategy=strategy)
                url = options['url']
                # Without a host it is not a web page, such as `about:blank` or `blob:`.
                if not is_url_absolute(url):
                    continue
                if robots_txt_file and not robots_txt_file.is_allowed(url):
                    skipped.append(options)
                else:
                    options_by_url[url].append(options)

            requests = list[Request]()
            for url in self._enqueue_links_filter_iterator(iter(options_by_url), context.request.url, **kwargs):
                for options in options_by_url[url]:
                    request = self._create_request_from_options(context, options, transform_request_function)
                    if request is not None:
                        requests.append(request)

            await self._handle_requests_skipped_by_robots_txt(context, skipped)
            await context.add_requests(requests[:limit], rq_id=rq_id, rq_name=rq_name, rq_alias=rq_alias, **kwargs)

        return enqueue_links_by_clicking_elements

    @staticmethod
    def _create_request_from_options(
        context: TPostNavContext,
        request_options: RequestOptions,
        transform_request_function: Callable[[RequestOptions], RequestOptions | RequestTransformAction] | None,
    ) -> Request | None:
        """Create a request from the options, or return `None` if it is skipped by the transform or it is invalid."""
        url = request_options['url']

        if transform_request_function:
            transform_request_options = transform_request_function(request_options)
            if transform_request_options == 'skip':
                return None
            if transform_request_options != 'unchanged':
                request_options = transform_request_options

        try:
            return CrawlingRequest.from_url(**request_options)
        except ValidationError as exc:
            context.log.debug(
                (
                    'Skipping URL "%s" due to invalid format: %s. This may be caused by a malformed '
                    'URL or unsupported URL scheme. Please ensure the URL is correct and retry.'
                ),
                url,
                exc,
            )
            return None

    async def _handle_requests_skipped_by_robots_txt(
        self, context: TPostNavContext, skipped: Sequence[RequestOptions]
    ) -> None:
        """Call the skipped request callback for the links disallowed by robots.txt."""
        skipped_requests = list[Request]()

        for options in skipped:
            try:
                skipped_requests.append(Request.from_url(**options))
            except ValidationError as exc:
                context.log.debug(
                    'Skipping URL "%s" disallowed by robots.txt due to invalid format: %s.', options['url'], exc
                )

        await asyncio.gather(*(self._handle_skipped_request(request, 'robots_txt') for request in skipped_requests))

    async def _handle_status_code_response(self, context: TPostNavContext) -> AsyncGenerator[TPostNavContext, None]:
        """Record rate limiting and validate the HTTP status code, raising appropriate exceptions if needed.

        Args:
            context: The current crawling context containing the response.

        Raises:
            RequestThrottledError: If the response is a 429 from a domain the crawler's request manager paces.
            SessionError: If the status code indicates the session is blocked.
            HttpStatusCodeError: If the status code represents a server error or is explicitly configured as an error.
            HttpClientStatusCodeError: If the status code represents a client error.

        Yields:
            The original crawling context if no errors are detected.
        """
        status_code = context.response.status
        context.log.debug(
            'Received a response', extra={**request_log_extra(context.request), 'status_code': status_code}
        )
        if self._record_rate_limit_status_code(
            status_code,
            request_url=context.request.url,
            retry_after_header=context.response.headers.get('retry-after'),
        ):
            error = RequestThrottledError(f'{context.request.url} responded with 429.')
            error._reported = True  # noqa: SLF001
            raise error
        if self._retry_on_blocked:
            self._raise_for_session_blocked_status_code(status_code)
        self._raise_for_error_status_code(status_code)
        yield context

    async def _handle_blocked_request_by_content(
        self,
        context: TPostNavContext,
    ) -> AsyncGenerator[TPostNavContext, None]:
        """Try to detect if the request is blocked based on the response content.

        Args:
            context: The current crawling context.

        Raises:
            SessionError: If the request is considered blocked.

        Yields:
            The original crawling context if no errors are detected.
        """
        if self._retry_on_blocked:
            matched_selectors = [
                selector for selector in RETRY_CSS_SELECTORS if (await context.page.query_selector(selector))
            ]

            # Check if the session is blocked based on the response content
            if matched_selectors:
                raise SessionError(
                    'Assuming the session is blocked - '
                    f'HTTP response matched the following selectors: {"; ".join(matched_selectors)}'
                )

        yield context

    async def _execute_post_navigation_hooks(self, context: TPostNavContext) -> AsyncGenerator[TPostNavContext, None]:
        request_id = id(context.request)

        # Session-backed HTTP clients read the session cookie jar, so the post-navigation hooks and the handler need the
        # cookies the browser received during navigation. This runs before the status code and blocking checks, so
        # cookies from a failed response reach the session too, as they do with session-backed HTTP clients.
        browser_cookies = await self._copy_browser_cookies_to_session(context)

        for hook in self._post_navigation_hooks:
            async with self._shared_navigation_timeouts[request_id]:
                await hook(context)

        # Bring the browser cookie changes from the post-navigation hooks into the session before the handler, and the
        # changes from the handler after it.
        browser_cookies = await self._copy_browser_cookies_to_session(context, skip=browser_cookies)

        yield context

        await self._copy_browser_cookies_to_session(context, skip=browser_cookies)

    async def _create_crawling_context(self, context: TPostNavContext) -> AsyncGenerator[TCrawlingContext, None]:
        yield self._build_crawling_context(context)

    async def _copy_browser_cookies_to_session(
        self,
        context: PlaywrightPreNavCrawlingContext,
        *,
        skip: Sequence[PlaywrightCookieParam] = (),
    ) -> list[PlaywrightCookieParam]:
        """Copy the browser cookies into the session, when `save_response_cookies` is on.

        Cookies equal to one in `skip` did not change in the browser since that snapshot, so they are not copied and
        cannot overwrite a session cookie that `send_request` updated in the meantime. Unchanged cookies from a `Cookie`
        request header belong to that request only, so they are not copied either. A cookie that the server sets
        again in the browser with the same value and attributes is skipped too, so the session keeps its own value.
        Returns all the browser cookies.
        """
        if not self._save_response_cookies:
            return []

        pw_cookies = await self._get_cookies(context.page)
        skipped_cookies = {frozenset(cookie.items()) for cookie in skip}
        changed_cookies = [cookie for cookie in pw_cookies if frozenset(cookie.items()) not in skipped_cookies]
        # A session cookie without a domain is set in the browser for the host of the request. That browser cookie
        # is not copied back while it stays the same, so the session does not end up holding the cookie twice.
        any_domain_cookies = {
            (cookie['name'], cookie['value'], cookie.get('path'))
            for cookie in context.session.cookies.get_cookies_as_dicts()
            if not cookie.get('domain')
        }
        changed_cookies = [
            cookie
            for cookie in changed_cookies
            if (cookie.get('name'), cookie.get('value'), cookie.get('path')) not in any_domain_cookies
            and not self._is_header_cookie(context.page, cookie)
        ]
        context.session.cookies.set_cookies_from_playwright_format(changed_cookies)
        return pw_cookies

    def pre_navigation_hook(self, hook: Callable[[TPreNavContext], Awaitable[None]]) -> None:
        """Register a hook to be called before each navigation.

        Args:
            hook: A coroutine function to be called before each navigation.
        """
        self._pre_navigation_hooks.append(hook)

    def post_navigation_hook(self, hook: Callable[[TPostNavContext], Awaitable[None]]) -> None:
        """Register a hook to be called after each navigation.

        Args:
            hook: A coroutine function to be called after each navigation.
        """
        self._post_navigation_hooks.append(hook)

    async def _get_cookies(self, page: Page) -> list[PlaywrightCookieParam]:
        """Get the cookies from the page."""
        cookies = await page.context.cookies()
        return [PlaywrightCookieParam(**cookie) for cookie in cookies]

    async def _update_cookies(self, page: Page, cookies: list[PlaywrightCookieParam]) -> None:
        """Update the cookies in the page context."""
        await page.context.add_cookies([{**cookie} for cookie in cookies])

    async def _set_header_cookies(self, page: Page, cookies: dict[str, str], url: str, host: str) -> set[str]:
        """Set the cookies from a `Cookie` request header in the browser, for the host of the request.

        Returns the names of the cookies that the browser accepted.
        """
        accepted_names = set[str]()

        # The browser rejects a whole batch because of one invalid cookie, so each cookie is set on its own.
        for name, value in cookies.items():
            try:
                await page.context.add_cookies([{'name': name, 'value': value, 'url': str(URL(url).origin())}])
                accepted_names.add(name)
            except playwright.async_api.Error as exc:
                self._logger_once.log(
                    'The browser rejected the cookie `%s` from the `Cookie` request header: %s',
                    name,
                    exc.message,
                    key=f'rejected-header-cookie-{name}',
                    level=logging.WARNING,
                )

        # A cookie of the same name with another domain or path is a separate cookie for the browser, which would send
        # both, so it's removed. That includes the paths that only a redirect or the page itself requests later. The
        # session keeps its own copy.
        shadowed_cookies = list[PlaywrightCookieParam]()
        for cookie in await self._get_cookies(page):
            if cookie.get('name') not in accepted_names or not _applies_to_host(cookie, host):
                continue
            if cookie.get('domain') != host or cookie.get('path') != '/':
                shadowed_cookies.append(cookie)
                continue
            # This one took the place of the header cookie, so removing it could remove the header cookie that
            # a concurrent request has just set.
            key = self._get_header_cookie_key(page, cookie)
            if key in self._header_cookies:
                self._stored_header_cookies[key] = frozenset(cookie.items())
        await self._expire_cookies(page, shadowed_cookies)
        return accepted_names

    async def _remove_header_cookies(self, page: Page, keys: list[tuple[BrowserContext, str, str, str]]) -> None:
        """Remove the unchanged cookies of a `Cookie` request header, unless another request still uses them."""
        unused_cookies = list[PlaywrightCookieParam]()
        try:
            browser_cookies = await self._get_cookies(page)
            unused_cookies = [
                cookie
                for cookie in browser_cookies
                if self._is_header_cookie(page, cookie)
                and (key := self._get_header_cookie_key(page, cookie)) in keys
                and self._header_cookies[key] == 1
            ]
        finally:
            self._header_cookies.subtract(keys)
            for key in keys:
                if self._header_cookies[key] <= 0:
                    del self._header_cookies[key]
                    self._stored_header_cookies.pop(key, None)

        await self._expire_cookies(page, unused_cookies)

    async def _expire_cookies(self, page: Page, cookies: list[PlaywrightCookieParam]) -> None:
        """Remove the cookies from the browser.

        An expired cookie replaces the stored one, which removes it. `BrowserContext.clear_cookies` is not used, since
        it removes all the cookies and adds the rest back, so other pages could send a request without their cookies.
        """
        if cookies:
            await self._update_cookies(
                page, [PlaywrightCookieParam(**{**cookie, 'expires': 1.0}) for cookie in cookies]
            )

    def _get_header_cookie_key(self, page: Page, cookie: PlaywrightCookieParam) -> tuple[BrowserContext, str, str, str]:
        return page.context, cookie.get('name', ''), cookie.get('value', ''), cookie.get('domain', '')

    def _is_header_cookie(self, page: Page, cookie: PlaywrightCookieParam) -> bool:
        """Check whether a browser cookie is an unchanged one from the `Cookie` header of a request in progress."""
        key = self._get_header_cookie_key(page, cookie)
        if key not in self._header_cookies or cookie.get('path') != '/':
            return False
        # The server can send the same value again with other attributes, which changes the cookie.
        cookie_items = frozenset(cookie.items())
        return self._stored_header_cookies.get(key, cookie_items) == cookie_items


def _applies_to_host(cookie: PlaywrightCookieParam, host: str) -> bool:
    """Check whether the browser sends the cookie to the host, on some path at least."""
    domain = cookie.get('domain', '')
    return domain == host or (domain.startswith('.') and f'.{host}'.endswith(domain))


def _parse_cookie_header(header: str) -> dict[str, str]:
    """Parse a `Cookie` request header into cookie values by name, skipping the parts without a name."""
    pairs = (part.partition('=') for part in header.split(';'))
    return {name.strip(): value.strip() for name, separator, value in pairs if separator and name.strip()}


class _PlaywrightCrawlerAdditionalOptions(TypedDict):
    """Additional arguments for the `PlaywrightCrawler` constructor.

    It is intended for typing forwarded `__init__` arguments in the subclasses.
    All arguments are `BasicCrawlerOptions` + `_PlaywrightCrawlerAdditionalOptions`
    """

    browser_pool: NotRequired[BrowserPool]
    """A `BrowserPool` instance to be used for launching the browsers and getting pages. Keep it open with `async with`
    until every crawler using it has finished."""

    browser_type: NotRequired[BrowserType]
    """The type of browser to launch:
    - 'chromium', 'firefox', 'webkit': Use Playwright-managed browsers
    - 'chrome': Use your locally installed Google Chrome browser. Requires Google Chrome to be installed on the system.
    This option should not be used if `browser_pool` is provided."""

    browser_launch_options: NotRequired[Mapping[str, Any]]
    """Keyword arguments to pass to the browser launch method. These options are provided
    directly to Playwright's `browser_type.launch` method. For more details, refer to the Playwright
    documentation: https://playwright.dev/python/docs/api/class-browsertype#browser-type-launch.
    This option should not be used if `browser_pool` is provided."""

    browser_new_context_options: NotRequired[Mapping[str, Any]]
    """Keyword arguments to pass to the browser new context method. These options are provided directly to Playwright's
    `browser.new_context` method. For more details, refer to the Playwright documentation:
    https://playwright.dev/python/docs/api/class-browser#browser-new-context. This option should not be used if
    `browser_pool` is provided."""

    headless: NotRequired[bool]
    """Whether to run the browser in headless mode. This option should not be used if `browser_pool` is provided."""

    navigation_timeout: NotRequired[timedelta]
    """Timeout for navigation (the process between opening a Playwright page and calling the request handler)."""


class PlaywrightCrawlerOptions(
    _PlaywrightCrawlerAdditionalOptions,
    BasicCrawlerOptions[TCrawlingContext, TStatisticsState],
    Generic[TCrawlingContext, TStatisticsState],
):
    """Arguments for the `AbstractHttpCrawler` constructor.

    It is intended for typing forwarded `__init__` arguments in the subclasses.
    """

    # Kept out of `_PlaywrightCrawlerAdditionalOptions`, since `AdaptivePlaywrightCrawler` passes those to its browser
    # sub-crawler only. It takes `save_response_cookies` as its own argument and passes it to both sub-crawlers.
    save_response_cookies: NotRequired[bool]
    """Whether to save the cookies of the page and the robots.txt responses to the session."""
