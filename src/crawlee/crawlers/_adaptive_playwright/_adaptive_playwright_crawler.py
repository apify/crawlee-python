from __future__ import annotations

import dataclasses
import inspect
import logging
from collections.abc import Awaitable, Callable, Coroutine
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass, field
from random import random
from typing import TYPE_CHECKING, Any, Generic, NotRequired, Self, TypedDict, cast, get_args

from bs4 import BeautifulSoup, Tag
from parsel import Selector
from typing_extensions import TypeVar, override

from crawlee._types import BasicCrawlingContext, ConcurrencySettings, JsonSerializable
from crawlee._utils.docs import docs_group
from crawlee._utils.ids import validate_id
from crawlee._utils.wait import wait_for_extendable
from crawlee.crawlers import (
    AbstractHttpCrawler,
    AbstractHttpParser,
    BasicCrawler,
    BeautifulSoupParserType,
    HttpCrawlingContext,
    ParsedHttpCrawlingContext,
    PlaywrightCrawler,
    PlaywrightCrawlingContext,
    PlaywrightPostNavCrawlingContext,
    PlaywrightPreNavCrawlingContext,
)
from crawlee.crawlers._beautifulsoup._beautifulsoup_parser import BeautifulSoupParser
from crawlee.crawlers._parsel._parsel_parser import ParselParser
from crawlee.crawlers._playwright._playwright_crawler import _PlaywrightCrawlerAdditionalOptions
from crawlee.errors import (
    ContextPipelineInitializationError,
    ContextPipelineInterruptedError,
    HttpStatusCodeError,
    MissingRouteError,
    ProxyError,
    RequestHandlerError,
    RequestThrottledError,
    SessionError,
    UserDefinedErrorHandlerError,
)
from crawlee.statistics import Statistics, StatisticsState
from crawlee.storages._transaction import StorageTransaction, active_storage_transaction

from ._adaptive_playwright_crawler_statistics import AdaptivePlaywrightCrawlerStatisticState
from ._adaptive_playwright_crawling_context import (
    AdaptiveContextError,
    AdaptivePlaywrightCrawlingContext,
    AdaptivePlaywrightPostNavCrawlingContext,
    AdaptivePlaywrightPreNavCrawlingContext,
)
from ._rendering_type_predictor import DefaultRenderingTypePredictor, RenderingType, RenderingTypePredictor
from ._result_comparator import AdaptiveResultContext, create_default_comparator

if TYPE_CHECKING:
    from collections.abc import Iterable, MutableMapping
    from datetime import timedelta
    from types import TracebackType
    from typing import Unpack

    from crawlee import Request
    from crawlee._types import SkippedReason, UseStateFunction
    from crawlee.crawlers._abstract_http._abstract_http_crawler import HttpCrawlerOptions
    from crawlee.crawlers._basic._basic_crawler import _BasicCrawlerOptions
    from crawlee.http_clients import IHttpClient
    from crawlee.storages import StorageTransactionView


class _StaticCrawlerAdditionalOptions(TypedDict):
    """Additional arguments for the static `AbstractHttpCrawler` sub-crawler.

    A value set here replaces the shared value of the same option for the static sub-crawler, and the two are not
    merged. For example, a shared `ignore_http_error_status_codes=[500]` and a static `[404]` make the static
    sub-crawler ignore only `404`.
    """

    navigation_timeout: NotRequired[timedelta | None]
    """Timeout for the HTTP request."""

    http_client: NotRequired[IHttpClient]
    """HTTP client the static sub-crawler uses to fetch pages. `context.send_request` uses the shared `http_client`."""

    ignore_http_error_status_codes: NotRequired[Iterable[int]]
    """HTTP status codes that are typically considered errors but should be treated as successful responses."""

    additional_http_error_status_codes: NotRequired[Iterable[int]]
    """Additional HTTP status codes treated as errors on static attempts, triggering browser fallback."""

    retry_on_blocked: NotRequired[bool]
    """If True, the static sub-crawler attempts to detect blocked requests and fall back to the browser."""


TStaticParseResult = TypeVar('TStaticParseResult')
TStaticSelectResult = TypeVar('TStaticSelectResult')
TStaticCrawlingContext = TypeVar('TStaticCrawlingContext', bound=ParsedHttpCrawlingContext)
TStatisticsState = TypeVar(
    'TStatisticsState',
    bound=AdaptivePlaywrightCrawlerStatisticState,
    default=AdaptivePlaywrightCrawlerStatisticState,
)
TFactoryStatisticsState = TypeVar(
    'TFactoryStatisticsState',
    bound=AdaptivePlaywrightCrawlerStatisticState,
    default=AdaptivePlaywrightCrawlerStatisticState,
)

_run_skipped_requests: ContextVar[list[tuple[Request, SkippedReason]]] = ContextVar('_run_skipped_requests')
"""Requests skipped in the current sub crawler run. They are reported only if the result of the run is committed."""


async def _collect_skipped_request(request: Request, reason: SkippedReason) -> None:
    _run_skipped_requests.get().append((request, reason))


class _NonPersistentStatistics(Statistics):
    """Statistics compliant object that is not supposed to do anything when entering/exiting context.

    To be used in sub crawlers.
    """

    def __init__(self) -> None:
        super().__init__(state_model=StatisticsState, persistence_enabled=False)

    async def __aenter__(self) -> Self:
        self._active = True
        await self._state.initialize()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        self._active = False


@docs_group('Crawlers')
class AdaptivePlaywrightCrawler(
    BasicCrawler[AdaptivePlaywrightCrawlingContext, TStatisticsState],
    Generic[TStaticCrawlingContext, TStaticParseResult, TStaticSelectResult, TStatisticsState],
):
    """An adaptive web crawler capable of using both static HTTP request based crawling and browser based crawling.

    It uses a more limited crawling context interface so that it is able to switch to HTTP-only crawling when it detects
    that it may bring a performance benefit.
    It uses specific implementation of `AbstractHttpCrawler` and `PlaywrightCrawler`.

    ### Usage
    ```python
    from crawlee.crawlers import AdaptivePlaywrightCrawler, AdaptivePlaywrightCrawlingContext

    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        max_requests_per_crawl=10,  # Limit the max requests per crawl.
        playwright_crawler_specific_kwargs={'browser_type': 'chromium'},
    )

    @crawler.router.default_handler
    async def request_handler_for_label(context: AdaptivePlaywrightCrawlingContext) -> None:
        # Do some processing using `parsed_content`
        context.log.info(context.parsed_content.title)

        # Locate element h2 within 5 seconds
        h2 = await context.query_selector_one('h2', timeout=timedelta(milliseconds=5000))
        # Do stuff with element found by the selector
        context.log.info(h2)

        # Find more links and enqueue them.
        await context.enqueue_links()
        # Save some data.
        await context.push_data({'Visited url': context.request.url})

    await crawler.run(['https://crawlee.dev/'])
    ```
    """

    def __init__(
        self,
        *,
        static_parser: AbstractHttpParser[TStaticParseResult, TStaticSelectResult],
        rendering_type_predictor: RenderingTypePredictor | None = None,
        result_checker: Callable[[StorageTransactionView, AdaptiveResultContext], bool] | None = None,
        result_comparator: Callable[[StorageTransactionView, StorageTransactionView, AdaptiveResultContext], bool]
        | None = None,
        static_crawler_specific_kwargs: _StaticCrawlerAdditionalOptions | None = None,
        should_propagate_error: Callable[[Exception, BasicCrawlingContext], Awaitable[bool] | bool] | None = None,
        playwright_crawler_specific_kwargs: _PlaywrightCrawlerAdditionalOptions | None = None,
        save_response_cookies: bool = True,
        statistics: Statistics[TStatisticsState] | None = None,
        ignore_shadow_roots: bool = False,
        ignore_iframes: bool = False,
        **kwargs: Unpack[_BasicCrawlerOptions],
    ) -> None:
        """Initialize a new instance. Recommended way to create instance is to call factory methods.

        Recommended factory methods: `with_beautifulsoup_static_parser`, `with_parsel_static_parser`.

        Args:
            rendering_type_predictor: Object that implements RenderingTypePredictor and is capable of predicting which
                rendering method should be used. If None, then `DefaultRenderingTypePredictor` is used, with the
                crawler's `id` if you pass one, so a crawler created later with the same `id` continues its persisted
                model. Keep a predictor passed in open with `async with` until every crawler using it has finished.
            result_checker: Function that evaluates whether the storage writes of a static sub crawler run are valid.
                Otherwise, the request is processed in the browser.
            result_comparator: Function that compares the storage writes of the static and the browser sub crawler
                runs of a request, and decides whether they are equivalent.
            should_propagate_error: Optional callback called when a static sub-crawler run raises an exception. It
                receives the unwrapped exception (for example `HttpClientStatusCodeError` rather than
                `ContextPipelineInitializationError`) and the crawling context, and may be synchronous or
                asynchronous. If it returns `True`, the error is propagated into normal retry handling instead of
                falling back to the browser sub-crawler. By default, errors fall back to the browser sub-crawler,
                except a pipeline interruption, such as a redirect outside the enqueue strategy, which stops processing
                the request, and a `MissingRouteError`, which fails it. Neither calls `should_propagate_error` or the
                browser sub-crawler.
            static_parser: Implementation of `AbstractHttpParser`. Parser that will be used for static crawling.
            static_crawler_specific_kwargs: `AbstractHttpCrawler` kwargs passed only to the static sub crawler.
            playwright_crawler_specific_kwargs: `PlaywrightCrawler` only kwargs that are passed to the sub crawler.
            save_response_cookies: Whether to save the response cookies to the session, in both the static and the
                browser sub crawler. The option applies to the robots.txt responses too.
            statistics: A custom `Statistics` instance, allowing the use of non-default configuration. Its state model
                is `AdaptivePlaywrightCrawlerStatisticState` or a subclass of it. The crawler enters it on every run, so
                don't enter it yourself.
            ignore_shadow_roots: Leave out the content of open shadow roots when a page crawled in the browser is
                parsed with the static parser, in `parse_with_static_parser`, `wait_for_selector` and the
                `query_selector_*` helpers of the context.
            ignore_iframes: Leave iframes as they are when a page crawled in the browser is parsed with
                `parse_with_static_parser`. Otherwise, each iframe is replaced by a
                `<div class="crawlee-iframe-replacement">` element holding the body of its document. A static run
                can't read the content of iframes, so when the results depend on it, the two runs of a request
                differ, and the page is detected as one that needs the browser. `wait_for_selector` and the
                `query_selector_*` helpers never look into iframes, like the Playwright locators.
            kwargs: Additional keyword arguments to pass to the underlying `BasicCrawler`.

        Raises:
            ValueError: If the state model of `statistics` isn't `AdaptivePlaywrightCrawlerStatisticState` or a subclass
                of it.
        """
        # Adaptive crawling related.
        self.result_checker = result_checker or (lambda _result, _context: True)
        self.result_comparator = result_comparator or create_default_comparator(result_checker)
        self.should_propagate_error = should_propagate_error or (lambda _error, _context: False)

        # How the pages crawled in the browser are parsed with the static parser.
        self._ignore_shadow_roots = ignore_shadow_roots
        self._ignore_iframes = ignore_iframes

        # For the robots.txt files this crawler fetches itself. The sub crawlers get the option below.
        self._save_response_cookies = save_response_cookies

        # Lower the default concurrency for browser crawlers, unless the caller configured it themselves.
        if kwargs.get('concurrency_settings') is None and kwargs.get('concurrency_system') is None:
            kwargs['concurrency_settings'] = ConcurrencySettings(desired_concurrency=1)

        # The crawler counts its own fields in the statistics, which would fail on every request with another model.
        if statistics is not None and not issubclass(statistics.state_model, AdaptivePlaywrightCrawlerStatisticState):
            raise ValueError(
                'The `statistics` of `AdaptivePlaywrightCrawler` must use `AdaptivePlaywrightCrawlerStatisticState` or '
                'a subclass of it as their state model, e.g. '
                '`Statistics(state_model=AdaptivePlaywrightCrawlerStatisticState)`.'
            )

        # Check the `id` before the statistics below do, so the error names the crawler. `BasicCrawler` checks it later.
        crawler_id = kwargs.get('id')
        if crawler_id is not None:
            validate_id(crawler_id, type(self).__name__)

        adaptive_statistics = statistics or cast(
            'Statistics[TStatisticsState]',
            Statistics(
                state_model=AdaptivePlaywrightCrawlerStatisticState,
                periodic_message_logger=kwargs.get('logger')
                or logging.getLogger(f'crawlee.crawlers.{type(self).__name__}'),
                persist_state_kvs_factory=self.get_key_value_store,
                id=crawler_id,
            ),
        )

        # This crawler and both sub crawlers read the same status code options, so a one-shot iterable must survive the
        # first read.
        if (codes := kwargs.get('additional_http_error_status_codes')) is not None:
            kwargs['additional_http_error_status_codes'] = tuple(codes)
        if (codes := kwargs.get('ignore_http_error_status_codes')) is not None:
            kwargs['ignore_http_error_status_codes'] = tuple(codes)
        if (codes := kwargs.get('blocked_status_codes')) is not None:
            kwargs['blocked_status_codes'] = tuple(codes)

        super().__init__(statistics=adaptive_statistics, **kwargs)

        self._rendering_type_predictor = self._own_or_borrow(
            rendering_type_predictor,
            lambda: DefaultRenderingTypePredictor(id=crawler_id, persist_state_kvs_factory=self.get_key_value_store),
        )

        # Sub crawlers related.
        static_crawler_specific_kwargs = static_crawler_specific_kwargs or _StaticCrawlerAdditionalOptions()
        playwright_crawler_specific_kwargs = playwright_crawler_specific_kwargs or _PlaywrightCrawlerAdditionalOptions()

        # The sub crawlers never run, so they would never enter or close defaults of their own. The client of the
        # adaptive crawler already serves `send_request` in their contexts. The sessions of its pool already carry the
        # proxies of `proxy_configuration`.
        kwargs['session_pool'] = self._session_pool
        kwargs['http_client'] = self._http_client
        kwargs.pop('proxy_configuration', None)
        # Not forwarded to the sub crawlers, since an ID may only be held by one live crawler.
        kwargs.pop('id', None)

        # The sub crawlers log under the adaptive crawler's logger, and only errors, since the adaptive crawler reports
        # the outcome of each request itself.
        static_logger = self._logger.getChild('static')
        static_logger.setLevel(logging.ERROR)
        static_crawler_kwargs: HttpCrawlerOptions[ParsedHttpCrawlingContext[TStaticParseResult]] = {
            **kwargs,
            'logger': static_logger,
            'save_response_cookies': save_response_cookies,
            'statistics': self._own_or_borrow(None, _NonPersistentStatistics),
            **static_crawler_specific_kwargs,
        }

        pw_logger = self._logger.getChild('playwright')
        pw_logger.setLevel(logging.ERROR)
        basic_crawler_kwargs_for_pw_crawler: _BasicCrawlerOptions = {**kwargs, 'logger': pw_logger}

        # Initialize sub crawlers to create their pipelines.
        static_crawler_class = AbstractHttpCrawler.create_parsed_http_crawler_class(static_parser=static_parser)

        # The sub crawlers never run themselves, so this crawler enters and exits their statistics. If one of them
        # fails to build, the IDs that this crawler and the sub crawlers built so far hold are freed for a retry.
        sub_crawlers: list[BasicCrawler[Any, Any]] = []
        try:
            static_crawler = static_crawler_class(
                parser=static_parser,
                **static_crawler_kwargs,
            )
            sub_crawlers.append(static_crawler)
            playwright_crawler = PlaywrightCrawler(
                save_response_cookies=save_response_cookies,
                statistics=self._own_or_borrow(None, _NonPersistentStatistics),
                **playwright_crawler_specific_kwargs,
                **basic_crawler_kwargs_for_pw_crawler,
            )
            sub_crawlers.append(playwright_crawler)
        except BaseException:
            self._release_id()
            for sub_crawler in sub_crawlers:
                sub_crawler._release_id()  # noqa: SLF001
            raise

        # Register pre navigation hooks on sub crawlers
        self._pre_navigation_hooks = list[Callable[[AdaptivePlaywrightPreNavCrawlingContext], Awaitable[None]]]()
        self._pre_navigation_hooks_pw_only = list[
            Callable[[AdaptivePlaywrightPreNavCrawlingContext], Awaitable[None]]
        ]()

        async def adaptive_pre_navigation_hook_static(context: BasicCrawlingContext) -> None:
            for hook in self._pre_navigation_hooks:
                await hook(AdaptivePlaywrightPreNavCrawlingContext.from_pre_navigation_context(context))

        async def adaptive_pre_navigation_hook_pw(context: PlaywrightPreNavCrawlingContext) -> None:
            for hook in self._pre_navigation_hooks + self._pre_navigation_hooks_pw_only:
                await hook(AdaptivePlaywrightPreNavCrawlingContext.from_pre_navigation_context(context))

        static_crawler.pre_navigation_hook(adaptive_pre_navigation_hook_static)
        playwright_crawler.pre_navigation_hook(adaptive_pre_navigation_hook_pw)

        # Register post navigation hooks on sub crawlers
        self._post_navigation_hooks = list[Callable[[AdaptivePlaywrightPostNavCrawlingContext], Awaitable[None]]]()
        self._post_navigation_hooks_pw_only = list[
            Callable[[AdaptivePlaywrightPostNavCrawlingContext], Awaitable[None]]
        ]()

        async def adaptive_post_navigation_hook_static(context: HttpCrawlingContext) -> None:
            adaptive_context = await AdaptivePlaywrightPostNavCrawlingContext.from_post_navigation_context(context)
            for hook in self._post_navigation_hooks:
                await hook(adaptive_context)

        async def adaptive_post_navigation_hook_pw(context: PlaywrightPostNavCrawlingContext) -> None:
            adaptive_context = await AdaptivePlaywrightPostNavCrawlingContext.from_post_navigation_context(context)
            for hook in self._post_navigation_hooks + self._post_navigation_hooks_pw_only:
                await hook(adaptive_context)

        static_crawler.post_navigation_hook(adaptive_post_navigation_hook_static)
        playwright_crawler.post_navigation_hook(adaptive_post_navigation_hook_pw)

        # The sub crawlers check links against robots.txt in `enqueue_links`. They share the robots.txt cache of this
        # crawler, so that each file is fetched once, and collect the links they skip in the current sub crawler run.
        for sub_crawler in (static_crawler, playwright_crawler):
            sub_crawler._robots_txt_file_cache = self._robots_txt_file_cache  # noqa: SLF001
            sub_crawler._robots_txt_lock = self._robots_txt_lock  # noqa: SLF001
            sub_crawler.on_skipped_request(_collect_skipped_request)

        # An HTTP client passed only for the static sub crawler is the caller's to enter, like any other passed object.
        self._own_or_borrow(
            static_crawler_specific_kwargs.get('http_client', self._http_client),
            lambda: self._http_client,
        )
        # The default pool is the one the browser sub crawler built.
        self._own_or_borrow(
            playwright_crawler_specific_kwargs.get('browser_pool'),
            lambda: playwright_crawler._browser_pool,  # noqa: SLF001 # Intentional access to private member.
        )

        # Sub crawler pipeline related
        self._pw_context_pipeline = playwright_crawler._context_pipeline  # noqa:SLF001  # Intentional access to private member.
        self._static_context_pipeline = static_crawler._context_pipeline  # noqa:SLF001  # Intentional access to private member.
        self._static_parser = static_parser
        self._sub_crawlers = (static_crawler, playwright_crawler)

    @property
    def rendering_type_predictor(self) -> RenderingTypePredictor:
        """The predictor that decides which sub crawler processes a request."""
        return self._rendering_type_predictor

    @override
    async def destroy(self) -> None:
        await super().destroy()
        for sub_crawler in self._sub_crawlers:
            await sub_crawler.destroy()

    @classmethod
    def with_beautifulsoup_static_parser(
        cls,
        *,
        rendering_type_predictor: RenderingTypePredictor | None = None,
        result_checker: Callable[[StorageTransactionView, AdaptiveResultContext], bool] | None = None,
        result_comparator: Callable[[StorageTransactionView, StorageTransactionView, AdaptiveResultContext], bool]
        | None = None,
        should_propagate_error: Callable[[Exception, BasicCrawlingContext], Awaitable[bool] | bool] | None = None,
        parser_type: BeautifulSoupParserType = 'lxml',
        playwright_crawler_specific_kwargs: _PlaywrightCrawlerAdditionalOptions | None = None,
        save_response_cookies: bool = True,
        statistics: Statistics[TFactoryStatisticsState] | None = None,
        static_crawler_specific_kwargs: _StaticCrawlerAdditionalOptions | None = None,
        ignore_shadow_roots: bool = False,
        ignore_iframes: bool = False,
        **kwargs: Unpack[_BasicCrawlerOptions],
    ) -> AdaptivePlaywrightCrawler[
        ParsedHttpCrawlingContext[BeautifulSoup], BeautifulSoup, Tag, TFactoryStatisticsState
    ]:
        """Create `AdaptivePlaywrightCrawler` that uses `BeautifulSoup` for parsing static content."""
        return AdaptivePlaywrightCrawler[
            ParsedHttpCrawlingContext[BeautifulSoup], BeautifulSoup, Tag, TFactoryStatisticsState
        ](
            rendering_type_predictor=rendering_type_predictor,
            result_checker=result_checker,
            result_comparator=result_comparator,
            should_propagate_error=should_propagate_error,
            static_parser=BeautifulSoupParser(parser=parser_type),
            static_crawler_specific_kwargs=static_crawler_specific_kwargs,
            playwright_crawler_specific_kwargs=playwright_crawler_specific_kwargs,
            save_response_cookies=save_response_cookies,
            statistics=statistics,
            ignore_shadow_roots=ignore_shadow_roots,
            ignore_iframes=ignore_iframes,
            **kwargs,
        )

    @classmethod
    def with_parsel_static_parser(
        cls,
        *,
        rendering_type_predictor: RenderingTypePredictor | None = None,
        result_checker: Callable[[StorageTransactionView, AdaptiveResultContext], bool] | None = None,
        result_comparator: Callable[[StorageTransactionView, StorageTransactionView, AdaptiveResultContext], bool]
        | None = None,
        should_propagate_error: Callable[[Exception, BasicCrawlingContext], Awaitable[bool] | bool] | None = None,
        playwright_crawler_specific_kwargs: _PlaywrightCrawlerAdditionalOptions | None = None,
        save_response_cookies: bool = True,
        statistics: Statistics[TFactoryStatisticsState] | None = None,
        static_crawler_specific_kwargs: _StaticCrawlerAdditionalOptions | None = None,
        ignore_shadow_roots: bool = False,
        ignore_iframes: bool = False,
        **kwargs: Unpack[_BasicCrawlerOptions],
    ) -> AdaptivePlaywrightCrawler[ParsedHttpCrawlingContext[Selector], Selector, Selector, TFactoryStatisticsState]:
        """Create `AdaptivePlaywrightCrawler` that uses `Parsel` for parsing static content."""
        return AdaptivePlaywrightCrawler[
            ParsedHttpCrawlingContext[Selector], Selector, Selector, TFactoryStatisticsState
        ](
            rendering_type_predictor=rendering_type_predictor,
            result_checker=result_checker,
            result_comparator=result_comparator,
            should_propagate_error=should_propagate_error,
            static_parser=ParselParser(),
            static_crawler_specific_kwargs=static_crawler_specific_kwargs,
            playwright_crawler_specific_kwargs=playwright_crawler_specific_kwargs,
            save_response_cookies=save_response_cookies,
            statistics=statistics,
            ignore_shadow_roots=ignore_shadow_roots,
            ignore_iframes=ignore_iframes,
            **kwargs,
        )

    async def _report_skipped_requests(
        self, context: BasicCrawlingContext, skipped_requests: list[tuple[Request, SkippedReason]]
    ) -> None:
        """Report the requests skipped by the sub crawler run whose result is committed."""
        try:
            for request, reason in skipped_requests:
                await self._handle_skipped_request(request, reason)
        except UserDefinedErrorHandlerError as e:
            # Other crawlers call the callback inside the request handler, where its error fails the handler.
            raise RequestHandlerError(e, context) from e

    @override
    def _get_max_processing_time(self) -> timedelta:
        # A request can run both sub crawlers one after another, each under the request handler timeout, which also
        # covers its navigation.
        return 2 * super()._get_max_processing_time()

    async def _crawl_one(
        self,
        rendering_type: RenderingType,
        context: BasicCrawlingContext,
        use_state: UseStateFunction | None = None,
    ) -> SubCrawlerRun:
        """Perform a one request crawl with specific context pipeline and return `SubCrawlerRun`.

        `SubCrawlerRun` contains either the storage transaction of the crawl or the exception that was thrown during the
        crawl. Sub crawler pipeline call is dynamically created based on the `rendering_type`.
        A new context is created from passed `context` and `use_state` and is passed to sub crawler pipeline. The
        original `request` is shared, so its mutations persist. Only the storage writes and the skipped requests are
        isolated per sub crawler.
        """
        # Each sub crawler run records its storage writes, the added requests included, in a transaction of its own. The
        # caller hands the writes of the run it picks over to the transaction of the request.
        transaction = StorageTransaction(defer_request_queue_adds=True)
        run_context = dataclasses.replace(context, use_state=use_state or context.use_state)
        skipped_requests: list[tuple[Request, SkippedReason]] = []
        token = _run_skipped_requests.set(skipped_requests)

        request_handler_timeout = self._resolve_request_handler_timeout(context.request.label)
        try:
            with transaction.activate():
                await wait_for_extendable(
                    lambda: self._pipeline_call_factory(rendering_type=rendering_type, run_context=run_context),
                    timeout=request_handler_timeout,
                    timeout_message=lambda timeout: (
                        f'{rendering_type=!s} timed out after {timeout.total_seconds()} seconds'
                    ),
                )
            return SubCrawlerRun(transaction=transaction, skipped_requests=skipped_requests)
        except Exception as e:
            return SubCrawlerRun(exception=e)
        finally:
            _run_skipped_requests.reset(token)

    def _pipeline_call_factory(
        self, rendering_type: RenderingType, run_context: BasicCrawlingContext
    ) -> Coroutine[Any, Any, None]:
        """Create sub crawler pipeline call."""
        if rendering_type == 'static':

            async def from_static_pipeline_to_top_router(
                context: ParsedHttpCrawlingContext[TStaticParseResult],
            ) -> None:
                adaptive_crawling_context = AdaptivePlaywrightCrawlingContext.from_parsed_http_crawling_context(
                    context=context, parser=self._static_parser
                )
                await self.router(adaptive_crawling_context)

            return self._static_context_pipeline(run_context, from_static_pipeline_to_top_router)

        if rendering_type == 'client only':

            async def from_pw_pipeline_to_top_router(context: PlaywrightCrawlingContext) -> None:
                adaptive_crawling_context = await AdaptivePlaywrightCrawlingContext.from_playwright_crawling_context(
                    context=context,
                    parser=self._static_parser,
                    ignore_shadow_roots=self._ignore_shadow_roots,
                    ignore_iframes=self._ignore_iframes,
                )
                await self.router(adaptive_crawling_context)

            return self._pw_context_pipeline(run_context, from_pw_pipeline_to_top_router)

        raise RuntimeError(
            f'Not a valid rendering type. Must be one of the following: {", ".join(get_args(RenderingType))}'
        )

    @override
    async def _run_request_handler(self, context: BasicCrawlingContext) -> None:
        """Override BasicCrawler method that delegates request processing to sub crawlers.

        To decide which sub crawler should process the request it runs `rendering_type_predictor`.
        To check if results are valid it uses `result_checker`.
        To compare results of both sub crawlers it uses `result_comparator`.

        Reference implementation: https://github.com/apify/crawlee/blob/master/packages/playwright-crawler/src/internals/adaptive-playwright-crawler.ts
        """
        runs: list[SubCrawlerRun] = []
        try:
            await self._run_sub_crawlers(context, runs)
        finally:
            # The writes of a run that isn't handed over to the request are dropped. The runs whose writes were handed
            # over are no longer open, so the rollback leaves them alone.
            for run in runs:
                if run.transaction is not None:
                    run.transaction.rollback()

    async def _run_sub_crawlers(self, context: BasicCrawlingContext, runs: list[SubCrawlerRun]) -> None:
        """Run the sub crawlers for the request, and add each run to `runs`."""
        rendering_type_prediction = self.rendering_type_predictor.predict(context.request)
        should_detect_rendering_type = random() < rendering_type_prediction.detection_probability_recommendation
        result_context = AdaptiveResultContext(request=context.request)

        if not should_detect_rendering_type:
            self.log.debug(
                'Predicted rendering type %s for %s', rendering_type_prediction.rendering_type, context.request.url
            )
            if rendering_type_prediction.rendering_type == 'static':
                context.log.debug('Running static request for %s', context.request.url)
                self.track_http_only_request_handler_runs()

                static_run = await self._crawl_one(rendering_type='static', context=context)
                runs.append(static_run)
                if static_run.transaction and self.result_checker(static_run.transaction.view(), result_context):
                    self._take_over_writes(static_run.transaction)
                    await self._report_skipped_requests(context, static_run.skipped_requests)
                    return
                if static_run.exception is not None:
                    actual_error = (
                        static_run.exception.wrapped_exception
                        if isinstance(static_run.exception, (ContextPipelineInitializationError, RequestHandlerError))
                        else static_run.exception
                    )
                    # The browser would hit the same rate-limited domain, so let the crawler defer the request.
                    if isinstance(actual_error, RequestThrottledError) and await self._report_rate_limit(
                        context.request, actual_error
                    ):
                        raise static_run.exception
                    if isinstance(actual_error, ContextPipelineInterruptedError):
                        raise static_run.exception
                    # The browser run uses the same router and label, so it would find no route either.
                    if isinstance(actual_error, MissingRouteError):
                        raise static_run.exception
                    try:
                        should_propagate = self.should_propagate_error(actual_error, context)
                        if inspect.isawaitable(should_propagate):
                            should_propagate = await should_propagate
                    except Exception as e:
                        raise RequestHandlerError(e, context) from e
                    if should_propagate:
                        raise static_run.exception
                    context.log.error(
                        'Static crawler: failed for %s', context.request.url, exc_info=static_run.exception
                    )
                else:
                    context.log.warning('Static crawler: returned a suspicious result for %s', context.request.url)
                    self.track_rendering_type_mispredictions()

        context.log.debug('Running browser request handler for %s', context.request.url)

        # The static crawl performed only to evaluate rendering type detection gets a copy of the state from the first
        # `use_state` call of the browser crawl. Both crawls run with the same conditions and the static crawl can't
        # modify the state.
        initial_state_copy: MutableMapping[str, JsonSerializable] | None = None

        async def use_state_and_copy(
            default_value: MutableMapping[str, JsonSerializable] | None = None,
        ) -> MutableMapping[str, JsonSerializable]:
            nonlocal initial_state_copy
            state = await context.use_state(default_value)
            if initial_state_copy is None:
                initial_state_copy = deepcopy(state)
            return state

        async def use_initial_state_copy(
            default_value: MutableMapping[str, JsonSerializable] | None = None,
        ) -> MutableMapping[str, JsonSerializable]:
            nonlocal initial_state_copy
            if initial_state_copy is None:
                initial_state_copy = deepcopy(await context.use_state(default_value))
            return initial_state_copy

        pw_run = await self._crawl_one(
            'client only', context=context, use_state=use_state_and_copy if should_detect_rendering_type else None
        )
        runs.append(pw_run)
        self.track_browser_request_handler_runs()

        if pw_run.exception is not None:
            raise pw_run.exception

        if pw_run.transaction:
            if should_detect_rendering_type:
                # The static run only serves the detection, so its writes are never handed over.
                static_run = await self._crawl_one('static', context=context, use_state=use_initial_state_copy)
                runs.append(static_run)
                if static_run.exception is not None and _is_inconclusive_static_failure(static_run.exception):
                    context.log.warning(
                        'Static crawler failed during rendering type detection for %s, '
                        'the rendering type is not stored',
                        context.request.url,
                        exc_info=static_run.exception,
                    )
                else:
                    detection_result: RenderingType
                    if static_run.transaction and self.result_comparator(
                        static_run.transaction.view(), pw_run.transaction.view(), result_context
                    ):
                        detection_result = 'static'
                    else:
                        detection_result = 'client only'

                    context.log.debug('Detected rendering type %s for %s', detection_result, context.request.url)
                    self.rendering_type_predictor.store_result(context.request, detection_result)

            self._take_over_writes(pw_run.transaction)
            await self._report_skipped_requests(context, pw_run.skipped_requests)

    @staticmethod
    def _take_over_writes(run_transaction: StorageTransaction) -> None:
        """Hand the storage writes of a sub crawler run over to the storage transaction of the request."""
        request_transaction = active_storage_transaction()
        if request_transaction is None:
            raise RuntimeError('The request is processed outside of a storage transaction.')
        request_transaction.absorb(run_transaction)

    def pre_navigation_hook(
        self,
        hook: Callable[[AdaptivePlaywrightPreNavCrawlingContext], Awaitable[None]] | None = None,
        *,
        playwright_only: bool = False,
    ) -> Callable[[Callable[[AdaptivePlaywrightPreNavCrawlingContext], Awaitable[None]]], None]:
        """Pre navigation hooks for adaptive crawler are delegated to sub crawlers.

        Optionally parametrized decorator.
        Hooks are wrapped in context that handles possibly missing `page` object by raising `AdaptiveContextError`.
        """

        def register_hooks(hook: Callable[[AdaptivePlaywrightPreNavCrawlingContext], Awaitable[None]]) -> None:
            if playwright_only:
                self._pre_navigation_hooks_pw_only.append(hook)
            else:
                self._pre_navigation_hooks.append(hook)

        # No parameter in decorator. Execute directly.
        if hook:
            register_hooks(hook)

        # Return parametrized decorator that will be executed through decorator syntax if called with parameter.
        return register_hooks

    def post_navigation_hook(
        self,
        hook: Callable[[AdaptivePlaywrightPostNavCrawlingContext], Awaitable[None]] | None = None,
        *,
        playwright_only: bool = False,
    ) -> Callable[[Callable[[AdaptivePlaywrightPostNavCrawlingContext], Awaitable[None]]], None]:
        """Post navigation hooks for adaptive crawler are delegated to sub crawlers.

        Optionally parametrized decorator.
        Hooks are wrapped in context that handles possibly missing `page` and `response` objects by raising
        `AdaptiveContextError`.
        """

        def register_hooks(hook: Callable[[AdaptivePlaywrightPostNavCrawlingContext], Awaitable[None]]) -> None:
            if playwright_only:
                self._post_navigation_hooks_pw_only.append(hook)
            else:
                self._post_navigation_hooks.append(hook)

        # No parameter in decorator. Execute directly.
        if hook:
            register_hooks(hook)

        # Return parametrized decorator that will be executed through decorator syntax if called with parameter.
        return register_hooks

    def track_http_only_request_handler_runs(self) -> None:
        self.statistics.state.http_only_request_handler_runs += 1

    def track_browser_request_handler_runs(self) -> None:
        self.statistics.state.browser_request_handler_runs += 1

    def track_rendering_type_mispredictions(self) -> None:
        self.statistics.state.rendering_type_mispredictions += 1


def _is_inconclusive_static_failure(exception: Exception) -> bool:
    """Tell whether a failed static run says nothing about whether the page needs a browser.

    A static run that could not fetch or prepare the page (a connection error, a proxy error, a 429 recorded by a
    `ThrottlingRequestManager`) or that timed out is inconclusive. A blocked session (including a 429 without a
    `ThrottlingRequestManager`, which the browser may get past on a retry), an error status code, a hook accessing the
    browser, or an exception raised by the request handler is evidence that the page needs a browser.
    """
    if isinstance(exception, ContextPipelineInitializationError):
        error = exception.wrapped_exception
        # `ProxyError` is a `SessionError` too, but it doesn't mean that the session is blocked.
        return isinstance(error, ProxyError) or not isinstance(
            error, (SessionError, HttpStatusCodeError, AdaptiveContextError)
        )

    if isinstance(exception, RequestHandlerError):
        return isinstance(exception.wrapped_exception, ProxyError)

    return isinstance(exception, TimeoutError)


@dataclass(frozen=True)
class SubCrawlerRun:
    transaction: StorageTransaction | None = None
    exception: Exception | None = None
    skipped_requests: list[tuple[Request, SkippedReason]] = field(default_factory=list)
