# Inspiration: https://github.com/apify/crawlee/blob/v3.7.3/packages/basic-crawler/src/internals/basic-crawler.ts

from __future__ import annotations

import asyncio
import logging
import os
import signal
import sys
import threading
import traceback
from asyncio import CancelledError
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Sequence
from contextlib import AsyncExitStack, nullcontext, suppress
from dataclasses import dataclass
from datetime import timedelta
from functools import cached_property, partial
from http import HTTPStatus
from io import StringIO
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Generic, Literal, NotRequired, ParamSpec, Self, TypedDict, Unpack, cast

from cachetools import LRUCache
from typing_extensions import TypeVar
from yarl import URL

from crawlee._log_config import configure_logger, string_to_log_level
from crawlee._request import CrawlingRequest, Request, RequestOptions, RequestState
from crawlee._types import (
    BasicCrawlingContext,
    EnqueueLinksKwargs,
    ExportDataCsvKwargs,
    ExportDataJsonKwargs,
    ExportDataKwargs,
    HttpHeaders,
    HttpPayload,
    LogLevel,
    SendRequestFunction,
    SkippedReason,
)
from crawlee._utils.context import ICollaborator
from crawlee._utils.docs import docs_group
from crawlee._utils.file import atomic_write, export_csv_to_stream, export_json_to_stream
from crawlee._utils.globs import check_url_patterns
from crawlee._utils.http import parse_retry_after_header
from crawlee._utils.ids import validate_id
from crawlee._utils.log import LoggerOnce, request_log_extra
from crawlee._utils.recurring_task import RecurringTask
from crawlee._utils.robots import RobotsTxtFile
from crawlee._utils.time import context_without_active_timeouts, extend_active_timeouts, format_duration
from crawlee._utils.urls import UNSUPPORTED_SCHEME_MESSAGE, convert_to_absolute_url, filter_url, is_url_absolute
from crawlee._utils.wait import as_error_unless_cancelled, wait_for, wait_for_all_tasks_to_finish, wait_for_extendable
from crawlee._utils.web import is_status_code_client_error, is_status_code_server_error
from crawlee.autoscaling import ConcurrencyConsumer, ConcurrencySystem
from crawlee.errors import (
    ContextPipelineFinalizationError,
    ContextPipelineInitializationError,
    ContextPipelineInterruptedError,
    CriticalError,
    DownloadStartedError,
    HttpClientStatusCodeError,
    HttpStatusCodeError,
    MissingRouteError,
    NonRetryableError,
    PersistentRateLimitError,
    RequestCollisionError,
    RequestHandlerError,
    RequestThrottledError,
    RetryRequestError,
    SessionError,
    UserDefinedErrorHandlerError,
    UserHandlerTimeoutError,
)
from crawlee.events._types import Event, EventPersistStateData, EventStatusMessageData
from crawlee.http_clients import ImpitHttpClient
from crawlee.request_loaders import AddRequestsResult, MinIntervalSignal, RateLimitedSignal
from crawlee.router import Router
from crawlee.sessions import Session, SessionCookies, SessionPool
from crawlee.statistics import Statistics, StatisticsState
from crawlee.storages import Dataset, KeyValueStore, RequestQueue, StorageWritePolicy, direct_storage_access
from crawlee.storages._transaction import StorageTransaction

from ._context_pipeline import ContextPipeline
from ._crawler_run import CrawlerRun
from ._logging_utils import (
    get_one_line_error_summary_if_possible,
    reduce_asyncio_timeout_error_to_relevant_traceback_parts,
)
from ._service_scope import _ServiceScopedCrawler

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, MutableMapping
    from types import TracebackType

    from crawlee import RequestTransformAction
    from crawlee._types import (
        ConcurrencySettings,
        DeferredCleanupCallback,
        EnqueueLinksFunction,
        ExtendTimeoutFunction,
        ExtractLinksFunction,
        GetDataKwargs,
        HttpMethod,
        JsonSerializable,
        PushDataKwargs,
    )
    from crawlee.autoscaling._types import IConcurrencySystem
    from crawlee.configuration import Configuration
    from crawlee.http_clients import HttpResponse
    from crawlee.http_clients._types import IHttpClient
    from crawlee.proxy_configuration import IProxyConfiguration, ProxyInfo
    from crawlee.request_loaders import RequestManager
    from crawlee.sessions._types import ISession, ISessionPool
    from crawlee.statistics import FinalStatistics
    from crawlee.storage_backends import StorageBackend
    from crawlee.storage_backends.models import DatasetItemsListPage

TCrawlingContext = TypeVar('TCrawlingContext', bound=BasicCrawlingContext, default=BasicCrawlingContext)
TStatisticsState = TypeVar('TStatisticsState', bound=StatisticsState, default=StatisticsState)
TRequestIterator = TypeVar('TRequestIterator', bound=str | CrawlingRequest)
TParams = ParamSpec('TParams')
TCollaborator = TypeVar('TCollaborator', bound=ICollaborator)

ErrorHandler = Callable[[TCrawlingContext, Exception], Awaitable[None]]
FailedRequestHandler = Callable[[TCrawlingContext, Exception], Awaitable[None]]
SkippedRequestCallback = Callable[[Request, SkippedReason], Awaitable[None]]


class _BasicCrawlerOptions(TypedDict):
    """Non-generic options the `BasicCrawler` constructor."""

    configuration: NotRequired[Configuration]
    """The `Configuration` instance. Some of its properties are used as defaults for the crawler."""

    storage_backend: NotRequired[StorageBackend]
    """The storage backend for managing storages for the crawler and all its components."""

    request_manager: NotRequired[RequestManager]
    """Manager of requests that should be processed by the crawler."""

    session_pool: NotRequired[ISessionPool]
    """A custom `SessionPool` instance, allowing the use of non-default configuration, or another implementation of
    `ISessionPool`. Keep it open with `async with` until every crawler using it has finished."""

    proxy_configuration: NotRequired[IProxyConfiguration | None]
    """A `ProxyConfiguration`, or another implementation of `IProxyConfiguration`, that assigns proxies to the sessions
    of the crawler's default session pool. With a custom `session_pool`, pass it to the pool instead."""

    http_client: NotRequired[IHttpClient]
    """A `BaseHttpClient` subclass, or another HTTP client implementation, used for navigation in HTTP crawlers, for
    robots.txt and by `BasicCrawlingContext.send_request`. Keep it open with `async with` until every crawler using it
    has finished. Without one, the crawler opens an `ImpitHttpClient` with `client_cache_size` set to the
    `max_pool_size` of the session pool."""

    max_request_retries: NotRequired[int]
    """Specifies the maximum number of retries allowed for a request if its processing fails.
    This includes retries due to navigation errors, session and proxy errors, or errors thrown from user-supplied
    functions (`request_handler`, `pre_navigation_hooks` etc.). A `RetryRequestError` retries the request even past
    this limit."""

    max_requests_per_crawl: NotRequired[int | None]
    """Maximum number of pages to open during a crawl. The crawl stops upon reaching this limit.
    Setting this value can help avoid infinite loops in misconfigured crawlers. `None` means no limit.
    Due to concurrency settings, the actual number of pages visited may slightly exceed this value. The limit counts
    the requests in the statistics, so it includes earlier runs and other crawlers that share the statistics. Adding
    requests stops at the limit too, counting the pending requests and, once a run has loaded the statistics, those in
    them. The requests over it go to the `on_skipped_request` callback with the `limit` reason and aren't added later.
    Adds that run at the same time can together go over the limit, and requests that a request loader hasn't read yet
    don't count."""

    max_crawl_depth: NotRequired[int | None]
    """Specifies the maximum crawl depth. If set, the crawler will stop processing links beyond this depth.
    The crawl depth starts at 0 for initial requests and increases with each subsequent level of links.
    Requests at the maximum depth will still be processed, but no new links will be enqueued from those requests.
    If not set, crawling continues without depth restrictions.
    """

    retry_on_blocked: NotRequired[bool]
    """If True, the crawler attempts to bypass bot protections automatically."""

    concurrency_settings: NotRequired[ConcurrencySettings]
    """Settings to fine-tune concurrency levels."""

    concurrency_system: NotRequired[IConcurrencySystem]
    """A concurrency system to use instead of the default one, e.g. one shared between crawlers to cap their combined
    concurrency. Keep it open with `async with` until every crawler using it has finished. Cannot be combined with
    `concurrency_settings`."""

    request_handler_timeout: NotRequired[timedelta]
    """Maximum duration allowed for a single request handler to run. A router handler can override it."""

    abort_on_error: NotRequired[bool]
    """If True, the crawler stops immediately when processing any request fails, such as with an error in the request
    handler or in storing its results.
    """

    configure_logging: NotRequired[bool]
    """If True, the crawler will set up logging infrastructure automatically, unless the root logger already has
    handlers configured by the host application."""

    logger: NotRequired[logging.Logger]
    """The logger the crawler and its components log to. Defaults to `crawlee.crawlers.<crawler class name>`."""

    statistics_log_format: NotRequired[Literal['table', 'inline']]
    """If 'table', displays crawler statistics as formatted tables in logs. If 'inline', outputs statistics as plain
    text log messages.
    """

    keep_alive: NotRequired[bool]
    """Flag that can keep crawler running even when there are no requests in queue."""

    additional_http_error_status_codes: NotRequired[Iterable[int]]
    """Additional HTTP status codes to treat as errors, triggering automatic retries when encountered."""

    ignore_http_error_status_codes: NotRequired[Iterable[int]]
    """HTTP status codes that are typically considered errors but should be treated as successful responses."""

    blocked_status_codes: NotRequired[Iterable[int]]
    """HTTP status codes that mean the website blocked the session. With `retry_on_blocked`, such a response retires the
    session and the request is retried with another one. Defaults to 401, 403 and 429."""

    respect_robots_txt_file: NotRequired[bool]
    """If set to `True`, the crawler will automatically try to fetch the robots.txt file for each domain,
    and skip those that are not allowed. This also prevents disallowed URLs to be added via `EnqueueLinksFunction`."""

    transactional_storage: NotRequired[bool | StorageWritePolicy]
    """Whether the crawler records the storage writes of each request in a storage transaction, stores them once the
    request handler succeeds and drops them when it fails. With `False`, the writes go to the storages right away. A
    `StorageWritePolicy` keeps the transactions and sets when the requests added in the request handler go to the RQ."""

    status_message_logging_interval: NotRequired[timedelta]
    """Interval for logging the crawler status messages."""

    status_message_callback: NotRequired[
        Callable[[StatisticsState, StatisticsState | None, str], Awaitable[str | None]]
    ]
    """Allows overriding the default status message. The default status message is provided in the parameters.
    Returning `None` suppresses the status message."""

    id: NotRequired[str]
    """Identifier of the crawler. The crawler keeps its `use_state` state under it, every crawler but the first uses it
    in the alias of its default request queue, and the crawler passes it to the default statistics and session pool.
    Without it, the ID follows the order in which crawlers are created, and the statistics and the session pool generate
    their own IDs. Two live crawler instances can't use the same ID, and `BasicCrawler.destroy` or leaving an
    `async with` block frees it. Explicit IDs share one namespace with the generated ones, so avoid explicit IDs like
    `'0'` or `'1'`. To share state between crawlers, use `crawlee.storages.use_state`. The ID is part of key-value store
    keys, so it must be at most 217 characters long and contain only the characters `a-zA-Z0-9!-_.'()`."""


class _BasicCrawlerOptionsGeneric(TypedDict, Generic[TCrawlingContext, TStatisticsState]):
    """Generic options the `BasicCrawler` constructor."""

    request_handler: NotRequired[Callable[[TCrawlingContext], Awaitable[None]]]
    """A callable responsible for handling requests."""

    _context_pipeline: NotRequired[ContextPipeline[TCrawlingContext]]
    """Enables extending the request lifecycle and modifying the crawling context. Intended for use by
    subclasses rather than direct instantiation of `BasicCrawler`."""

    statistics: NotRequired[Statistics[TStatisticsState]]
    """A custom `Statistics` instance, allowing the use of non-default configuration. The crawler enters it on every
    run, so don't enter it yourself. Crawlers can share it only when they run one after another."""


class BasicCrawlerOptions(
    _BasicCrawlerOptions,
    _BasicCrawlerOptionsGeneric[TCrawlingContext, TStatisticsState],
    Generic[TCrawlingContext, TStatisticsState],
):
    """Arguments for the `BasicCrawler` constructor.

    It is intended for typing forwarded `__init__` arguments in the subclasses.
    """


@dataclass(frozen=True, eq=False)
class _CrawlerIdentity:
    """Identifies a crawler instance for the state it persists under its ID."""

    instance_index: int
    """0-based creation order across all crawlers in the process."""

    id: str
    """The user-supplied `id` option, or one generated from `instance_index`."""

    has_explicit_id: bool
    """Whether `id` came from the user."""


@docs_group('Crawlers')
class BasicCrawler(_ServiceScopedCrawler, Generic[TCrawlingContext, TStatisticsState]):
    """A basic web crawler providing a framework for crawling websites.

    The `BasicCrawler` provides a low-level functionality for crawling websites, allowing users to define their
    own page download and data extraction logic. It is designed mostly to be subclassed by crawlers with specific
    purposes. In most cases, you will want to use a more specialized crawler, such as `HttpCrawler`,
    `BeautifulSoupCrawler`, `ParselCrawler`, or `PlaywrightCrawler`. If you are an advanced user and want full
    control over the crawling process, you can subclass the `BasicCrawler` and implement the request-handling logic
    yourself.

    The crawling process begins with URLs provided by a `RequestProvider` instance. Each request is then
    handled by a user-defined `request_handler` function, which processes the page and extracts the data.

    The `BasicCrawler` includes several common features for crawling, such as:
        - automatic scaling based on the system resources,
        - retries for failed requests,
        - session management,
        - statistics tracking,
        - request routing via labels,
        - proxy rotation,
        - direct storage interaction helpers,
        - and more.
    """

    _CRAWLEE_STATE_KEY = 'CRAWLEE_STATE'
    # Limits the whole robots.txt fetch, including the session lookup. The fetch holds a lock that every robots.txt
    # lookup waits for, so a stalled origin must not hold it for long.
    _ROBOTS_TXT_TIMEOUT = timedelta(seconds=30)
    _ROBOTS_TXT_MAX_ATTEMPTS = 3

    _save_response_cookies = True
    """Whether a robots.txt fetch saves the response cookies to the session. Crawlers with the `save_response_cookies`
    option set it to the value of the option."""

    _request_handler_timeout_text = 'Request handler timed out after'
    __next_id = 0
    __ids_in_use: ClassVar[dict[str, _CrawlerIdentity]] = {}
    """IDs of live crawlers, mapped to the identity of the crawler holding each. Explicit and generated IDs share this
    namespace."""

    _SAFE_MIGRATION_WAIT = timedelta(seconds=20)
    """How long a migration, an abort or Ctrl+C waits for the requests in progress."""

    _MAX_EXPECTED_PROCESSING_TIME = timedelta(days=1)
    """The longest time the crawler asks the request manager to keep a fetched request locked."""

    _MAX_CRAWL_DELAY = timedelta(days=1)
    """The longest robots.txt crawl-delay the crawler hands to the request manager. robots.txt can declare an
    arbitrarily large one, which overflows `timedelta` or the datetime arithmetic of the pacing.
    """

    _ERROR_HANDLING_LOCK_MARGIN = timedelta(minutes=1)
    """How much longer than its timeouts the crawler keeps a request locked, so the error handling still holds it."""

    _DEFAULT_BLOCKED_STATUS_CODES = frozenset({401, 403, 429})
    """Status codes that mean the website blocked the session, unless `blocked_status_codes` says otherwise."""

    def __init__(
        self,
        *,
        configuration: Configuration | None = None,
        storage_backend: StorageBackend | None = None,
        request_manager: RequestManager | None = None,
        session_pool: ISessionPool | None = None,
        proxy_configuration: IProxyConfiguration | None = None,
        http_client: IHttpClient | None = None,
        request_handler: Callable[[TCrawlingContext], Awaitable[None]] | None = None,
        max_request_retries: int = 3,
        max_requests_per_crawl: int | None = None,
        max_crawl_depth: int | None = None,
        retry_on_blocked: bool = True,
        additional_http_error_status_codes: Iterable[int] | None = None,
        ignore_http_error_status_codes: Iterable[int] | None = None,
        blocked_status_codes: Iterable[int] | None = None,
        concurrency_settings: ConcurrencySettings | None = None,
        concurrency_system: IConcurrencySystem | None = None,
        request_handler_timeout: timedelta = timedelta(minutes=1),
        statistics: Statistics[TStatisticsState] | None = None,
        abort_on_error: bool = False,
        keep_alive: bool = False,
        configure_logging: bool = True,
        logger: logging.Logger | None = None,
        statistics_log_format: Literal['table', 'inline'] = 'table',
        respect_robots_txt_file: bool = False,
        transactional_storage: bool | StorageWritePolicy = True,
        status_message_logging_interval: timedelta = timedelta(seconds=10),
        status_message_callback: Callable[[StatisticsState, StatisticsState | None, str], Awaitable[str | None]]
        | None = None,
        id: str | None = None,
        _context_pipeline: ContextPipeline[TCrawlingContext] | None = None,
    ) -> None:
        """Initialize a new instance.

        Args:
            configuration: The `Configuration` instance. Some of its properties are used as defaults for the crawler.
            storage_backend: The storage backend for managing storages for the crawler and all its components.
            request_manager: Manager of requests that should be processed by the crawler.
            session_pool: A custom `SessionPool` instance, allowing the use of non-default configuration, or another
                implementation of `ISessionPool`. Keep it open with `async with` until every crawler using it has
                finished.
            proxy_configuration: A `ProxyConfiguration`, or another implementation of `IProxyConfiguration`, that
                assigns proxies to the sessions of the crawler's default session pool. With a custom `session_pool`,
                pass it to the pool instead, since the crawler doesn't accept both.
            http_client: A `BaseHttpClient` subclass, or another HTTP client implementation, used for navigation in
                HTTP crawlers, for robots.txt and by `BasicCrawlingContext.send_request`. Keep it open with `async with`
                until every crawler using it has finished. Without one, the crawler opens an `ImpitHttpClient` with
                `client_cache_size` set to the `max_pool_size` of the session pool.
            request_handler: A callable responsible for handling requests.
            max_request_retries: Specifies the maximum number of retries allowed for a request if its processing fails.
                This includes retries due to navigation errors, session and proxy errors, or errors thrown from
                user-supplied functions (`request_handler`, `pre_navigation_hooks` etc.). A `RetryRequestError` retries
                the request even past this limit.
            max_requests_per_crawl: Maximum number of pages to open during a crawl. The crawl stops upon reaching
                this limit. Setting this value can help avoid infinite loops in misconfigured crawlers. `None` means
                no limit. Due to concurrency settings, the actual number of pages visited may slightly exceed
                this value. If used together with `keep_alive`, then the crawler will be kept alive only until
                `max_requests_per_crawl` is achieved. The limit counts the requests in the statistics, so it includes
                earlier runs and other crawlers that share the statistics. Adding requests stops at the limit too,
                counting the pending requests and, once a run has loaded the statistics, those in them. The requests
                over it go to the `on_skipped_request` callback with the `limit` reason and aren't added later. Adds
                that run at the same time can together go over the limit, and requests that a request loader hasn't read
                yet don't count.
            max_crawl_depth: Specifies the maximum crawl depth. If set, the crawler will stop processing links beyond
                this depth. The crawl depth starts at 0 for initial requests and increases with each subsequent level
                of links. Requests at the maximum depth will still be processed, but no new links will be enqueued
                from those requests. If not set, crawling continues without depth restrictions.
            retry_on_blocked: If True, the crawler attempts to bypass bot protections automatically.
            additional_http_error_status_codes: Additional HTTP status codes to treat as errors,
                triggering automatic retries when encountered.
            ignore_http_error_status_codes: HTTP status codes that are typically considered errors but should be treated
                as successful responses. Doesn't apply to a 429 from a domain the crawler's request manager paces, which
                is retried later.
            blocked_status_codes: HTTP status codes that mean the website blocked the session. With `retry_on_blocked`,
                such a response retires the session and the request is retried with another one, limited by
                `max_request_retries`. Defaults to 401, 403 and 429. Doesn't apply to codes in
                `ignore_http_error_status_codes` or to a 429 from a domain the crawler's request manager paces.
            concurrency_settings: Settings to fine-tune concurrency levels.
            concurrency_system: A concurrency system to use instead of the default one, e.g. one shared between
                crawlers to cap their combined concurrency. Keep it open with `async with` until every crawler using it
                has finished. Cannot be combined with `concurrency_settings`.
            request_handler_timeout: Maximum duration allowed for a single request handler to run. A router handler
                can override it.
            statistics: A custom `Statistics` instance, allowing the use of non-default configuration. The crawler
                enters it on every run, so don't enter it yourself. Crawlers can share it only when they run one after
                another.
            abort_on_error: If True, the crawler stops immediately when processing any request fails, such as with an
                error in the request handler or in storing its results.
            keep_alive: If True, it will keep crawler alive even if there are no requests in queue.
                Use `crawler.stop()` to exit the crawler.
            configure_logging: If True, the crawler will set up logging infrastructure automatically, unless the root
                logger already has handlers configured by the host application.
            logger: The logger the crawler and its components log to. Defaults to a logger named
                `crawlee.crawlers.<crawler class name>`.
            statistics_log_format: If 'table', displays crawler statistics as formatted tables in logs. If 'inline',
                outputs statistics as plain text log messages.
            respect_robots_txt_file: If set to `True`, the crawler will automatically try to fetch the robots.txt file
                for each domain, and skip those that are not allowed. This also prevents disallowed URLs to be added
                via `EnqueueLinksFunction`
            transactional_storage: Whether the crawler records the storage writes of each request in a storage
                transaction, stores them once the request handler succeeds and drops them when it fails. With `False`,
                the writes go to the storages right away. A `StorageWritePolicy` keeps the transactions and sets when
                the requests added in the request handler go to the RQ.
            status_message_logging_interval: Interval for logging the crawler status messages.
            status_message_callback: Allows overriding the default status message. The default status message is
                provided in the parameters. Returning `None` suppresses the status message.
            id: Identifier of the crawler. The crawler keeps its `use_state` state under it, every crawler but the
                first uses it in the alias of its default request queue, and the crawler passes it to the default
                statistics and session pool. Without it, the ID follows the order in which crawlers are created, and the
                statistics and the session pool generate their own IDs. Two live crawler instances can't use the same
                ID, and `BasicCrawler.destroy` or leaving an `async with` block frees it. Explicit IDs share one
                namespace with the generated ones, so avoid explicit IDs like `'0'` or `'1'`. To share state between
                crawlers, use `crawlee.storages.use_state`. The ID is part of key-value store keys, so it must be at
                most 217 characters long and contain only the characters `a-zA-Z0-9!-_.'()`.
            _context_pipeline: Enables extending the request lifecycle and modifying the crawling context.
                Intended for use by subclasses rather than direct instantiation of `BasicCrawler`.

        Raises:
            ValueError: If both `session_pool` and `proxy_configuration` are passed, or if `id` is already in use by
                another live crawler.
            TypeError: If `transactional_storage` is neither a bool nor a `StorageWritePolicy`.
        """
        if session_pool is not None and proxy_configuration is not None:
            raise ValueError(
                'Both `session_pool` and `proxy_configuration` were passed to the crawler, but a passed session pool '
                'ignores the `proxy_configuration` of the crawler. Pass `proxy_configuration` to the `SessionPool` '
                'instead.'
            )

        if not isinstance(transactional_storage, bool | StorageWritePolicy):
            raise TypeError(
                '`transactional_storage` must be a bool or a `StorageWritePolicy`, got '
                f'{type(transactional_storage).__name__}.'
            )

        if id is not None:
            validate_id(id, type(self).__name__)
        self.__identity = BasicCrawler.__create_identity(id)
        self._id = self.__identity.id
        self._default_rq_alias = None if self.__identity.instance_index == 0 else f'__default_{self._id}__'
        self._consumer = ConcurrencyConsumer(id=self._id)

        # A subclass can pass other services here than those passed to the class or taken from the active ones, also
        # after its code read them.
        if configuration is not None:
            self._service_locator.set_init_configuration(configuration)

        if storage_backend is not None:
            self._service_locator.set_init_storage_backend(storage_backend)

        config = self._service_locator.get_configuration()

        # Core components
        self._request_manager = request_manager
        self._session_pool: ISessionPool = self._own_or_borrow(
            session_pool,
            lambda: SessionPool(
                id=id, persist_state_kvs_factory=self.get_key_value_store, proxy_configuration=proxy_configuration
            ),
        )

        self._additional_http_error_status_codes = (
            set(additional_http_error_status_codes) if additional_http_error_status_codes else set()
        )
        self._ignore_http_error_status_codes = (
            set(ignore_http_error_status_codes) if ignore_http_error_status_codes else set()
        )
        self._blocked_status_codes = (
            self._DEFAULT_BLOCKED_STATUS_CODES if blocked_status_codes is None else frozenset(blocked_status_codes)
        ) - self._ignore_http_error_status_codes

        self._http_client = self._own_or_borrow(
            http_client,
            lambda: ImpitHttpClient(client_cache_size=self._session_pool.max_pool_size),
        )
        self._robots_txt_http_client: IHttpClient = self._http_client

        # Request router setup
        self._router: Router[TCrawlingContext] | None = None
        if isinstance(cast('Router', request_handler), Router):
            self._router = cast('Router[TCrawlingContext]', request_handler)
        elif request_handler is not None:
            self._router = None
            self.router.default_handler(request_handler)

        # Error, failed & skipped request handlers
        self._error_handler: ErrorHandler[TCrawlingContext | BasicCrawlingContext] | None = None
        self._failed_request_handler: FailedRequestHandler[TCrawlingContext | BasicCrawlingContext] | None = None
        self._on_skipped_request: SkippedRequestCallback | None = None
        self._abort_on_error = abort_on_error

        # Crawler callbacks
        self._status_message_callback = status_message_callback

        # Context pipeline
        self._context_pipeline = (_context_pipeline or ContextPipeline[TCrawlingContext]()).compose(
            self._check_url_after_redirects
        )

        # Crawl settings
        self._max_request_retries = max_request_retries
        self._max_requests_per_crawl = max_requests_per_crawl
        self._max_crawl_depth = max_crawl_depth
        self._respect_robots_txt_file = respect_robots_txt_file

        # Storage transactions
        self._transactional_storage = transactional_storage is not False
        self._storage_write_policy = (
            transactional_storage if isinstance(transactional_storage, StorageWritePolicy) else StorageWritePolicy()
        )

        # Timeouts
        self._request_handler_timeout = request_handler_timeout
        self._internal_timeout = (
            config.internal_timeout
            if config.internal_timeout is not None
            else max(2 * request_handler_timeout, timedelta(minutes=5))
        )

        # Retry and session settings
        self._retry_on_blocked = retry_on_blocked

        # Logging setup
        if configure_logging:
            root_logger = logging.getLogger()
            # Leave the loggers untouched if the host application has already configured the root logger,
            # mirroring `logging.basicConfig` semantics.
            if not root_logger.handlers:
                configure_logger(root_logger)
        self._logger = logger or logging.getLogger(f'crawlee.crawlers.{type(self).__name__}')
        self._statistics_log_format = statistics_log_format

        # Statistics
        if statistics:
            self._statistics = statistics
        else:

            async def persist_state_factory() -> KeyValueStore:
                return await self.get_key_value_store()

            self._statistics = cast(
                'Statistics[TStatisticsState]',
                Statistics.with_default_state(
                    periodic_message_logger=self._logger,
                    statistics_log_format=self._statistics_log_format,
                    log_message='Current request statistics:',
                    persist_state_kvs_factory=persist_state_factory,
                    id=id,
                ),
            )

        # Internal, not explicitly configurable components
        self._robots_txt_file_cache: LRUCache[str, RobotsTxtFile] = LRUCache(maxsize=1000)
        self._robots_txt_lock = asyncio.Lock()

        if concurrency_system is not None and concurrency_settings is not None:
            raise ValueError(
                '`concurrency_settings` cannot be combined with `concurrency_system` - they configure the default '
                'concurrency system that a supplied one replaces. Pass them to the `ConcurrencySystem` constructor '
                'instead.'
            )

        self._concurrency_settings = concurrency_settings
        self._borrowed_concurrency_system = concurrency_system
        if concurrency_system is not None:
            self._borrowed_collaborators.append(concurrency_system)

        # The default system is built per run, so that a run is not scaled on the load and concurrency of the previous
        # one. A supplied system is known up front.
        self._concurrency_system: IConcurrencySystem | None = concurrency_system
        self._crawler_state_rec_task = RecurringTask(
            func=self._crawler_state_task,
            delay=status_message_logging_interval,
        )

        # State flags
        self._keep_alive = keep_alive
        self._stop_before_run = False
        self._logger_once = LoggerOnce(self._logger)

        # The last run started on this instance, which stays readable after it finishes.
        self._last_run: CrawlerRun[TStatisticsState] | None = None

        # Claimed last, so that a constructor that fails earlier leaves the ID free for a retry.
        BasicCrawler.__ids_in_use[self._id] = self.__identity

    @staticmethod
    def __create_identity(id: str | None) -> _CrawlerIdentity:
        """Create the identity of a new crawler.

        An explicit ID must not be in use yet, and a generated one skips the creation indices that other crawlers
        already hold as their ID.
        """
        holder = None if id is None else BasicCrawler.__ids_in_use.get(id)

        if holder is not None:
            if holder.has_explicit_id:
                other_crawler = 'another crawler instance'
                remedy = 'a different `id`'
            else:
                other_crawler = 'a crawler created without an `id`, which gets a generated numeric ID'
                remedy = 'an `id` that is not a plain number'

            raise ValueError(
                f'Crawler ID "{id}" is already in use by {other_crawler}. A crawler keeps its persisted state under '
                f'its ID (e.g. the "{BasicCrawler._CRAWLEE_STATE_KEY}_{id}" record of `use_state`), so two crawlers '
                f'cannot share one. Pass {remedy}, or call `destroy()` on the other crawler first.'
            )

        instance_index = BasicCrawler.__next_id
        BasicCrawler.__next_id += 1

        if id is not None:
            return _CrawlerIdentity(instance_index=instance_index, id=id, has_explicit_id=True)

        generated_id = instance_index
        while str(generated_id) in BasicCrawler.__ids_in_use:
            generated_id += 1

        return _CrawlerIdentity(instance_index=instance_index, id=str(generated_id), has_explicit_id=False)

    async def __aenter__(self) -> Self:
        """Return the crawler. Leaving the `async with` block calls `destroy`."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        await self.destroy()

    async def destroy(self) -> None:
        """Free the crawler's `id` for a new crawler.

        A run in progress takes no new requests and has its requests in progress cancelled first. A finished `run`
        keeps the ID taken, so call this before replacing a crawler with a new one that uses the same ID. A repeated
        call doesn't free the ID of a crawler created in the meantime.
        """
        try:
            if self._live_run is not None:
                # A run that hasn't started dispatching yet, such as one still adding its start requests, ends as soon
                # as it starts.
                self._live_run.stop()
                if self._live_run.is_dispatching:
                    await self._live_run.abort()
        finally:
            self._release_id()

    def _release_id(self) -> None:
        """Free the crawler's ID, unless a newer crawler has taken it since."""
        if BasicCrawler.__ids_in_use.get(self._id) is self.__identity:
            del BasicCrawler.__ids_in_use[self._id]

    @cached_property
    def _owned_collaborators(self) -> list[ICollaborator]:
        """The collaborators the crawler owns, which it enters and exits on every run.

        A robots.txt check before the run can enter the session pool, which the next run exits.
        """
        return []

    @cached_property
    def _borrowed_collaborators(self) -> list[ICollaborator]:
        """The collaborators passed in, which the caller enters and exits, so `run()` only checks they're active."""
        return []

    def _own_or_borrow(self, passed: TCollaborator | None, build_default: Callable[[], TCollaborator]) -> TCollaborator:
        """Return the collaborator passed in, or build the default one, and record which of them the crawler owns.

        It needs nothing that `BasicCrawler.__init__` sets, so a subclass can call it before `super().__init__()` and
        pass the result down. A parent class that gets an already recorded collaborator leaves its record as is.
        """
        if passed is None:
            default = build_default()
            self._owned_collaborators.append(default)
            return default

        if passed not in self._owned_collaborators and passed not in self._borrowed_collaborators:
            self._borrowed_collaborators.append(passed)

        return passed

    @property
    def log(self) -> logging.Logger:
        """The logger used by the crawler."""
        return self._logger

    @property
    def router(self) -> Router[TCrawlingContext]:
        """The `Router` used to handle each individual crawling request."""
        if self._router is None:
            self._router = Router[TCrawlingContext]()

        return self._router

    @router.setter
    def router(self, router: Router[TCrawlingContext]) -> None:
        if self._router is not None:
            raise RuntimeError('A router is already set')

        self._router = router

    @property
    def concurrency_system(self) -> IConcurrencySystem | None:
        """The concurrency system in use, `None` before the first run unless one was passed to the constructor.

        To retune a running crawl, pass in your own `ConcurrencySystem` and set its `min_concurrency` or
        `max_concurrency`.
        """
        return self._concurrency_system

    @property
    def statistics(self) -> Statistics[TStatisticsState]:
        """Statistics of the crawler's runs, which add up from one run to the next."""
        return self._statistics

    @property
    def _run(self) -> CrawlerRun[TStatisticsState]:
        """The last run started on this instance. Only code that a run drives may use it."""
        if self._last_run is None:
            raise RuntimeError('No crawl has been started yet, only `run()` starts one.')

        return self._last_run

    @property
    def _live_run(self) -> CrawlerRun[TStatisticsState] | None:
        """The run in progress, if any."""
        return self._last_run if self._last_run is not None and self._last_run.is_live else None

    @property
    def _dispatching_run(self) -> CrawlerRun[TStatisticsState] | None:
        """The run whose task loop is dispatching, if any. Only that one can be paused and resumed."""
        return self._live_run if self._live_run is not None and self._live_run.is_dispatching else None

    def stop(self, reason: str = 'Stop was called externally.') -> None:
        """Set flag to stop crawler.

        This stops current crawler run regardless of whether all requests were finished. Called with no run in progress,
        it stops the next run.

        Args:
            reason: Reason for stopping that will be used in logs.
        """
        self._logger.info('Crawler.stop() was called with following reason: %s.', reason.rstrip(' .'))

        if self._live_run is not None:
            self._live_run.stop()
        else:
            # A caller can stop a run it scheduled with `create_task(crawler.run())` before the task starts.
            self._stop_before_run = True

    async def pause(self, *, timeout: timedelta | None = None) -> None:
        """Stop dispatching new requests and wait until the ones in progress finish.

        Unlike `stop`, this doesn't end the run: `run` stays pending until `resume` is called. A run that is stopped or
        aborted by `abort_on_error` still ends once the requests in progress finish. Awaited from a request handler, it
        waits for that handler's own request too, so without a `timeout` it never returns.

        Args:
            timeout: How long to wait for the requests in progress. The crawler stays paused if they don't finish in
                time.

        Raises:
            TimeoutError: If the requests in progress don't finish within `timeout`.
        """
        if self._dispatching_run is None:
            self._logger.warning('Cannot pause a crawler that is not dispatching requests.')
            return

        await self._dispatching_run.pause(timeout=timeout)

    def resume(self) -> None:
        """Resume a crawler paused with `pause`, so that it dispatches requests again."""
        if self._dispatching_run is None:
            self._logger.warning('Cannot resume a crawler that is not dispatching requests.')
            return

        self._dispatching_run.resume()

    def _stop_if_max_requests_count_exceeded(self) -> None:
        """Call `stop` when the maximum number of requests to crawl has been reached."""
        if self._run.stop_requested:
            return

        if self._is_max_requests_count_reached():
            self.stop(
                reason=f'The crawler has reached its limit of {self._max_requests_per_crawl} requests per crawl. '
            )

    def _is_max_requests_count_reached(self) -> bool:
        if self._max_requests_per_crawl is None:
            return False

        return self._statistics.state.requests_total >= self._max_requests_per_crawl

    async def _get_session(self) -> ISession:
        """Take a session from the session pool."""
        return await wait_for(
            self._session_pool.get_session,
            timeout=self._internal_timeout,
            timeout_message='Fetching a session from the pool timed out after '
            f'{self._internal_timeout.total_seconds()} seconds',
        )

    async def _get_session_by_id(self, session_id: str) -> ISession | None:
        """Take the session with the given id from the session pool."""
        return await wait_for(
            partial(self._session_pool.get_session, session_id),
            timeout=self._internal_timeout,
            timeout_message='Fetching a session from the pool timed out after '
            f'{self._internal_timeout.total_seconds()} seconds',
        )

    async def get_request_manager(self) -> RequestManager:
        """Return the configured request manager. If none is configured, open and return the crawler's own queue."""
        if not self._request_manager:
            self._request_manager = await RequestQueue.open(
                alias=self._default_rq_alias,
                storage_backend=self._service_locator.get_storage_backend(),
                configuration=self._service_locator.get_configuration(),
            )

        return self._request_manager

    def _get_expected_processing_time(self) -> timedelta:
        """Get how long the request manager should keep a fetched request locked."""
        try:
            processing_time = self._get_max_processing_time() + self._ERROR_HANDLING_LOCK_MARGIN
        except OverflowError:
            # A timeout such as `timedelta.max`, given to mean no timeout at all.
            processing_time = timedelta.max

        if processing_time > self._MAX_EXPECTED_PROCESSING_TIME:
            self._logger_once.log(
                'Processing a request may take longer than %s, the longest time the crawler asks to keep a fetched '
                'request locked. With a storage backend that several clients share, another client can then fetch the '
                'request and process it too.',
                format_duration(self._MAX_EXPECTED_PROCESSING_TIME),
                key='expected_processing_time_capped',
                level=logging.WARNING,
            )
            return self._MAX_EXPECTED_PROCESSING_TIME

        return processing_time

    def _get_max_processing_time(self) -> timedelta:
        """Get the longest time the crawler may spend on a request, not counting `context.extend_timeout()` calls.

        A route may hold a request longer than the crawler's own timeout, and which routes a run hits isn't known up
        front, so the longest timeout of any route counts. Subclasses add the phases they run outside the request
        handler timeout.
        """
        handler_timeout = self._request_handler_timeout
        # Not `self.router`, which would create an empty router, and the `router` setter would then refuse the user's.
        max_route_timeout = self._router.get_max_request_handler_timeout() if self._router is not None else None
        if max_route_timeout is not None:
            handler_timeout = max(handler_timeout, max_route_timeout)

        return handler_timeout

    async def get_dataset(
        self,
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
    ) -> Dataset:
        """Return the `Dataset` with the given ID or name. If none is provided, return the default one."""
        return await Dataset.open(
            id=id,
            name=name,
            alias=alias,
            storage_backend=self._service_locator.get_storage_backend(),
            configuration=self._service_locator.get_configuration(),
        )

    async def get_key_value_store(
        self,
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
    ) -> KeyValueStore:
        """Return the `KeyValueStore` with the given ID or name. If none is provided, return the default KVS."""
        return await KeyValueStore.open(
            id=id,
            name=name,
            alias=alias,
            storage_backend=self._service_locator.get_storage_backend(),
            configuration=self._service_locator.get_configuration(),
        )

    def error_handler(
        self, handler: ErrorHandler[TCrawlingContext | BasicCrawlingContext]
    ) -> ErrorHandler[TCrawlingContext]:
        """Register a function to handle errors occurring in processing a request.

        The error handler is invoked after processing a request fails, such as with an error in the request handler or
        in storing its results, and before a retry attempt. To fail the request without a retry, set
        `context.request.no_retry` in the error handler.
        """
        self._error_handler = handler
        return handler

    def failed_request_handler(
        self, handler: FailedRequestHandler[TCrawlingContext | BasicCrawlingContext]
    ) -> FailedRequestHandler[TCrawlingContext]:
        """Register a function to handle requests that exceed the maximum retry limit.

        The failed request handler is invoked when a request has failed all retry attempts.
        """
        self._failed_request_handler = handler
        return handler

    def on_skipped_request(self, callback: SkippedRequestCallback) -> SkippedRequestCallback:
        """Register a function to handle skipped requests.

        The callback receives the skipped `Request`, including its `user_data` and `label`, and the reason: `robots_txt`
        when the robots.txt file disallows the request, `limit` when adding it would go over `max_requests_per_crawl` or
        the `limit` argument.
        """
        self._on_skipped_request = callback
        return callback

    async def run(self, requests: Sequence[str | Request] | None = None) -> FinalStatistics:
        """Run the crawler until all requests are processed.

        Calling `run()` again on the same instance keeps crawling the same request manager. Requests that a previous
        run handled, failed ones included, aren't processed again. To crawl them again, purge the request manager, or
        create a new crawler with a freshly opened request queue. The statistics carry over too, so
        `max_requests_per_crawl` includes the requests of the earlier runs.

        Cancelling the task that awaits `run()`, such as with a timeout around it, raises `CancelledError` once the
        requests in progress finish. A repeated cancellation, which anyio cancel scopes keep sending, cancels them.
        Ctrl+C gives them at most 20 seconds to finish, cancels the rest, and then returns the final statistics. A
        second Ctrl+C cancels them right away, and the crawler doesn't handle a third one.

        Args:
            requests: The requests to be enqueued before the crawler starts.

        Raises:
            RuntimeError: If the crawler is already running, an object passed to it, such as a `SessionPool`, isn't
                entered, or its statistics are already active.
            CriticalError: If the request handler, a navigation hook, the error handler, the failed request handler or
                an `after_storage_commit` callback raised it, once the requests in progress finish.
            PersistentRateLimitError: If a domain throttled by a `ThrottlingRequestManager` has rate-limited every
                request for longer than the manager's `max_domain_stall` and no other requests are left.
        """
        # A crawler run from a request handler of another crawler isn't part of that request's storage transaction.
        with direct_storage_access():
            return await self._run_outside_transaction(requests)

    async def _run_outside_transaction(self, requests: Sequence[str | Request] | None) -> FinalStatistics:
        if self._live_run is not None:
            raise RuntimeError(
                'This crawler instance is already running, you can add more requests to it via `crawler.add_requests()`'
            )

        for collaborator in self._borrowed_collaborators:
            if not collaborator.active:
                raise RuntimeError(
                    f'The {type(collaborator).__name__} passed to the crawler is not active. Enter it with '
                    '`async with` before running the crawler.'
                )

        if self._statistics.active:
            raise RuntimeError(
                "The statistics of the crawler are already active. The crawler enters them itself, so don't enter "
                'them yourself. Crawlers can share statistics only when they run one after another.'
            )

        self._last_run = self._create_run()

        try:
            if requests is not None:
                await self.add_requests(requests)

            # The hint only ever raises the lock time, so applying it on every run also covers routes added since.
            request_manager = await self.get_request_manager()
            await request_manager.set_expected_request_processing_time(self._get_expected_processing_time())

            interrupted = False
            interrupt_timer: asyncio.TimerHandle | None = None

            def cancel_unfinished_requests() -> None:
                # Only the pool waits for the requests in progress, so once it's done, a cancellation would cut the
                # teardown short instead.
                if self._dispatching_run is not None:
                    self._logger.warning(
                        'Cancelling the requests that did not finish within %g seconds after CTRL+C.',
                        self._SAFE_MIGRATION_WAIT.total_seconds(),
                    )
                    run_task.cancel()

            def sigint_handler() -> None:
                nonlocal interrupted, interrupt_timer

                if not interrupted:
                    interrupted = True
                    self._logger.info('Pausing... Press CTRL+C again to force exit.')

                    # Once the dispatch is over, the crawl is ending anyway, and a cancellation would only cut the
                    # teardown short.
                    if self._run.dispatch_started and not self._run.is_dispatching:
                        return

                    interrupt_timer = loop.call_later(
                        self._SAFE_MIGRATION_WAIT.total_seconds(), cancel_unfinished_requests
                    )
                else:
                    if interrupt_timer is not None:
                        interrupt_timer.cancel()

                    # The crawler stops handling Ctrl+C, in case the cancelled requests don't end.
                    if remove_sigint_handler is not None:
                        remove_sigint_handler()

                    # Both presses can reach the loop in one iteration, such as while a sync call blocks it, and a
                    # cancellation that the task hasn't taken yet would absorb this one.
                    loop.call_soon(run_task.cancel)
                    return

                run_task.cancel()

            # A crawler run from a request handler of another crawler must not extend the timeout of that handler.
            run_task = asyncio.create_task(
                self._run_crawler(), name='run_crawler_task', context=context_without_active_timeouts()
            )

            loop = asyncio.get_running_loop()
            remove_sigint_handler: Callable[[], object] | None = None

            # `add_signal_handler` works only in the main thread
            if threading.current_thread() is threading.main_thread():
                try:
                    loop.add_signal_handler(signal.SIGINT, sigint_handler)
                    remove_sigint_handler = partial(loop.remove_signal_handler, signal.SIGINT)
                except NotImplementedError:
                    # Windows event loops, such as the default `ProactorEventLoop`, don't support `add_signal_handler`.
                    # Like `asyncio.Runner`, set the handler with `signal.signal` and pass the call to the event loop.
                    previous_sigint_handler = signal.signal(
                        signal.SIGINT, lambda *_: loop.call_soon_threadsafe(sigint_handler)
                    )
                    remove_sigint_handler = partial(signal.signal, signal.SIGINT, previous_sigint_handler)

            current_task = asyncio.current_task()
            cancelling_before = current_task.cancelling() if current_task is not None else 0
            cancellation: CancelledError | None = None
            critical_error: CriticalError | None = None

            try:
                await run_task
            except CancelledError as exc:
                cancellation = exc
            except CriticalError as exc:
                critical_error = exc
            finally:
                if remove_sigint_handler is not None:
                    remove_sigint_handler()

                if interrupt_timer is not None:
                    interrupt_timer.cancel()

            # SIGINT cancels only `run_task`, and the crawl then ends gracefully. A cancellation of the task that awaits
            # `run()`, such as a timeout around it, propagates, also when the crawl swallowed it. An earlier one that
            # the caller caught doesn't count. The caught exception is raised again, since anyio cancel scopes
            # recognize their cancellation by its message.
            if current_task is not None and current_task.cancelling() > cancelling_before:
                raise cancellation or CancelledError()

            if self._statistics.error_tracker.total > 0:
                self._logger.info(
                    'Error analysis: total_errors=%s unique_errors=%s',
                    self._statistics.error_tracker.total,
                    self._statistics.error_tracker.unique_error_count,
                )

            if interrupted:
                self._logger.info(
                    'The crawl was interrupted. To resume, do: CRAWLEE_PURGE_ON_START=0 python %s', sys.argv[0]
                )

            try:
                await self._save_crawler_state()
            except Exception:
                if critical_error is None:
                    raise
                # `run()` raises the critical error, so a failed save is only logged.
                self._logger.exception('Failed to save the crawler state')

            final_statistics = self._statistics.calculate()
            if self._statistics_log_format == 'table':
                self._logger.info('Final request statistics:\n%s', final_statistics.to_table())
            else:
                self._logger.info('Final request statistics:', extra=final_statistics.to_dict())

            if critical_error is not None:
                raise critical_error

            # A crawl that did nothing while the manager holds only handled requests is a mistake, whoever handled them.
            # Starting against handled requests is not, since that is what resuming a crawl looks like. The statistics
            # can't tell, as they don't count skipped requests and may be restored from a previous process. A crawl that
            # starts with `max_requests_per_crawl` already reached processes nothing whatever the manager holds.
            if not self._run.handled_request and not self._is_max_requests_count_reached():
                # The diagnostic must never fail the run.
                try:
                    is_finished = (await request_manager.check_readiness()).status == 'finished'
                    handled_count = await request_manager.get_handled_count()
                except Exception:
                    is_finished = False
                    handled_count = 0

                # Pending requests mean the crawl ended early, such as after an abort, not that everything was handled.
                if is_finished and handled_count > 0:
                    noun = 'request' if handled_count == 1 else 'requests'
                    self._logger_once.log(
                        'This crawl processed no requests - the request manager holds %s %s, all of them already '
                        'handled, and a failed request counts as handled too. Nothing empties a queue between runs, '
                        'so to crawl them again, purge it (`await queue.purge()`) or use a fresh one '
                        "(e.g. `RequestQueue.open(alias='second-run')`) with a freshly created crawler instance.",
                        handled_count,
                        noun,
                        key=f'no_requests_processed:{handled_count}',
                        level=logging.WARNING,
                    )

            return final_statistics
        finally:
            try:
                # The last line of the run, as in Crawlee JS. A crawl that failed or was cancelled ends with it too,
                # while a run that failed to start doesn't.
                if self._run.dispatch_started:
                    await self._set_terminal_status_message()
            finally:
                # A failed run must leave the instance usable, so that the caller can retry after handling the error.
                self._run.finish()

    def _create_run(self) -> CrawlerRun[TStatisticsState]:
        if self._borrowed_concurrency_system is not None:
            concurrency_system: IConcurrencySystem = self._borrowed_concurrency_system
        else:
            concurrency_system = ConcurrencySystem(
                self._concurrency_settings,
                configuration=self._service_locator.get_configuration(),
            )

        self._concurrency_system = concurrency_system

        run = CrawlerRun[TStatisticsState](
            logger=self._logger,
            concurrency_system=concurrency_system,
            consumer=self._consumer,
            is_finished_function=self.__is_finished_function,
            is_task_ready_function=self.__is_task_ready_function,
            run_task_function=self.__run_task_function,
        )

        if self._stop_before_run:
            run.stop()
            self._stop_before_run = False

        return run

    async def _run_crawler(self) -> None:
        contexts_to_enter: list[Any] = []

        # A system supplied by the caller is only borrowed, and its lifecycle belongs to whoever created it. The one
        # the crawler builds for this run is entered and exited below.
        if self._borrowed_concurrency_system is None:
            contexts_to_enter.append(self._concurrency_system)

        # The statistics count only while they're entered, so the crawler enters them on every run, even when they
        # were passed in.
        contexts_to_enter.append(self._statistics)
        contexts_to_enter.extend(self._owned_collaborators)

        # The status messages of the recurring task read the statistics, so it starts after them and stops before them.
        contexts_to_enter.append(self._crawler_state_rec_task)

        event_manager = self._service_locator.get_event_manager()
        started = False

        try:
            async with AsyncExitStack() as exit_stack:
                for context in contexts_to_enter:
                    # A robots.txt check before the run can enter the crawler's own session pool.
                    if context is self._session_pool and self._session_pool.active:
                        exit_stack.push_async_exit(context)
                    else:
                        await exit_stack.enter_async_context(context)

                event_manager.on(event=Event.MIGRATING, listener=self._pause_by_event)
                event_manager.on(event=Event.ABORTING, listener=self._pause_by_event)
                started = True

                try:
                    await self._run.dispatch_requests()
                finally:
                    event_manager.off(event=Event.MIGRATING, listener=self._pause_by_event)
                    event_manager.off(event=Event.ABORTING, listener=self._pause_by_event)
        finally:
            # The components entered above saved their state on exit. The event makes the rest save theirs before
            # `run()` returns, such as the RQ or `use_state`. A run that failed to start raises its error right away,
            # and the next `PERSIST_STATE` event saves what it changed.
            if started:
                listener_tasks = event_manager.emit(
                    event=Event.PERSIST_STATE,
                    event_data=EventPersistStateData(is_migrating=False),
                )
                await wait_for_all_tasks_to_finish(
                    tasks=listener_tasks,
                    logger=self._logger,
                    timeout=event_manager.close_timeout,
                )

    async def _pause_by_event(self) -> None:
        """Pause the crawl before the process migrates or is aborted, so that no request is left half-done."""
        if self._dispatching_run is not None:
            try:
                await self._dispatching_run.pause(timeout=self._SAFE_MIGRATION_WAIT)
            except TimeoutError:
                self._logger.error(  # noqa: TRY400
                    'The crawler was paused due to a migration or an abort, but some requests did not finish in '
                    "time. Those requests' results may be duplicated."
                )

        # The persist state event that comes with a migration doesn't wait for the requests drained above.
        await self._statistics.persist_state()

    async def add_requests(
        self,
        requests: Sequence[str | Request],
        *,
        forefront: bool = False,
        batch_size: int = 1000,
        wait_time_between_batches: timedelta = timedelta(0),
        wait_for_all_requests_to_be_added: bool = False,
        wait_for_all_requests_to_be_added_timeout: timedelta | None = None,
    ) -> AddRequestsResult:
        """Add requests to the underlying request manager in batches.

        With `respect_robots_txt_file`, a call outside `run()` that has to fetch a robots.txt file enters the crawler's
        default session pool, which stays entered until the next `run()` finishes.

        With `max_requests_per_crawl`, the call waits for every batch and adds only as many requests new to the request
        manager as the limit leaves. The pending requests count towards it, and once a run has loaded the statistics, so
        do the requests in them. The requests over it go to the `on_skipped_request` callback with the `limit` reason
        and aren't added later.

        Args:
            requests: A list of requests to add to the queue.
            forefront: If True, add requests to the forefront of the queue.
            batch_size: The number of requests to add in one batch, at least 1.
            wait_time_between_batches: Time to wait between adding batches.
            wait_for_all_requests_to_be_added: If True, wait for all requests to be added before returning, and raise
                the error of the first batch that fails, without adding the batches after it. Otherwise, only the first
                batch is awaited, and a later batch that fails is logged.
            wait_for_all_requests_to_be_added_timeout: Timeout for waiting for all requests to be added. `None` waits
                without a limit, zero cancels the requests still being added right away.

        Returns:
            The requests the call processed, without those added in the background, and the requests over the limit.

        Raises:
            RuntimeError: If it has to fetch a robots.txt file while a session pool passed to the crawler isn't entered.
        """
        allowed_requests = []
        skipped = list[Request]()

        for request in requests:
            check_url = request.url if isinstance(request, Request) else request
            if await self._is_allowed_based_on_robots_txt_file(check_url):
                allowed_requests.append(request)
            elif isinstance(request, Request):
                skipped.append(request)
            else:
                skipped.append(Request.from_url(request))

        if skipped:
            skipped_tasks = [
                asyncio.create_task(self._handle_skipped_request(request, 'robots_txt')) for request in skipped
            ]
            await asyncio.gather(*skipped_tasks)
            self._logger.warning('Some requests were skipped because they were disallowed based on the robots.txt file')

        request_manager = await self.get_request_manager()
        # A caller that doesn't wait gets every batch added, so its timeout doesn't cut short the wait for the limit.
        timeout = wait_for_all_requests_to_be_added_timeout if wait_for_all_requests_to_be_added else None

        max_new_requests = await self._get_max_new_requests(request_manager, limit=None)
        result = await request_manager.add_requests(
            requests=allowed_requests,
            forefront=forefront,
            batch_size=batch_size,
            wait_time_between_batches=wait_time_between_batches,
            # Only the call that waits for every batch learns which requests are over the limit.
            wait_for_all_requests_to_be_added=wait_for_all_requests_to_be_added or max_new_requests is not None,
            wait_for_all_requests_to_be_added_timeout=timeout,
            max_new_requests=max_new_requests,
        )
        await self._handle_requests_over_limit(
            result.requests_over_limit, max_new_requests=max_new_requests, limit=None
        )
        return result

    async def use_state(
        self,
        default_value: MutableMapping[str, JsonSerializable] | None = None,
    ) -> MutableMapping[str, JsonSerializable]:
        kvs = await self.get_key_value_store()
        return await kvs.get_auto_saved_value(f'{self._CRAWLEE_STATE_KEY}_{self._id}', default_value)

    async def _save_crawler_state(self) -> None:
        store = await self.get_key_value_store()
        await store.persist_autosaved_values()

    async def get_data(
        self,
        *,
        dataset_id: str | None = None,
        dataset_name: str | None = None,
        dataset_alias: str | None = None,
        **kwargs: Unpack[GetDataKwargs],
    ) -> DatasetItemsListPage:
        """Retrieve data from a `Dataset`.

        This helper method simplifies the process of retrieving data from a `Dataset`. It opens the specified
        one and then retrieves the data based on the provided parameters.

        Args:
            dataset_id: The ID of the `Dataset`.
            dataset_name: The name of the `Dataset` (global scope, named storage).
            dataset_alias: The alias of the `Dataset` (run scope, unnamed storage).
            kwargs: Keyword arguments to be passed to the `Dataset.get_data()` method.

        Returns:
            The retrieved data.
        """
        dataset = await Dataset.open(
            id=dataset_id,
            name=dataset_name,
            alias=dataset_alias,
            storage_backend=self._service_locator.get_storage_backend(),
            configuration=self._service_locator.get_configuration(),
        )
        return await dataset.get_data(**kwargs)

    async def export_data(
        self,
        path: str | Path,
        *,
        dataset_id: str | None = None,
        dataset_name: str | None = None,
        dataset_alias: str | None = None,
        collect_all_keys: bool = False,
        **additional_kwargs: Unpack[ExportDataKwargs],
    ) -> None:
        """Export all items from a Dataset to a JSON or CSV file.

        This method simplifies the process of exporting data collected during crawling. It automatically
        determines the export format based on the file extension (`.json` or `.csv`) and handles
        the conversion of `Dataset` items to the appropriate format.

        Args:
            path: The destination file path. Must end with '.json' or '.csv'.
            dataset_id: The ID of the Dataset to export from.
            dataset_name: The name of the Dataset to export from (global scope, named storage).
            dataset_alias: The alias of the Dataset to export from (run scope, unnamed storage).
            collect_all_keys: CSV only. When True, the columns are the keys of all items combined, so no value is
                dropped. When False, the columns are the keys of the first non-empty item, and keys introduced by
                later items are dropped with a warning.
            additional_kwargs: Extra keyword arguments forwarded to the JSON/CSV exporter depending on the file format.
        """
        dataset = await Dataset.open(
            id=dataset_id,
            name=dataset_name,
            alias=dataset_alias,
            storage_backend=self._service_locator.get_storage_backend(),
            configuration=self._service_locator.get_configuration(),
        )

        path = Path(path)

        if path.suffix == '.csv':
            dst = StringIO()
            csv_kwargs = cast('ExportDataCsvKwargs', additional_kwargs)
            # Rows end with the platform line separator unless `lineterminator` or `dialect` is given. The file is
            # written as bytes, because the newline translation of a text mode write on Windows would also change line
            # breaks in values.
            if 'dialect' not in csv_kwargs:
                csv_kwargs.setdefault('lineterminator', os.linesep)
            await export_csv_to_stream(dataset.iterate_items(), dst, collect_all_keys=collect_all_keys, **csv_kwargs)
            await atomic_write(path, dst.getvalue().encode('utf-8'))
        elif path.suffix == '.json':
            dst = StringIO()
            json_kwargs = cast('ExportDataJsonKwargs', additional_kwargs)
            await export_json_to_stream(dataset.iterate_items(), dst, **json_kwargs)
            await atomic_write(path, dst.getvalue())
        else:
            raise ValueError(f'Unsupported file extension: {path.suffix}')

    async def _push_data(
        self,
        data: Sequence[Mapping[str, JsonSerializable]] | Mapping[str, JsonSerializable],
        *,
        dataset_id: str | None = None,
        dataset_name: str | None = None,
        dataset_alias: str | None = None,
        **kwargs: Unpack[PushDataKwargs],
    ) -> None:
        """Push data to a `Dataset`.

        This helper method simplifies the process of pushing data to a `Dataset`. It opens the specified
        one and then pushes the provided data to it.

        Args:
            data: The data to push to the `Dataset`.
            dataset_id: The ID of the `Dataset`.
            dataset_name: The name of the `Dataset` (global scope, named storage).
            dataset_alias: The alias of the `Dataset` (run scope, unnamed storage).
            kwargs: Keyword arguments to be passed to the `Dataset.push_data()` method.
        """
        dataset = await self.get_dataset(id=dataset_id, name=dataset_name, alias=dataset_alias)
        await dataset.push_data(data, **kwargs)

    def _should_retry_request(self, context: BasicCrawlingContext, error: Exception) -> bool:
        if context.request.no_retry or isinstance(error, NonRetryableError):
            return False

        # The user asked for this retry, so the retry limit doesn't apply.
        if isinstance(error, RetryRequestError):
            return True

        max_request_retries = context.request.max_retries
        if max_request_retries is None:
            max_request_retries = self._max_request_retries

        return context.request.retry_count < max_request_retries

    async def _check_url_after_redirects(self, context: TCrawlingContext) -> AsyncGenerator[TCrawlingContext, None]:
        """Ensure that the `loaded_url` still matches the enqueue strategy after redirects.

        Filter out links that redirect outside of the crawled domain or to unsupported URL schemes.
        """
        if context.request.loaded_url is not None:
            ok, reason = filter_url(
                target=context.request.loaded_url,
                strategy=context.request.enqueue_strategy,
                origin=context.request.url,
            )
            if not ok:
                raise ContextPipelineInterruptedError(
                    f'Skipping URL {context.request.loaded_url} (redirected from {context.request.url}): {reason}'
                )

        yield context

    def _create_enqueue_links_function(
        self, context: BasicCrawlingContext, extract_links: ExtractLinksFunction
    ) -> EnqueueLinksFunction:
        """Create a callback function for extracting links from parsed content and enqueuing them to the crawl.

        Args:
            context: The current crawling context.
            extract_links: Function used to extract links from the page.

        Returns:
            Awaitable that is used for extracting links from parsed content and enqueuing them to the crawl.
        """

        async def enqueue_links(
            *,
            selector: str | None = None,
            attribute: str | None = None,
            label: str | None = None,
            user_data: Mapping[str, JsonSerializable] | None = None,
            transform_request_function: Callable[[RequestOptions], RequestOptions | RequestTransformAction]
            | None = None,
            requests: Sequence[str | Request] | None = None,
            rq_id: str | None = None,
            rq_name: str | None = None,
            rq_alias: str | None = None,
            **kwargs: Unpack[EnqueueLinksKwargs],
        ) -> AddRequestsResult:
            kwargs.setdefault('strategy', 'same-hostname')

            if requests:
                if any((selector, attribute, label, user_data, transform_request_function)):
                    raise ValueError(
                        'You cannot provide `selector`, `attribute`, `label`, `user_data` or '
                        '`transform_request_function` arguments when `requests` is provided.'
                    )
                # Add directly passed requests.
                return await context.add_requests(requests, rq_id=rq_id, rq_name=rq_name, rq_alias=rq_alias, **kwargs)

            # The `limit` counts only the requests new to the request manager, so every link goes to `add_requests`.
            extract_kwargs = kwargs.copy()
            extract_kwargs.pop('limit', None)

            # Add requests from extracted links.
            return await context.add_requests(
                await extract_links(
                    selector=selector or 'a',
                    attribute=attribute or 'href',
                    label=label,
                    user_data=user_data,
                    transform_request_function=transform_request_function,
                    **extract_kwargs,
                ),
                rq_id=rq_id,
                rq_name=rq_name,
                rq_alias=rq_alias,
                **kwargs,
            )

        return enqueue_links

    def _enqueue_links_filter_iterator(
        self, request_iterator: Iterator[TRequestIterator], origin_url: str, **kwargs: Unpack[EnqueueLinksKwargs]
    ) -> Iterator[TRequestIterator]:
        """Filter requests based on the enqueue strategy and URL patterns."""
        parsed_origin_url = URL(origin_url)
        strategy = kwargs.get('strategy', 'all')

        if strategy == 'all' and not parsed_origin_url.host:
            self.log.warning('Skipping enqueue: Missing hostname in origin_url = %s.', origin_url)
            return

        # Each warning is emitted at most once per call.
        host_warned = False
        scheme_warned = False

        for request in request_iterator:
            if isinstance(request, CrawlingRequest):
                if request.enqueue_strategy != strategy:
                    request.enqueue_strategy = strategy
                target_url = request.url
            else:
                target_url = request
            parsed_target_url = URL(target_url)

            ok, reason = filter_url(target=parsed_target_url, strategy=strategy, origin=parsed_origin_url)
            if not ok:
                # Strategy mismatches are expected (most extracted links are external) so stay silent.
                # Scheme rejections and missing hostnames signal a misconfiguration upstream, so warn.
                if reason == UNSUPPORTED_SCHEME_MESSAGE:
                    if not scheme_warned:
                        self.log.warning('Skipping enqueue url %r: %s', target_url, reason)
                        scheme_warned = True
                elif not parsed_target_url.raw_host and not host_warned:
                    self.log.warning('Skipping enqueue url: Missing hostname in target_url = %s.', target_url)
                    host_warned = True
                continue

            if check_url_patterns(target_url, kwargs.get('include'), kwargs.get('exclude')):
                yield request

    async def _call_error_handler(self, context: TCrawlingContext | BasicCrawlingContext, error: Exception) -> None:
        if not self._error_handler:
            return

        try:
            await self._error_handler(context, error)
        except CriticalError:
            raise
        except Exception as e:
            context.request.state = RequestState.ERROR
            raise UserDefinedErrorHandlerError('Exception thrown in user-defined request error handler') from e
        except CancelledError as e:
            if (stray_error := as_error_unless_cancelled(e)) is None:
                raise
            context.request.state = RequestState.ERROR
            raise UserDefinedErrorHandlerError(
                'Exception thrown in user-defined request error handler'
            ) from stray_error

    async def _handle_request_retries(
        self,
        context: TCrawlingContext | BasicCrawlingContext,
        error: Exception,
        mark_as_failed: Callable[[], Awaitable[None]],
    ) -> None:
        if isinstance(error, CriticalError):
            # The error is raised again while its wrapper is handled, which would set its `__context__` to the wrapper.
            chained_error = error.__context__
            try:
                raise error
            finally:
                error.__context__ = chained_error

        request = context.request
        # The session is retired before the request goes back to the queue, so that its retry can't get the same one.
        retire_session = isinstance(error, SessionError)

        if self._abort_on_error:
            self._logger.error('Aborting crawler run due to error (abort_on_error=True)', exc_info=error)
            self._run.fail()

        await self._statistics.error_tracker.add(error=error, context=context)

        if self._should_retry_request(context, error):
            await self._call_error_handler(context, error)

            # The error handler can set `no_retry` to fail the request without another attempt.
            if not request.no_retry:
                request.retry_count += 1
                reduced_error = str(error).split('\n')[0]
                self.log.warning(
                    'Retrying request to %s due to: %s. %s',
                    context.request.url,
                    reduced_error,
                    get_one_line_error_summary_if_possible(error),
                )
                if retire_session:
                    context.session.retire()
                await self._reclaim_request(request)
                return

        if retire_session:
            context.session.retire()
        request.state = RequestState.ERROR
        await mark_as_failed()
        self._statistics.record_request_processing_failure(request.unique_key)
        await self._handle_failed_request(context, error)

    async def _handle_request_error(
        self,
        context: TCrawlingContext | BasicCrawlingContext,
        error: Exception,
        *,
        mark_session_bad: bool = True,
    ) -> None:
        request = context.request
        retry_count_before = request.retry_count
        can_retry = self._should_retry_request(context, error)
        # Tracked here rather than read from `handled_at`, since a request manager can set that before a mark that
        # times out has finished.
        marked_as_failed = False

        async def mark_as_failed() -> None:
            nonlocal marked_as_failed
            await self._mark_request_as_handled(request)
            marked_as_failed = True

        try:
            context.request.state = RequestState.ERROR_HANDLER

            try:
                await wait_for_extendable(
                    partial(self._handle_request_retries, context, error, mark_as_failed),
                    timeout=self._internal_timeout,
                    timeout_message=lambda timeout: (
                        f'Handling request failure timed out after {timeout.total_seconds()} seconds'
                    ),
                )
            except TimeoutError as timeout_error:
                request.state = RequestState.ERROR
                if marked_as_failed:
                    self._logger.warning(
                        'The failed request handler of %s was cancelled: %s', request.url, timeout_error
                    )
                elif can_retry and not request.no_retry:
                    self._logger.warning('Retrying request to %s due to: %s', request.url, timeout_error)
                    # The retry is counted, so that an error handler that always times out can't retry it forever,
                    # unless the error is a `RetryRequestError`.
                    if request.retry_count == retry_count_before:
                        request.retry_count += 1
                    if isinstance(error, SessionError):
                        context.session.retire()
                    await self._reclaim_request(request)
                else:
                    raise
        except (UserDefinedErrorHandlerError, CriticalError):
            context.request.state = RequestState.ERROR
            raise
        except Exception as secondary_error:
            self._logger.exception(
                'An exception occurred during handling of failed request. This places the crawler '
                'and its underlying storages into an unknown state and crawling will be terminated.',
                exc_info=secondary_error,
            )
            context.request.state = RequestState.ERROR
            raise

        # The router looks up the route after the navigation, so a missing route counts as a good use of the session,
        # the same as a handled request. So does a navigation that downloads a file. Without the file, the response may
        # be an error with an attachment header, which Chromium also reports as a download.
        file_downloaded = isinstance(error, DownloadStartedError) and error.download is not None

        # A session error has already retired the session.
        if isinstance(error, MissingRouteError) or file_downloaded:
            context.session.mark_good()
        elif mark_session_bad and not isinstance(error, SessionError):
            context.session.mark_bad()

    async def _handle_failed_request(self, context: TCrawlingContext | BasicCrawlingContext, error: Exception) -> None:
        self._logger.error(
            'Request to %s failed and reached maximum retries\n %s',
            context.request.url,
            self._get_message_from_error(error),
        )

        if self._failed_request_handler:
            try:
                await self._failed_request_handler(context, error)
            except CriticalError:
                raise
            except Exception as e:
                raise UserDefinedErrorHandlerError('Exception thrown in user-defined failed request handler') from e
            except CancelledError as e:
                if (stray_error := as_error_unless_cancelled(e)) is None:
                    raise
                raise UserDefinedErrorHandlerError(
                    'Exception thrown in user-defined failed request handler'
                ) from stray_error

    async def _handle_skipped_request(self, request: Request, reason: SkippedReason) -> None:
        # A skipped request isn't part of the request that found it, so its writes stay when that request fails.
        with direct_storage_access():
            if self._on_skipped_request:
                try:
                    await self._on_skipped_request(request, reason)
                except Exception as e:
                    raise UserDefinedErrorHandlerError(
                        'Exception thrown in user-defined skipped request callback'
                    ) from e
                except CancelledError as e:
                    if (stray_error := as_error_unless_cancelled(e)) is None:
                        raise
                    raise UserDefinedErrorHandlerError(
                        'Exception thrown in user-defined skipped request callback'
                    ) from stray_error

    def _get_message_from_error(self, error: Exception) -> str:
        """Get error message summary from exception.

        Custom processing to reduce the irrelevant traceback clutter in some cases.
        """
        traceback_parts = traceback.format_exception(type(error), value=error, tb=error.__traceback__, chain=True)
        used_traceback_parts = traceback_parts

        if (
            isinstance(error, asyncio.exceptions.TimeoutError)
            and traceback_parts
            and self._request_handler_timeout_text in traceback_parts[-1]
        ) or isinstance(error, UserHandlerTimeoutError):
            used_traceback_parts = reduce_asyncio_timeout_error_to_relevant_traceback_parts(error)
            used_traceback_parts.extend(traceback_parts[-1:])

        return ''.join(used_traceback_parts).strip('\n')

    def _get_only_inner_most_exception(self, error: BaseException) -> BaseException:
        """Get innermost exception by following __cause__ and __context__ attributes of exception."""
        if error.__cause__:
            return self._get_only_inner_most_exception(error.__cause__)
        if error.__context__:
            return self._get_only_inner_most_exception(error.__context__)
        # No __cause__ and no __context__, this is as deep as it can get.
        return error

    def _prepare_send_request_function(
        self,
        session: ISession,
        proxy_info: ProxyInfo | None,
        register_deferred_cleanup: Callable[[DeferredCleanupCallback], None],
    ) -> SendRequestFunction:
        async def send_request(
            url: str,
            *,
            method: HttpMethod = 'GET',
            payload: HttpPayload | None = None,
            headers: HttpHeaders | dict[str, str] | None = None,
            cookies: SessionCookies | None = None,
            timeout: timedelta | Literal['default'] | None = 'default',
            ignore_tls_errors: bool = False,
        ) -> HttpResponse:
            response = await self._http_client.send_request(
                url=url,
                method=method,
                payload=payload,
                headers=headers,
                session=session,
                cookies=cookies,
                proxy_info=proxy_info,
                timeout=timeout,
                ignore_tls_errors=ignore_tls_errors,
            )
            # A response whose body the handler never read would hold its connection open.
            register_deferred_cleanup(response.aclose)
            return response

        return send_request

    @staticmethod
    async def _unavailable_send_request(*_args: Any, **_kwargs: Any) -> HttpResponse:
        # A request sent without the session's proxy could expose the host's IP address.
        raise RuntimeError('Taking a session for the request failed, so `send_request` is unavailable.')

    def _prepare_extend_timeout_function(self, request: CrawlingRequest) -> ExtendTimeoutFunction:
        loop = asyncio.get_running_loop()

        async def extend_timeout(delta: timedelta) -> None:
            if delta <= timedelta(0):
                raise ValueError(f'The timeout extension must be positive, got {delta.total_seconds()} seconds.')

            # The timeouts can only be extended on their own event loop. A thread started without the context of the
            # request would also find no timeout to extend.
            if asyncio.get_running_loop() is not loop:
                raise RuntimeError('The timeout can only be extended from the event loop the crawler runs on.')

            extend_active_timeouts(delta)

            # A failed extension must not fail the request that asked for more time.
            try:
                request_manager = await self.get_request_manager()
                await request_manager.extend_request_processing_time(request, delta)
            except Exception:
                self._logger.debug(
                    'Extending the request processing time failed', exc_info=True, extra=request_log_extra(request)
                )

        return extend_timeout

    def _convert_url_to_absolute_url_iterator(
        self, urls: Sequence[str | Request], base_url: str
    ) -> Iterator[str | CrawlingRequest]:
        """Convert relative URL strings to absolute URLs and `Request` objects to `CrawlingRequest` objects.

        A `CrawlingRequest`, such as one that `enqueue_links` builds, is used as is and gets the crawl depth and enqueue
        strategy set. Any other `Request` is copied, so the caller's object doesn't change.
        """
        for url in urls:
            if isinstance(url, CrawlingRequest):
                yield url
            elif isinstance(url, Request):
                yield CrawlingRequest.from_request(url)
            elif not is_url_absolute(url):
                yield convert_to_absolute_url(base_url, url)
            else:
                yield url

    async def _add_requests(
        self,
        origin: CrawlingRequest,
        requests: Sequence[str | Request],
        *,
        rq_id: str | None = None,
        rq_name: str | None = None,
        rq_alias: str | None = None,
        **kwargs: Unpack[EnqueueLinksKwargs],
    ) -> AddRequestsResult:
        """Add requests found while processing the `origin` request, and wait until every batch is processed."""
        limit = kwargs.get('limit')
        if limit is not None:
            # A limit of 0 or less adds nothing.
            limit = max(0, limit)

        adds_to_other_queue = bool(rq_id or rq_name or rq_alias)
        if adds_to_other_queue:
            request_manager: RequestManager = await RequestQueue.open(
                id=rq_id,
                name=rq_name,
                alias=rq_alias,
                storage_backend=self._service_locator.get_storage_backend(),
                configuration=self._service_locator.get_configuration(),
            )
        else:
            request_manager = await self.get_request_manager()

        context_aware_requests = list[CrawlingRequest]()
        base_url = kwargs.get('base_url') or origin.loaded_url or origin.url
        requests_iterator = self._convert_url_to_absolute_url_iterator(requests, base_url)
        filter_requests_iterator = self._enqueue_links_filter_iterator(requests_iterator, origin.url, **kwargs)
        for dst in filter_requests_iterator:
            # Build `Request` objects only after the filter, since `Request` rejects the URL schemes the filter skips.
            dst_request = (
                dst
                if isinstance(dst, CrawlingRequest)
                else CrawlingRequest.from_url(dst, enqueue_strategy=kwargs.get('strategy'))
            )
            # Update the crawl depth of the request.
            dst_request.crawl_depth = origin.crawl_depth + 1

            if self._max_crawl_depth is None or dst_request.crawl_depth <= self._max_crawl_depth:
                context_aware_requests.append(dst_request)

        if not context_aware_requests:
            return AddRequestsResult()

        if adds_to_other_queue:
            # The crawler doesn't crawl another queue, so `max_requests_per_crawl` doesn't apply to it.
            max_new_requests = limit
        else:
            max_new_requests = await self._get_max_new_requests(request_manager, limit=limit)

        # The request succeeds only once every batch is added, so a batch that fails fails the request. The batches go
        # without a pause, which would use up the time of the request handler.
        result = await request_manager.add_requests(
            context_aware_requests,
            wait_time_between_batches=timedelta(0),
            wait_for_all_requests_to_be_added=True,
            max_new_requests=max_new_requests,
        )
        await self._handle_requests_over_limit(
            result.requests_over_limit, max_new_requests=max_new_requests, limit=limit
        )
        return result

    async def _get_max_new_requests(self, request_manager: RequestManager, *, limit: int | None) -> int | None:
        """Return how many new requests `request_manager` may get under `limit` and `max_requests_per_crawl`.

        The requests counted towards `max_requests_per_crawl` and those pending in `request_manager` use up its part.
        Until a run loads the statistics, only the pending ones count, so more requests may be added than the crawler
        then processes.
        """
        if self._max_requests_per_crawl is None:
            return limit

        # The statistics turn active before they load their state, so the state is read only once it's loaded.
        statistics_loaded = self._statistics._state.is_loaded  # noqa: SLF001
        requests_total = self._statistics.state.requests_total if statistics_loaded else 0
        pending_count = await request_manager.get_pending_count()
        remaining = max(0, self._max_requests_per_crawl - requests_total - pending_count)
        return remaining if limit is None else min(remaining, limit)

    async def _handle_requests_over_limit(
        self, requests: Sequence[Request], *, max_new_requests: int | None, limit: int | None
    ) -> None:
        """Report the requests that an add left out once it reached `max_new_requests`."""
        if not requests:
            return

        # `max_new_requests` differs from `limit` only when `max_requests_per_crawl` leaves fewer new requests.
        if max_new_requests != limit:
            self._logger_once.log(
                'The crawler reached its limit of %s requests per crawl, so it adds no more requests.',
                self._max_requests_per_crawl,
                key='max_requests_per_crawl_reached',
            )

        # Only the callback reads the skipped requests.
        if self._on_skipped_request is None:
            return

        await asyncio.gather(*(self._handle_skipped_request(request, 'limit') for request in requests))

    async def _commit_request_handler_result(
        self, context: BasicCrawlingContext, transaction: StorageTransaction
    ) -> None:
        """Apply the storage writes that processing the request of `context` recorded in `transaction`."""
        await transaction.commit(timeout=self._internal_timeout)
        self._logger.debug('Committed the request handler result', extra=request_log_extra(context.request))

    async def __is_finished_function(self) -> bool:
        self._stop_if_max_requests_count_exceeded()
        if self._run.stop_requested:
            self._logger.info('The crawler has finished all the remaining ongoing requests and will shut down now.')
            return True

        if self._run.failed:
            return True

        if self._keep_alive:
            return False

        request_manager = await self.get_request_manager()
        readiness = await request_manager.check_readiness()

        # The pool asks only while none of this crawler's requests are in flight, so none of them can still enqueue
        # new work or end the stall.
        if readiness.status == 'stalled':
            error = PersistentRateLimitError(f'Giving up: {readiness.reason}')
            self._logger.error("Giving up the crawl because the request manager can't make progress.", exc_info=error)
            raise error

        return readiness.status == 'finished'

    async def __is_task_ready_function(self) -> bool:
        self._stop_if_max_requests_count_exceeded()
        if self._run.stop_requested:
            self._run.log_once(
                'No new requests are allowed because the `stop()` method has been called. '
                'Ongoing requests will be allowed to complete.',
                key='shutting_down',
            )
            return False

        # The pool asks whether the run is finished only once nothing is in flight, so stop taking new requests here.
        if self._run.failed:
            return False

        request_manager = await self.get_request_manager()
        readiness = await request_manager.check_readiness()

        # The run can fail while the request manager is being asked.
        if self._run.failed:
            return False

        # Without a wake-up, a paced crawl would resume only at the pool's next poll.
        if readiness.status == 'waiting' and readiness.ready_at is not None:
            self._run.schedule_wake(readiness.ready_at)

        return readiness.status == 'ready'

    async def __run_task_function(self, task_id: str) -> None:  # noqa: ARG002
        # The pool can start a task it booked before another task failed the run.
        if self._run.failed:
            return

        request_manager = await self.get_request_manager()

        fetched_request = await wait_for(
            request_manager.fetch_next_request,
            timeout=self._internal_timeout,
            timeout_message=f'Fetching next request failed after {self._internal_timeout.total_seconds()} seconds',
        )

        if fetched_request is None:
            return

        # A failure before the copy exists, such as a `user_data` value that can't be copied, reclaims the fetched
        # request.
        request: Request = fetched_request
        deferred_cleanup: list[Callable[[], Awaitable[None]]] = []

        try:
            # Request managers match requests by `unique_key`, so they accept the copy back in `reclaim_request` and
            # `mark_request_as_handled`.
            request = CrawlingRequest.from_request(fetched_request)
            await self.__process_request(request, deferred_cleanup)
        except BaseException as error:
            # The error ends the run, unless another one has ended it already. Failing it first keeps the pool from
            # starting new requests while the reclaim and the deferred cleanups, such as closing a page, still run. A
            # task that is being cancelled doesn't end the run, so it doesn't fail it.
            current_task = asyncio.current_task()
            ends_run = not self._run.failed and current_task is not None and current_task.cancelling() == 0
            if ends_run:
                self._run.fail()

            # Only the error that fails the run first logs this line. It keeps to one line, since `run()` raises the
            # error or the pool logs it, both with its traceback.
            if ends_run and isinstance(error, CriticalError):
                self._logger.error(  # noqa: TRY400
                    'A critical error in %s ends the crawl once the requests in progress finish: %s', request.url, error
                )

            # A request left in progress would hold up any later `run()` on the same request manager. A request marked
            # as handled isn't reclaimed, since some request managers, such as the Apify platform queue, would process
            # it again. The reclaim runs as a task, since anyio cancel scopes keep cancelling every await.
            if not request.was_already_handled:
                reclaim = asyncio.create_task(self.__reclaim_request_after_failure(request))
                while not reclaim.done():
                    with suppress(CancelledError):
                        await asyncio.shield(reclaim)
            raise
        finally:
            for cleanup in deferred_cleanup:
                try:
                    await cleanup()
                except Exception:
                    self._logger.exception('Error in deferred cleanup')
                except CancelledError as e:
                    if (stray_error := as_error_unless_cancelled(e)) is None:
                        raise
                    self._logger.exception('Error in deferred cleanup', exc_info=stray_error)

    async def __reclaim_request_after_failure(self, request: Request) -> None:
        try:
            await self._reclaim_request(request)
        except (Exception, CancelledError):
            # The caller awaits this task through a shield, so only the reclaim itself or the shutdown of the event loop
            # can raise a `CancelledError` here. The original exception is raised anyway, so this one is only logged.
            self._logger.warning('Failed to reclaim the unfinished request %s', request.url, exc_info=True)

    async def __process_request(
        self, request: CrawlingRequest, deferred_cleanup: list[Callable[[], Awaitable[None]]]
    ) -> None:
        if not (await self._is_allowed_based_on_robots_txt_file(request.url)):
            self._logger.warning(
                'Skipping request %s (%s) because it is disallowed based on robots.txt', request.url, request.unique_key
            )

            request.state = RequestState.SKIPPED
            await self._mark_request_as_handled(request)
            await self._handle_skipped_request(request, 'robots_txt')
            return

        self._logger.debug('Processing request', extra=request_log_extra(request))

        # TODO: Revisit the session binding with the error handling sync.
        # https://github.com/apify/crawlee-python/issues/1739
        bound_session_unusable = False
        session_error: Exception | None = None
        try:
            if request.session_id:
                session = await self._get_session_by_id(request.session_id)
                if session is None:
                    bound_session_unusable = True
                    # The failed request handler gets the unusable session from the built-in pool, or a retired
                    # stand-in.
                    if isinstance(self._session_pool, SessionPool):
                        session = self._session_pool._state.current_value.sessions.get(request.session_id)  # noqa: SLF001
                    if session is None:
                        session = Session(id=request.session_id, retired=True)
            else:
                session = await self._get_session()
        except Exception as error:
            # A session pool that is no longer active can't serve any other request either.
            if not self._session_pool.active:
                raise
            # The request fails with the error, and its handlers get a retired stand-in without a proxy.
            session_error = error
            session = Session(id=request.session_id, retired=True)
        proxy_info = session.proxy_info
        transaction = None
        if self._transactional_storage:
            transaction = StorageTransaction(
                defer_request_queue_adds=self._storage_write_policy.request_queue == 'deferred'
            )
        send_request = (
            self._prepare_send_request_function(session, proxy_info, deferred_cleanup.append)
            if session_error is None
            else self._unavailable_send_request
        )

        context = BasicCrawlingContext(
            request=request,
            session=session,
            proxy_info=proxy_info,
            send_request=send_request,
            add_requests=partial(self._add_requests, request),
            push_data=self._push_data,
            get_key_value_store=self.get_key_value_store,
            use_state=self.use_state,
            log=self._logger,
            register_deferred_cleanup=deferred_cleanup.append,
            extend_timeout=self._prepare_extend_timeout_function(request),
        )

        self._statistics.record_request_processing_start(request.unique_key)

        if session_error is not None:
            await self._handle_request_error(context, session_error, mark_session_bad=False)
            return

        try:
            request.state = RequestState.REQUEST_HANDLER

            try:
                if bound_session_unusable:
                    raise RequestCollisionError(
                        f'The Session (id: {request.session_id}) bound to the Request is no longer usable'
                    )
                # In a transaction, the writes of a request that fails are dropped, and its error handlers write to the
                # storages directly.
                storage_scope = transaction.activate() if transaction is not None else nullcontext()
                with storage_scope:
                    await self._run_request_handler(context=context)
            except TimeoutError as e:
                raise RequestHandlerError(e, context) from e

        except RequestCollisionError as request_error:
            request.no_retry = True
            await self._handle_request_error(context, request_error)

        except RequestHandlerError as primary_error:
            if isinstance(primary_error.wrapped_exception, RequestThrottledError) and await self._report_rate_limit(
                request, primary_error.wrapped_exception
            ):
                await self._defer_throttled_request(request, primary_error.wrapped_exception)
                return

            primary_error = cast(
                'RequestHandlerError[TCrawlingContext]', primary_error
            )  # valid thanks to ContextPipeline

            self._logger.debug(
                'An exception occurred in the user-defined request handler',
                exc_info=primary_error.wrapped_exception,
            )
            await self._handle_request_error(primary_error.crawling_context, primary_error.wrapped_exception)

        except ContextPipelineInterruptedError as interrupted_error:
            self._logger.debug('The context pipeline was interrupted', exc_info=interrupted_error)

            await self._mark_request_as_handled(request)

        except ContextPipelineInitializationError as initialization_error:
            wrapped = initialization_error.wrapped_exception
            if isinstance(wrapped, RequestThrottledError) and await self._report_rate_limit(request, wrapped):
                await self._defer_throttled_request(request, wrapped)
                return

            self._logger.debug(
                'An exception occurred during the initialization of crawling context',
                exc_info=initialization_error,
            )
            await self._handle_request_error(context, initialization_error.wrapped_exception)

        except ContextPipelineFinalizationError as finalization_error:
            self._logger.debug(
                'An exception occurred during the finalization of crawling context',
                exc_info=finalization_error,
                extra=request_log_extra(request),
            )
            # A middleware cleanup error isn't the session's fault.
            await self._handle_request_error(context, finalization_error.wrapped_exception, mark_session_bad=False)

        except Exception as internal_error:
            self._logger.exception(
                'An exception occurred during handling of a request. This places the crawler '
                'and its underlying storages into an unknown state and crawling will be terminated.',
                exc_info=internal_error,
            )
            raise

        else:
            if transaction is not None:
                try:
                    await self._commit_request_handler_result(context, transaction)
                except Exception as storage_error:
                    self._logger.debug(
                        'Failed to store the request result', exc_info=storage_error, extra=request_log_extra(request)
                    )
                    # The writes are stored, so the request is marked as failed rather than processed again by a later
                    # run.
                    if isinstance(storage_error, CriticalError) and transaction.is_committed:
                        request.state = RequestState.ERROR
                        await self._mark_request_as_handled(request)
                        self._statistics.record_request_processing_failure(request.unique_key)
                        raise
                    # A storage error isn't the session's fault.
                    await self._handle_request_error(context, storage_error, mark_session_bad=False)
                    return

            request.state = RequestState.DONE
            # A mark that fails twice ends the crawl. The request manager then can't record finished requests, and a
            # retry would run the handler and push its items again.
            await self._mark_request_as_handled(request)

            if session.is_usable:
                session.mark_good()

            self._statistics.record_request_processing_success(request.unique_key)
            self._logger.debug('Request handled', extra=request_log_extra(request))

    async def _report_rate_limit(self, request: CrawlingRequest, error: RequestThrottledError) -> bool:
        """Report a rate limit for the request's URL and check whether the request manager took responsibility for it.

        Only then is a `RequestThrottledError` deferred, since otherwise the request would be dispatched again at once.
        Logs a one-time warning when the manager refuses, since the error is then handled as an ordinary error.
        """
        # A second report of the same refusal could arrive after its backoff has ended and count as a new refusal.
        if error._reported:  # noqa: SLF001
            return True

        request_manager = await self.get_request_manager()
        # An error raised from here would bypass the request error handling and end the crawl.
        try:
            accepted = request_manager.record_pacing_signal(RateLimitedSignal(request.url))
        except Exception:
            self._logger.exception(
                (
                    'The request manager failed to record a rate limit for %s, so the '
                    '`RequestThrottledError` is handled as an ordinary error.'
                ),
                request.url,
            )
            return False

        if accepted:
            error._reported = True  # noqa: SLF001
            return True

        self._logger_once.log(
            "`RequestThrottledError` was raised for %s, but the crawler's request manager does not pace its domain, "
            "so it's handled as an ordinary error. Pass a `ThrottlingRequestManager` covering the domain as "
            '`request_manager` to retry such requests once the domain stops rate-limiting.',
            request.url,
            key='throttled_error_without_backoff',
            level=logging.WARNING,
        )
        return False

    async def _defer_throttled_request(self, request: CrawlingRequest, error: RequestThrottledError) -> None:
        """Give a rate-limited request back to the request manager without counting a failure or a retry."""
        # User code may raise the same instance again for a later refusal, which then has to be reported anew.
        error._reported = False  # noqa: SLF001
        request.state = RequestState.ERROR_HANDLER
        self._logger.debug(
            'Deferring request because its domain is rate-limiting us. %s', error, extra=request_log_extra(request)
        )
        await self._reclaim_request(request, forefront=True)
        self._statistics.record_request_processing_deferral(request.unique_key)

    async def _run_request_handler(self, context: BasicCrawlingContext) -> None:
        context.request.state = RequestState.BEFORE_NAV
        await self._context_pipeline(context, self._run_router)

    async def _run_router(self, context: TCrawlingContext) -> None:
        request_handler_timeout = self._resolve_request_handler_timeout(context.request.label)
        await wait_for_extendable(
            lambda: self.router(context),
            timeout=request_handler_timeout,
            timeout_message=lambda timeout: f'{self._request_handler_timeout_text} {timeout.total_seconds()} seconds',
        )

    def _resolve_request_handler_timeout(self, label: str | None) -> timedelta:
        """Get the timeout of the router handler for the label, or the crawler's own if the handler doesn't set one."""
        route_timeout = self.router.get_request_handler_timeout(label)
        return self._request_handler_timeout if route_timeout is None else route_timeout

    def _raise_for_error_status_code(self, status_code: int) -> None:
        """Raise an exception if the given status code is considered an error.

        Args:
            status_code: The HTTP status code to check.

        Raises:
            HttpStatusCodeError: If the status code represents a server error or is explicitly configured as an error.
            HttpClientStatusCodeError: If the status code represents a client error.
        """
        is_ignored_status = status_code in self._ignore_http_error_status_codes
        is_explicit_error = status_code in self._additional_http_error_status_codes

        if is_explicit_error:
            raise HttpStatusCodeError('Error status code (user-configured) returned.', status_code)

        if is_status_code_client_error(status_code) and not is_ignored_status:
            raise HttpClientStatusCodeError('Client error status code returned', status_code)

        if is_status_code_server_error(status_code) and not is_ignored_status:
            raise HttpStatusCodeError('Error status code returned', status_code)

    def _record_rate_limit_status_code(
        self,
        status_code: int,
        *,
        request_url: str,
        retry_after_header: str | None = None,
    ) -> bool:
        """Record a 429 Too Many Requests response so the request's domain gets a backoff.

        Rate limiting is independent of session blocking, so this runs for every response regardless of
        `retry_on_blocked`.

        Args:
            status_code: The HTTP status code to check.
            request_url: The request URL, used for per-domain rate limit tracking.
            retry_after_header: The value of the `Retry-After` response header, if present.

        Returns:
            True if the request manager took responsibility for the 429, so the request should be deferred.
        """
        if status_code != HTTPStatus.TOO_MANY_REQUESTS:
            return False

        # Not `get_request_manager()`: the sub crawlers of `AdaptivePlaywrightCrawler` run this without a manager of
        # their own, and opening one would leave an unused queue behind.
        manager = self._request_manager
        signal = RateLimitedSignal(request_url, wait=parse_retry_after_header(retry_after_header))
        if manager is not None and manager.record_pacing_signal(signal):
            return True

        domain = URL(request_url).host or request_url
        self._logger_once.log(
            '"%s" responded with HTTP 429 (Too Many Requests), but the crawler\'s request manager does not pace that '
            'domain, so the response is handled like any other, with no per-domain delay. Pass a '
            '`ThrottlingRequestManager` covering "%s" as `request_manager` to honor `Retry-After` and apply '
            'exponential backoff instead.',
            domain,
            domain,
            key=f'rate_limit_not_paced:{domain}',
            level=logging.WARNING,
        )
        return False

    def _raise_for_session_blocked_status_code(self, status_code: int) -> None:
        """Raise an exception if the given status code indicates the session is blocked.

        Args:
            status_code: The HTTP status code to check.

        Raises:
            SessionError: If the status code indicates the session is blocked.
        """
        if status_code in self._blocked_status_codes:
            raise SessionError(f'Assuming the session is blocked based on HTTP status code {status_code}')

    async def _is_allowed_based_on_robots_txt_file(self, url: str) -> bool:
        """Check if the URL is allowed based on the robots.txt file.

        Args:
            url: The URL to verify against robots.txt rules. Returns True if crawling this URL is permitted.
        """
        if not self._respect_robots_txt_file:
            return True
        robots_txt_file = await self._get_robots_txt_file_for_url(url)
        if not robots_txt_file:
            return True

        crawl_delay = robots_txt_file.get_crawl_delay()
        if crawl_delay is not None:
            await self._apply_crawl_delay(url, crawl_delay)

        return robots_txt_file.is_allowed(url)

    async def _apply_crawl_delay(self, url: str, delay_seconds: float) -> None:
        """Hand a robots.txt crawl-delay to the request manager, warning if it won't be honored.

        A delay longer than `_MAX_CRAWL_DELAY` is capped, with a warning.
        """
        capped = delay_seconds > self._MAX_CRAWL_DELAY.total_seconds()
        interval = self._MAX_CRAWL_DELAY if capped else timedelta(seconds=delay_seconds)
        # robots.txt is per origin. `hostname` is the closest pacing scope and errs wide, as HTTP and HTTPS to one host
        # share a clock.
        signal = MinIntervalSignal(url, interval=interval, scope='hostname')
        request_manager = await self.get_request_manager()
        domain = URL(url).host or url
        # An error raised from here would fail `add_requests` or end the crawl.
        try:
            accepted = request_manager.record_pacing_signal(signal)
        except Exception as exc:
            self._logger_once.log(
                'The request manager failed to record the robots.txt crawl-delay for "%s" (%r), so its requests will '
                'not be paced.',
                domain,
                exc,
                key=f'crawl_delay_failed:{domain}',
                level=logging.ERROR,
            )
            return

        if accepted:
            if capped:
                self._logger_once.log(
                    'The robots.txt crawl-delay of %ss for "%s" exceeds the maximum of %s, so its requests will be '
                    'paced at the maximum.',
                    delay_seconds,
                    domain,
                    format_duration(self._MAX_CRAWL_DELAY),
                    key=f'crawl_delay_capped:{domain}',
                    level=logging.WARNING,
                )
            return

        self._logger_once.log(
            'robots.txt for "%s" defines a crawl-delay of %ss, but the crawler\'s request manager does not pace that '
            'domain, so its requests will not be paced. Pass a `ThrottlingRequestManager` covering "%s" as '
            '`request_manager`.',
            domain,
            delay_seconds,
            domain,
            key=f'crawl_delay_not_paced:{domain}',
            level=logging.WARNING,
        )

    async def _get_robots_txt_file_for_url(self, url: str) -> RobotsTxtFile | None:
        """Get the RobotsTxtFile for a given URL.

        Args:
            url: The URL whose domain will be used to locate and fetch the corresponding robots.txt file.
        """
        if not self._respect_robots_txt_file:
            return None
        origin_url = str(URL(url).origin())
        robots_txt_file = self._robots_txt_file_cache.get(origin_url)
        if robots_txt_file:
            return robots_txt_file

        async with self._robots_txt_lock:
            # Check again if the robots.txt file is already cached after acquiring the lock
            robots_txt_file = self._robots_txt_file_cache.get(origin_url)
            if robots_txt_file:
                return robots_txt_file

            # `add_requests()` checks robots.txt before `run()` enters the session pool. The crawler enters its own pool
            # here, and a passed pool has to be entered by then, as for `run()`.
            if not self._session_pool.active:
                if self._session_pool not in self._owned_collaborators:
                    raise RuntimeError(
                        f'The {type(self._session_pool).__name__} passed to the crawler is not active. Enter it with '
                        '`async with` before adding requests to the crawler.'
                    )
                await self._session_pool.__aenter__()

            # If not cached, fetch the robots.txt file
            try:
                robots_txt_file = await asyncio.wait_for(
                    self._find_txt_file_for_url(url), timeout=self._ROBOTS_TXT_TIMEOUT.total_seconds()
                )
            except Exception as exc:
                reason = 'timed out' if isinstance(exc, TimeoutError) else f'failed with {exc!r}'
                self._logger.warning(
                    'Fetching the robots.txt file of %s %s, so all its URLs are allowed.', origin_url, reason
                )
                robots_txt_file = await RobotsTxtFile.from_content(url, 'User-agent: *\nAllow: /')

            self._robots_txt_file_cache[origin_url] = robots_txt_file
            return robots_txt_file

    async def _find_txt_file_for_url(self, url: str) -> RobotsTxtFile:
        """Find the robots.txt file for a given URL.

        Every attempt fetches the file with the cookies and through the proxy of a session from the session pool. When
        all attempts fail, the error of the last one is raised.

        Args:
            url: The URL whose domain will be used to locate and fetch the corresponding robots.txt file.
        """
        for attempt in range(1, self._ROBOTS_TXT_MAX_ATTEMPTS + 1):
            try:
                session = await self._session_pool.get_session()
                # Without saving, the session cookies are still sent, but the response cookies go to a copy.
                cookies = None if self._save_response_cookies else SessionCookies(session.cookies)
                return await RobotsTxtFile.find(url, self._robots_txt_http_client, session=session, cookies=cookies)
            except Exception:
                if attempt == self._ROBOTS_TXT_MAX_ATTEMPTS:
                    raise

        raise RuntimeError('Unreachable code')

    def _set_status_message(
        self,
        message: str,
        *,
        level: LogLevel,
        is_terminal: bool = False,
    ) -> list[asyncio.Task[None]]:
        """Log a status message for the crawler and emit it as a `STATUS_MESSAGE` event.

        Args:
            message: The status message.
            level: The logging level for the message.
            is_terminal: Whether this is the final status message of the run.

        Returns:
            The tasks of the listeners that the event started.
        """
        self.log.log(string_to_log_level(level), message)

        event_manager = self._service_locator.get_event_manager()
        event_data = EventStatusMessageData(
            crawler_id=self._id,
            message=message,
            is_status_message_terminal=is_terminal,
            level=level,
        )
        return event_manager.emit(event=Event.STATUS_MESSAGE, event_data=event_data)

    async def _set_terminal_status_message(self) -> None:
        """Log and emit the final status message of the run and wait for its listeners, up to `close_timeout`."""
        state = self._statistics.state
        listener_tasks = self._set_status_message(
            f'Finished! Total {state.requests_succeeded + state.requests_failed} requests: '
            f'{state.requests_succeeded} succeeded, {state.requests_failed} failed.',
            level='INFO',
            is_terminal=True,
        )
        await wait_for_all_tasks_to_finish(
            tasks=listener_tasks,
            logger=self._logger,
            timeout=self._service_locator.get_event_manager().close_timeout,
        )

    async def _crawler_state_task(self) -> None:
        """Log and emit the periodic status message of the crawler."""
        current_state = self.statistics.state

        if (
            failed_requests := current_state.requests_failed
            - (self._run.previous_state or current_state).requests_failed
        ) > 0:
            message = f'Experiencing problems, {failed_requests} failed requests since last status update.'
        else:
            request_manager = await self.get_request_manager()
            total_count = await request_manager.get_total_count()
            if total_count is not None and total_count > 0:
                pages_info = f'{self._statistics.state.requests_succeeded}/{total_count}'
            else:
                pages_info = str(self._statistics.state.requests_succeeded)

            desired_concurrency = (
                self._concurrency_system.desired_concurrency if self._concurrency_system is not None else 0
            )

            message = (
                f'Crawled {pages_info} pages, {self._statistics.state.requests_failed} failed requests, '
                f'desired concurrency {desired_concurrency}.'
            )

        if self._status_message_callback:
            new_message = await self._status_message_callback(current_state, self._run.previous_state, message)
            if new_message:
                self._set_status_message(new_message, level='INFO')
        else:
            self._set_status_message(message, level='INFO')

        # `Statistics` updates its state in place, so the next status update compares against a copy.
        self._run.previous_state = current_state.model_copy(deep=True)

    async def _mark_request_as_handled(self, request: Request) -> None:
        request_manager = await self.get_request_manager()

        async def mark() -> None:
            await wait_for(
                lambda: request_manager.mark_request_as_handled(request),
                timeout=self._internal_timeout,
                timeout_message='Marking request as handled timed out after '
                f'{self._internal_timeout.total_seconds()} seconds',
            )

        try:
            await mark()
        except Exception as error:
            # A mark can take effect and still fail, such as a database call that commits and then times out. A request
            # manager doesn't fail on a request that is already handled, so a second attempt is safe either way.
            self._logger.warning('Failed to mark request to %s as handled, trying again: %s', request.url, error)
            await mark()
        self._run.handled_request = True

    async def _reclaim_request(self, request: Request, *, forefront: bool = False) -> None:
        request_manager = await self.get_request_manager()
        await wait_for(
            lambda: request_manager.reclaim_request(request, forefront=forefront),
            timeout=self._internal_timeout,
            timeout_message=f'Reclaiming request timed out after {self._internal_timeout.total_seconds()} seconds',
        )
