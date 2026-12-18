from __future__ import annotations

import dataclasses
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated, Any, Literal, Protocol, TypedDict, TypeVar, cast, overload

from pydantic import ConfigDict, Field, PlainValidator, RootModel

from crawlee._utils.docs import docs_group
from crawlee._utils.ids import validate_key, validate_key_not_empty

if TYPE_CHECKING:
    import json
    import logging
    import re
    from collections.abc import Awaitable, Coroutine, MutableMapping, Sequence
    from datetime import timedelta
    from typing import NotRequired, Required, Self, Unpack

    from crawlee import Glob, Request
    from crawlee._request import CrawlingRequest, RequestOptions
    from crawlee.configuration import Configuration
    from crawlee.http_clients import HttpResponse
    from crawlee.proxy_configuration import ProxyInfo
    from crawlee.sessions import SessionCookies
    from crawlee.sessions._types import ISession
    from crawlee.storage_backends import StorageBackend
    from crawlee.storages import KeyValueStore
    from crawlee.storages._utils import DatasetItemSnapshots

    JsonSerializable = Mapping[str, 'JsonSerializable'] | Sequence['JsonSerializable'] | str | int | float | bool | None
else:
    from pydantic import JsonValue as JsonSerializable

T = TypeVar('T')

HttpMethod = Literal['GET', 'HEAD', 'POST', 'PUT', 'DELETE', 'CONNECT', 'OPTIONS', 'TRACE', 'PATCH']

HttpPayload = bytes

DeferredCleanupCallback = Callable[[], 'Awaitable[Any]']
"""An async callback to be called after request processing completes (including error handlers)."""

RequestTransformAction = Literal['skip', 'unchanged']

EnqueueStrategy = Literal['all', 'same-domain', 'same-hostname', 'same-origin']
"""Enqueue strategy to be used for determining which links to extract and enqueue."""

SkippedReason = Literal['robots_txt']

LogLevel = Literal['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL']


def _normalize_headers(headers: Mapping[str, str]) -> dict[str, str]:
    """Convert all header keys to lowercase and strip whitespace, keeping the order of the headers."""
    return {k.lower().strip(): v.strip() for k, v in headers.items()}


@docs_group('Other')
class HttpHeaders(RootModel, Mapping[str, str]):
    """A dictionary-like object representing HTTP headers."""

    model_config = ConfigDict(validate_by_name=True, validate_by_alias=True)

    # Workaround for Pydantic and type checkers when using Annotated with default_factory
    if TYPE_CHECKING:
        root: dict[str, str] = {}
    else:
        root: Annotated[
            dict[str, str],
            PlainValidator(_normalize_headers),
            Field(default_factory=dict),
        ]

    def __getitem__(self, key: str) -> str:
        return self.root[key.lower()]

    def __setitem__(self, key: str, value: str) -> None:
        raise TypeError(f'{self.__class__.__name__} is immutable')

    def __delitem__(self, key: str) -> None:
        raise TypeError(f'{self.__class__.__name__} is immutable')

    def __or__(self, other: HttpHeaders) -> HttpHeaders:
        """Return a new instance of `HttpHeaders` combining this one with another one."""
        combined_headers = {**self.root, **other}
        return HttpHeaders(combined_headers)

    def __ror__(self, other: HttpHeaders) -> HttpHeaders:
        """Support reversed | operation (other | self)."""
        combined_headers = {**other, **self.root}
        return HttpHeaders(combined_headers)

    def __iter__(self) -> Iterator[str]:  # ty: ignore[incompatible-method-override]
        yield from self.root

    def __len__(self) -> int:
        return len(self.root)


_DEFAULT_DESIRED_CONCURRENCY = 10
"""Default `ConcurrencySettings.desired_concurrency`, clamped to the `min_concurrency`/`max_concurrency` range."""


@docs_group('Configuration')
class ConcurrencySettings:
    """Concurrency settings for a `ConcurrencySystem`."""

    def __init__(
        self,
        *,
        min_concurrency: int = 1,
        max_concurrency: int = 100,
        max_tasks_per_minute: float = float('inf'),
        desired_concurrency: int | None = None,
    ) -> None:
        """Initialize a new instance.

        Args:
            min_concurrency: The minimum number of tasks running in parallel. If you set this value too high
                with respect to the available system memory and CPU, your code might run extremely slow or crash.
            max_concurrency: The maximum number of tasks running in parallel.
            max_tasks_per_minute: The maximum number of tasks per minute the crawler can run. By default, this is set
                to infinity, but you can pass any whole number of at least 1.
            desired_concurrency: The desired number of tasks that should be running parallel on the start of the pool,
                if there is a large enough supply of them. The default is adjusted to fit between `min_concurrency` and
                `max_concurrency`. An explicitly passed value outside that range raises a `ValueError`.
        """
        if min_concurrency < 1:
            raise ValueError('min_concurrency must be 1 or larger')

        if max_concurrency < min_concurrency:
            raise ValueError('max_concurrency cannot be less than min_concurrency')

        if desired_concurrency is None:
            desired_concurrency = min(max(_DEFAULT_DESIRED_CONCURRENCY, min_concurrency), max_concurrency)

        if desired_concurrency < min_concurrency:
            raise ValueError('desired_concurrency cannot be less than min_concurrency')

        if desired_concurrency > max_concurrency:
            raise ValueError('desired_concurrency cannot be greater than max_concurrency')

        if max_tasks_per_minute != float('inf') and (
            max_tasks_per_minute < 1 or not float(max_tasks_per_minute).is_integer()
        ):
            raise ValueError('max_tasks_per_minute must be a whole number of at least 1, or infinity')

        self.min_concurrency = min_concurrency
        self.max_concurrency = max_concurrency
        self.desired_concurrency = desired_concurrency
        self.max_tasks_per_minute = max_tasks_per_minute


class EnqueueLinksKwargs(TypedDict):
    """Keyword arguments for the `enqueue_links` methods."""

    limit: NotRequired[int]
    """Maximum number of requests to be enqueued. It's applied last, after the URL filters and the
    `transform_request_function`, so the requests they skip don't count towards it."""

    base_url: NotRequired[str]
    """Base URL to be used for relative URLs."""

    strategy: NotRequired[EnqueueStrategy]
    """Enqueue strategy that determines which URLs are enqueued based on their relation to the page the crawler
    is currently on. With `enqueue_links` it filters the links extracted from the page. With `add_requests` it
    filters the explicitly provided requests.

    Options:
        all: Enqueue every URL encountered, regardless of the target domain. Use this option to ensure that all
            URLs, including those leading to external websites, are followed.
        same-domain: Enqueue URLs that share the same domain name as the current page, including any subdomains.
            This strategy is ideal for crawling within the same top-level domain while still allowing for subdomain
            exploration.
        same-hostname: Enqueue URLs only if they match the exact hostname of the current page. This is the default
            for `enqueue_links` and restricts the crawl to the current hostname, excluding subdomains.
        same-origin: Enqueue URLs that share the same origin as the current page. The origin is defined by the
            combination of protocol, domain, and port, ensuring a strict scope for the crawl.
    """

    include: NotRequired[Sequence[re.Pattern | Glob]]
    """List of regular expressions or globs that URLs must match to be enqueued. A regular expression may match
    anywhere in the URL, like `re.search`. A glob must match the whole URL and is case-insensitive."""

    exclude: NotRequired[Sequence[re.Pattern | Glob]]
    """List of regular expressions or globs that URLs must not match to be enqueued. A regular expression may match
    anywhere in the URL, like `re.search`. A glob must match the whole URL and is case-insensitive."""


class AddRequestsKwargs(EnqueueLinksKwargs):
    """Keyword arguments for the `add_requests` methods."""

    requests: Sequence[str | Request]
    """Requests to be added to the `RequestManager`."""

    rq_id: str | None
    """ID of the `RequestQueue` to add the requests to. Only one of `rq_id`, `rq_name` or `rq_alias` can be provided."""

    rq_name: str | None
    """Name of the `RequestQueue` to add the requests to. Only one of `rq_id`, `rq_name` or `rq_alias` can be provided.
    """

    rq_alias: str | None
    """Alias of the `RequestQueue` to add the requests to. Only one of `rq_id`, `rq_name` or `rq_alias` can be provided.
    """


class PushDataKwargs(TypedDict):
    """Keyword arguments for dataset's `push_data` method."""


class PushDataFunctionCall(PushDataKwargs):
    data: DatasetItemSnapshots
    dataset_id: str | None
    dataset_name: str | None
    dataset_alias: str | None


@docs_group('Storages')
class IRequestHandlerKeyValueStore(Protocol):
    """The (limited) part of the `KeyValueStore` interface that should be accessible from a request handler."""

    @overload
    async def get_value(self, key: str) -> Any: ...

    @overload
    async def get_value(self, key: str, default_value: T) -> T: ...

    @overload
    async def get_value(self, key: str, default_value: T | None = None) -> T | None: ...

    async def get_value(self, key: str, default_value: T | None = None) -> T | None:
        """Get a value from the key-value store.

        Args:
            key: Key of the record to retrieve.
            default_value: Default value returned in case the record does not exist.
        """

    async def set_value(
        self,
        key: str,
        value: Any,
        *,
        content_type: str | None = None,
    ) -> None:
        """Set a value in the key-value store.

        Args:
            key: Key of the record to set.
            value: Value to set. `None` deletes the record.
            content_type: The MIME content type of the value. If not provided, it's derived from the value.
        """


@dataclass()
class KeyValueStoreValue:
    content: bytes
    content_type: str


class KeyValueStoreChangeRecords:
    def __init__(self, actual_key_value_store: KeyValueStore) -> None:
        self.updates = dict[str, KeyValueStoreValue | None]()
        """The pending value of each key, serialized as it will be stored, or `None` to delete the record."""
        self._actual_key_value_store = actual_key_value_store

    async def set_value(
        self,
        key: str,
        value: Any,
        *,
        content_type: str | None = None,
    ) -> None:
        # The key is checked and the value serialized right away, so that an invalid key or a value that can't be
        # serialized fails in the request handler.
        if value is None:
            validate_key_not_empty(key)
            self.updates[key] = None
            return

        validate_key(key)

        # Import here to avoid circular imports.
        from crawlee.storages._utils import serialize_value  # noqa: PLC0415

        content, resolved_content_type = await serialize_value(value, content_type)
        self.updates[key] = KeyValueStoreValue(content, resolved_content_type)

    @overload
    async def get_value(self, key: str) -> Any: ...

    @overload
    async def get_value(self, key: str, default_value: T) -> T: ...

    @overload
    async def get_value(self, key: str, default_value: T | None = None) -> T | None: ...

    async def get_value(self, key: str, default_value: T | None = None) -> T | None:
        if key in self.updates:
            update = self.updates[key]

            # A pending `None` deletes the record once the changes are committed.
            if update is None:
                return default_value

            # Import here to avoid circular imports.
            from crawlee.storages._utils import parse_value  # noqa: PLC0415

            try:
                return cast('T', parse_value(update.content, update.content_type))
            except ValueError as exc:
                exc.add_note(
                    f"The value set under key '{key}' in this request handler can't be parsed as "
                    f"'{update.content_type}'."
                )
                raise

        return await self._actual_key_value_store.get_value(key, default_value)


class RequestHandlerRunResult:
    """Record of calls to storage-related context helpers."""

    def __init__(
        self,
        *,
        key_value_store_getter: GetKeyValueStoreFunction,
    ) -> None:
        self._key_value_store_getter = key_value_store_getter
        self.add_requests_calls = list[AddRequestsKwargs]()
        self.push_data_calls = list[PushDataFunctionCall]()
        self.key_value_store_changes = dict[tuple[str | None, str | None, str | None], KeyValueStoreChangeRecords]()

    async def add_requests(
        self,
        requests: Sequence[str | Request],
        *,
        rq_id: str | None = None,
        rq_name: str | None = None,
        rq_alias: str | None = None,
        **kwargs: Unpack[EnqueueLinksKwargs],
    ) -> None:
        """Track a call to the `add_requests` context helper."""
        specified_params = sum(1 for param in [rq_id, rq_name, rq_alias] if param is not None)
        if specified_params > 1:
            raise ValueError('Only one of `rq_id`, `rq_name` or `rq_alias` can be provided.')
        self.add_requests_calls.append(
            AddRequestsKwargs(requests=requests, rq_id=rq_id, rq_name=rq_name, rq_alias=rq_alias, **kwargs)
        )

    async def push_data(
        self,
        data: Sequence[Mapping[str, JsonSerializable]] | Mapping[str, JsonSerializable],
        *,
        dataset_id: str | None = None,
        dataset_name: str | None = None,
        dataset_alias: str | None = None,
        **kwargs: Unpack[PushDataKwargs],
    ) -> None:
        """Track a call to the `push_data` context helper."""
        # Import here to avoid circular imports.
        from crawlee.storages._utils import snapshot_dataset_items  # noqa: PLC0415

        # Checked and copied right away, so that an item that can't be serialized fails in the request handler.
        items = snapshot_dataset_items(data)

        self.push_data_calls.append(
            PushDataFunctionCall(
                data=items,
                dataset_id=dataset_id,
                dataset_name=dataset_name,
                dataset_alias=dataset_alias,
                **kwargs,
            )
        )

    async def get_key_value_store(
        self,
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
    ) -> IRequestHandlerKeyValueStore:
        if (id, name, alias) not in self.key_value_store_changes:
            self.key_value_store_changes[id, name, alias] = KeyValueStoreChangeRecords(
                await self._key_value_store_getter(id=id, name=name, alias=alias)
            )

        return self.key_value_store_changes[id, name, alias]


@docs_group('Functions')
class AddRequestsFunction(Protocol):
    """Function for adding requests to the `RequestManager`, with optional filtering.

    It simplifies the process of adding requests to the `RequestManager`. It automatically opens
    the specified one and adds the provided requests.
    """

    def __call__(
        self,
        requests: Sequence[str | Request],
        *,
        rq_id: str | None = None,
        rq_name: str | None = None,
        rq_alias: str | None = None,
        **kwargs: Unpack[EnqueueLinksKwargs],
    ) -> Coroutine[None, None, None]:
        """Call dunder method.

        Args:
            requests: Requests to be added to the `RequestManager`.
            rq_id: ID of the `RequestQueue` to add the requests to. Only one of `rq_id`, `rq_name` or `rq_alias` can be
                provided.
            rq_name: Name of the `RequestQueue` to add the requests to. Only one of `rq_id`, `rq_name` or `rq_alias`
                can be provided.
            rq_alias: Alias of the `RequestQueue` to add the requests to. Only one of `rq_id`, `rq_name` or `rq_alias`
                can be provided.
            **kwargs: Additional keyword arguments.
        """


@docs_group('Functions')
class EnqueueLinksFunction(Protocol):
    """A function for enqueueing new URLs to crawl based on elements selected by a given selector or explicit requests.

    It adds explicitly passed `requests` to the `RequestManager` or it extracts URLs from the current page and enqueues
    them for further crawling. It allows filtering through selectors and other options. You can also specify labels and
    user data to be associated with the newly created `Request` objects.

    It should not be called with `selector`, `attribute`, `label`, `user_data` or `transform_request_function`
    arguments together with `requests` argument.

    For even more control over the enqueued links you can use combination of `ExtractLinksFunction` and
    `AddRequestsFunction`.
    """

    # Each overload also names the keywords of the other mode, typed `None`. That keeps the two modes mutually
    # exclusive, and it keeps the implementation assignable to both overloads even when a type checker lets the open
    # `EnqueueLinksKwargs` behind `**kwargs` stand for any undeclared keyword as well.
    @overload
    def __call__(
        self,
        *,
        selector: str | None = None,
        attribute: str | None = None,
        label: str | None = None,
        user_data: Mapping[str, JsonSerializable] | None = None,
        transform_request_function: Callable[[RequestOptions], RequestOptions | RequestTransformAction] | None = None,
        requests: None = None,
        rq_id: str | None = None,
        rq_name: str | None = None,
        rq_alias: str | None = None,
        **kwargs: Unpack[EnqueueLinksKwargs],
    ) -> Coroutine[None, None, None]: ...

    @overload
    def __call__(
        self,
        *,
        selector: None = None,
        attribute: None = None,
        label: None = None,
        user_data: None = None,
        transform_request_function: None = None,
        requests: Sequence[str | Request] | None = None,
        rq_id: str | None = None,
        rq_name: str | None = None,
        rq_alias: str | None = None,
        **kwargs: Unpack[EnqueueLinksKwargs],
    ) -> Coroutine[None, None, None]: ...

    def __call__(
        self,
        *,
        selector: str | None = None,
        attribute: str | None = None,
        label: str | None = None,
        user_data: Mapping[str, JsonSerializable] | None = None,
        transform_request_function: Callable[[RequestOptions], RequestOptions | RequestTransformAction] | None = None,
        requests: Sequence[str | Request] | None = None,
        rq_id: str | None = None,
        rq_name: str | None = None,
        rq_alias: str | None = None,
        **kwargs: Unpack[EnqueueLinksKwargs],
    ) -> Coroutine[None, None, None]:
        """Call enqueue links function.

        Args:
            selector: A selector used to find the elements containing the links. The behaviour differs based
                on the crawler used:
                - `PlaywrightCrawler` supports CSS and XPath selectors.
                - `ParselCrawler` supports CSS selectors.
                - `BeautifulSoupCrawler` supports CSS selectors.
            attribute: Which node attribute to extract the links from.
            label: Label for the newly created `Request` objects, used for request routing.
            user_data: User data to be provided to the newly created `Request` objects.
            transform_request_function: A function that takes `RequestOptions` and returns either:
                - Modified `RequestOptions` to update the request configuration,
                - `'skip'` to exclude the request from being enqueued,
                - `'unchanged'` to use the original request options without modification.
            requests: Requests to be added to the `RequestManager`.
            rq_id: ID of the `RequestQueue` to add the requests to. Only one of `rq_id`, `rq_name` or `rq_alias` can be
                provided.
            rq_name: Name of the `RequestQueue` to add the requests to. Only one of `rq_id`, `rq_name` or `rq_alias`
                can be provided.
            rq_alias: Alias of the `RequestQueue` to add the requests to. Only one of `rq_id`, `rq_name` or `rq_alias`
                can be provided.
            **kwargs: Additional keyword arguments.
        """


@docs_group('Functions')
class ExtendTimeoutFunction(Protocol):
    """A function for giving the running part of the request processing more time.

    Called from a navigation hook, it extends the navigation timeout. Called from the request handler or an error
    handler, it extends the timeout of that handler. It also keeps the request locked in the request manager for longer.
    Use it when the time a request needs only becomes apparent while it runs. Otherwise, set `request_handler_timeout`
    on the crawler or on the router handler. It doesn't extend a timeout that has already expired, or any timeout when
    called from a callback that runs outside the request processing, such as a Playwright event callback.
    """

    def __call__(self, delta: timedelta) -> Coroutine[None, None, None]:
        """Call dunder method.

        Args:
            delta: How much more time to give.

        Raises:
            ValueError: If `delta` isn't positive.
            RuntimeError: If awaited on another event loop, such as one started in a separate thread.
        """


@docs_group('Functions')
class ExtractLinksFunction(Protocol):
    """A function for extracting URLs to crawl based on elements selected by a given selector.

    It extracts URLs from the current page and allows filtering through selectors and other options. You can also
    specify labels and user data to be associated with the newly created `Request` objects.
    """

    def __call__(
        self,
        *,
        selector: str = 'a',
        attribute: str = 'href',
        label: str | None = None,
        user_data: Mapping[str, JsonSerializable] | None = None,
        transform_request_function: Callable[[RequestOptions], RequestOptions | RequestTransformAction] | None = None,
        **kwargs: Unpack[EnqueueLinksKwargs],
    ) -> Coroutine[None, None, list[Request]]:
        """Call extract links function.

        Args:
            selector: A selector used to find the elements containing the links. The behaviour differs based
                on the crawler used:
                - `PlaywrightCrawler` supports CSS and XPath selectors.
                - `ParselCrawler` supports CSS selectors.
                - `BeautifulSoupCrawler` supports CSS selectors.
            attribute: Which node attribute to extract the links from.
            label: Label for the newly created `Request` objects, used for request routing.
            user_data: User data to be provided to the newly created `Request` objects.
            transform_request_function: A function that takes `RequestOptions` and returns either:
                - Modified `RequestOptions` to update the request configuration,
                - `'skip'` to exclude the request from being enqueued,
                - `'unchanged'` to use the original request options without modification.
            **kwargs: Additional keyword arguments.
        """


class GetKeyValueStoreFunction(Protocol):
    """A function for accessing a `KeyValueStore`.

    It retrieves an instance of a `KeyValueStore` based on its ID or name.
    """

    def __call__(
        self,
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
    ) -> Coroutine[None, None, KeyValueStore]:
        """Call dunder method.

        Args:
            id: The ID of the `KeyValueStore` to get.
            name: The name of the `KeyValueStore` to get (global scope, named storage).
            alias: The alias of the `KeyValueStore` to get (run scope, unnamed storage).
        """


@docs_group('Functions')
class GetKeyValueStoreFromRequestHandlerFunction(Protocol):
    """A function for accessing a `KeyValueStore` from a request handler.

    It retrieves the `KeyValueStore` with the given ID, name or alias, as an `IRequestHandlerKeyValueStore`.
    """

    def __call__(
        self,
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
    ) -> Coroutine[None, None, IRequestHandlerKeyValueStore]:
        """Call dunder method.

        Args:
            id: The ID of the `KeyValueStore` to get.
            name: The name of the `KeyValueStore` to get (global scope, named storage).
            alias: The alias of the `KeyValueStore` to get (run scope, unnamed storage).
        """


@docs_group('Functions')
class PushDataFunction(Protocol):
    """A function for pushing data to a `Dataset`.

    It simplifies the process of adding data to a `Dataset`. It opens the specified one and pushes
    the provided data to it.
    """

    def __call__(
        self,
        data: Sequence[Mapping[str, JsonSerializable]] | Mapping[str, JsonSerializable],
        *,
        dataset_id: str | None = None,
        dataset_name: str | None = None,
        dataset_alias: str | None = None,
        **kwargs: Unpack[PushDataKwargs],
    ) -> Coroutine[None, None, None]:
        """Call dunder method.

        Args:
            data: The data to push to the `Dataset`.
            dataset_id: The ID of the `Dataset` to push the data to.
            dataset_name: The name of the `Dataset` to push the data to (global scope, named storage).
            dataset_alias: The alias of the `Dataset` to push the data to (run scope, unnamed storage).
            **kwargs: Additional keyword arguments.
        """


@docs_group('Functions')
class SendRequestFunction(Protocol):
    """A function for sending HTTP requests.

    It simplifies the process of sending HTTP requests. It is implemented by the crawling context and is used
    within request handlers to send additional HTTP requests to target URLs. The body of the response is not read yet.
    The response is closed once the request is processed, and until then it stays in memory with the body read by
    `read`, so a handler that sends many requests keeps all of their responses.
    """

    def __call__(
        self,
        url: str,
        *,
        method: HttpMethod = 'GET',
        payload: HttpPayload | None = None,
        headers: HttpHeaders | dict[str, str] | None = None,
        cookies: SessionCookies | None = None,
        timeout: timedelta | Literal['default'] | None = 'default',
        ignore_tls_errors: bool = False,
    ) -> Coroutine[None, None, HttpResponse]:
        """Call send request function.

        Args:
            url: The URL to send the request to.
            method: The HTTP method to use.
            headers: The headers to include in the request.
            payload: The payload to include in the request.
            cookies: The cookies to send and store instead of the cookies of the session. With `PlaywrightCrawler`,
                the response cookies are stored in the browser context as well, and so in the session after the
                request handler unless `save_response_cookies` is disabled.
            timeout: Maximum time allowed to receive the response, including all redirects, and to read its body.
                With `'default'`, the default timeout of the HTTP client applies. `None` disables the timeout, so the
                request runs until it's cancelled.
            ignore_tls_errors: Whether to ignore TLS certificate errors for this request.

        Returns:
            The HTTP response received from the server.
        """


@docs_group('Other')
@dataclasses.dataclass
class PageSnapshot:
    """Snapshot of a crawled page."""

    screenshot: bytes | None = None
    """Screenshot of the page format."""

    html: str | None = None
    """HTML content of the page."""

    def __bool__(self) -> bool:
        return bool(self.screenshot or self.html)


@docs_group('Functions')
class UseStateFunction(Protocol):
    """A function for managing state within the crawling context.

    It allows the use of persistent state across multiple crawls.

    Warning:
        This is an experimental feature. The behavior and interface may change in future versions.
    """

    def __call__(
        self,
        default_value: MutableMapping[str, JsonSerializable] | None = None,
    ) -> Coroutine[None, None, MutableMapping[str, JsonSerializable]]:
        """Call dunder method.

        Args:
            default_value: The default value to initialize the state if it is not already set.

        Returns:
            The current state.
        """


@dataclass(frozen=True)
@docs_group('Crawling contexts')
class BasicCrawlingContext:
    """Basic crawling context.

    It represents the fundamental crawling context used by the `BasicCrawler`. It is extended by more
    specific crawlers to provide additional functionality.
    """

    request: CrawlingRequest
    """Request object for the current page being processed."""

    session: ISession
    """Session object for the current page being processed."""

    proxy_info: ProxyInfo | None
    """Proxy information for the current page being processed."""

    send_request: SendRequestFunction
    """Send request crawling context helper function."""

    add_requests: AddRequestsFunction
    """Add requests crawling context helper function."""

    push_data: PushDataFunction
    """Push data crawling context helper function."""

    use_state: UseStateFunction
    """Use state crawling context helper function."""

    get_key_value_store: GetKeyValueStoreFromRequestHandlerFunction
    """Get key-value store crawling context helper function."""

    log: logging.Logger
    """Logger instance."""

    register_deferred_cleanup: Callable[[DeferredCleanupCallback], None]
    """Register an async callback to be called after request processing completes (including error handlers)."""

    extend_timeout: ExtendTimeoutFunction
    """Give the running part of the request processing more time."""

    async def get_snapshot(self) -> PageSnapshot:
        """Get snapshot of crawled page."""
        return PageSnapshot()

    def __hash__(self) -> int:
        """Return hash of the context. Each context is considered unique."""
        return id(self)

    def create_modified_copy(
        self,
        *,
        push_data: PushDataFunction | None = None,
        add_requests: AddRequestsFunction | None = None,
        get_key_value_store: GetKeyValueStoreFromRequestHandlerFunction | None = None,
    ) -> Self:
        """Create a modified copy of the crawling context with specified changes."""
        modifications = dict[str, Any]()

        if push_data is not None:
            modifications['push_data'] = push_data
        if add_requests is not None:
            modifications['add_requests'] = add_requests
        if get_key_value_store is not None:
            modifications['get_key_value_store'] = get_key_value_store

        return dataclasses.replace(self, **modifications)


class GetDataKwargs(TypedDict):
    """Keyword arguments for dataset's `get_data` method."""

    offset: NotRequired[int]
    """Skips the specified number of items at the start."""

    limit: NotRequired[int | None]
    """The maximum number of items to retrieve. Unlimited if None."""

    clean: NotRequired[bool]
    """Return only non-empty items and excludes hidden fields. Shortcut for `skip_hidden` and `skip_empty`."""

    desc: NotRequired[bool]
    """Set to True to sort results in descending order."""

    fields: NotRequired[list[str]]
    """Fields to include in each item. Sorts fields as specified if provided."""

    omit: NotRequired[list[str]]
    """Fields to exclude from each item."""

    unwind: NotRequired[list[str]]
    """Unwinds items by a specified array field, turning each element into a separate item."""

    skip_empty: NotRequired[bool]
    """Excludes empty items from the results if True."""

    skip_hidden: NotRequired[bool]
    """Excludes fields starting with '#' if True."""

    flatten: NotRequired[list[str]]
    """Fields to be flattened in returned items."""

    view: NotRequired[str]
    """Specifies the dataset view to be used."""


class ExportToKwargs(TypedDict):
    """Keyword arguments for dataset's `export_to` method."""

    key: Required[str]
    """The key under which to save the data."""

    content_type: NotRequired[Literal['json', 'csv']]
    """The format in which to export the data. Either 'json' or 'csv'."""

    to_kvs_id: NotRequired[str]
    """ID of the key-value store to save the exported file."""

    to_kvs_name: NotRequired[str]
    """Name of the key-value store to save the exported file."""

    to_kvs_alias: NotRequired[str]
    """Alias of the key-value store to save the exported file."""

    to_kvs_storage_backend: NotRequired[StorageBackend]
    """The storage backend to use for saving the exported file."""

    to_kvs_configuration: NotRequired[Configuration]
    """The configuration to use for saving the exported file."""


class ExportDataJsonKwargs(TypedDict):
    """Keyword arguments forwarded to `json.dump` by the JSON export.

    Mirrors the keyword arguments of `json.dump`, so consult its documentation for their exact meaning.
    """

    skipkeys: NotRequired[bool]
    """If True (default: False), dict keys that are not of a basic type (str, int, float, bool, None) will be skipped
    instead of raising a `TypeError`."""

    ensure_ascii: NotRequired[bool]
    """Determines if non-ASCII characters should be escaped in the output JSON string."""

    check_circular: NotRequired[bool]
    """If False (default: True), skips the circular reference check for container types. A circular reference will
    result in a `RecursionError` or worse if unchecked."""

    allow_nan: NotRequired[bool]
    """If False (default: True), raises a ValueError for out-of-range float values (nan, inf, -inf) to strictly comply
    with the JSON specification. If True, uses their JavaScript equivalents (NaN, Infinity, -Infinity)."""

    cls: NotRequired[type[json.JSONEncoder]]
    """Allows specifying a custom JSON encoder."""

    indent: NotRequired[int]
    """Specifies the number of spaces for indentation in the pretty-printed JSON output."""

    separators: NotRequired[tuple[str, str]]
    """A tuple of (item_separator, key_separator). The default is (', ', ': ') if indent is None and (',', ': ')
    otherwise."""

    default: NotRequired[Callable]
    """A function called for objects that can't be serialized otherwise. It should return a JSON-encodable version
    of the object or raise a `TypeError`."""

    sort_keys: NotRequired[bool]
    """Specifies whether the output JSON object should have keys sorted alphabetically."""


class ExportDataCsvKwargs(TypedDict):
    """Keyword arguments forwarded to `csv.DictWriter` by the CSV export.

    Mirrors the keyword arguments of `csv.DictWriter`, so consult its documentation for their exact meaning.
    The `fieldnames` and `extrasaction` arguments are omitted, because the export derives the columns from the
    exported items and manages how keys outside them are handled.
    """

    dialect: NotRequired[str]
    """Specifies a dialect to be used in CSV parsing and writing."""

    delimiter: NotRequired[str]
    """A one-character string used to separate fields. Defaults to ','."""

    doublequote: NotRequired[bool]
    """Controls how instances of `quotechar` inside a field should be quoted. When True, the character is doubled;
    when False, the `escapechar` is used as a prefix. Defaults to True."""

    escapechar: NotRequired[str]
    """A one-character string used to escape the delimiter if `quoting` is set to `QUOTE_NONE` and the `quotechar`
    if `doublequote` is False. Defaults to None, disabling escaping."""

    lineterminator: NotRequired[str]
    """The string used to terminate lines produced by the writer. Defaults to the line terminator of `dialect` when
    it is given, otherwise to `os.linesep` in `BasicCrawler.export_data` and to `'\\n'` in `Dataset.export_to`."""

    quotechar: NotRequired[str]
    """A one-character string used to quote fields containing special characters, like the delimiter or quotechar,
    or fields containing new-line characters. Defaults to '\"'."""

    quoting: NotRequired[Literal[0, 1, 2, 3]]
    """Controls when quotes should be generated by the writer and recognized by the reader. Can take any of
    the `QUOTE_*` constants, with a default of `QUOTE_MINIMAL`."""

    restval: NotRequired[str]
    """The value written for columns an item does not contain. Defaults to an empty string."""

    skipinitialspace: NotRequired[bool]
    """When True, spaces immediately following the delimiter are ignored. Defaults to False."""

    strict: NotRequired[bool]
    """When True, raises an exception on bad CSV input. Defaults to False."""


class ExportDataKwargs(ExportDataJsonKwargs, ExportDataCsvKwargs):
    """Keyword arguments accepted by `BasicCrawler.export_data`.

    Combines all `ExportDataJsonKwargs` and `ExportDataCsvKwargs` fields, since the export format is
    determined dynamically from the file extension at call time. Only the kwargs relevant to the selected
    format are forwarded to the underlying exporter.
    """
