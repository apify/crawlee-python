from __future__ import annotations

from typing import TYPE_CHECKING, Generic

from typing_extensions import TypeVar, override

from crawlee._types import BasicCrawlingContext
from crawlee._utils.docs import docs_group

if TYPE_CHECKING:
    from playwright.async_api import Download

__all__ = [
    'ContextPipelineFinalizationError',
    'ContextPipelineInitializationError',
    'ContextPipelineInterruptedError',
    'CriticalError',
    'DownloadStartedError',
    'HttpClientStatusCodeError',
    'HttpStatusCodeError',
    'MissingRouteError',
    'NonRetryableError',
    'PersistentRateLimitError',
    'ProxyError',
    'RequestCollisionError',
    'RequestHandlerError',
    'RequestThrottledError',
    'RequestValidationError',
    'RetryRequestError',
    'ServiceConflictError',
    'SessionError',
    'UserDefinedErrorHandlerError',
]

TCrawlingContext = TypeVar('TCrawlingContext', bound=BasicCrawlingContext, default=BasicCrawlingContext)


@docs_group('Errors')
class UserDefinedErrorHandlerError(Exception):
    """Wraps an exception thrown from a user-defined error handler or skipped request callback.

    A `CriticalError` from an error handler propagates unwrapped.
    """


class UserHandlerTimeoutError(UserDefinedErrorHandlerError):
    """Raised when a router fails due to user raised timeout. This is different from user-defined handler timing out."""


@docs_group('Errors')
class NonRetryableError(Exception):
    """Raise it from the request handler to fail the request without a retry.

    The crawler skips the error handler and passes the request to the failed request handler right away.
    """


@docs_group('Errors')
class CriticalError(NonRetryableError):
    """Raise it from the request handler, a navigation hook or one of the error handlers to end the crawl.

    The crawler doesn't retry the request or call the error handlers for it. It lets the requests in progress finish,
    and then `run()` logs the final statistics and raises the error.
    """


@docs_group('Errors')
class MissingRouteError(NonRetryableError):
    """Raised when no handler matches the request's label and the router has no default handler.

    The request fails without a retry, and the crawl goes on.
    """


@docs_group('Errors')
class RequestValidationError(NonRetryableError):
    """Raised when the `user_data` of a request doesn't match the `user_data_model` of the handler for its label.

    The crawler raises it when such a request is added, and the router when it's about to call the handler. The Pydantic
    `ValidationError` with the details is available as `__cause__`.
    """

    _raised_by_router: bool = False
    """Whether the router rejected the request being processed, so its handler wasn't called."""


@docs_group('Errors')
class RetryRequestError(Exception):
    """Raise it from the request handler to retry the request even when it has no retries left.

    The retry increments `retry_count`, but neither `max_request_retries` nor the request's `max_retries` limits it, so
    a request handler that raises it on every attempt retries the request forever. A request with `no_retry` set isn't
    retried. With `abort_on_error` set, it stops the crawler like any other error.
    """

    def __init__(self, message: str = "Request is being retried at the user's request") -> None:
        super().__init__(message)


@docs_group('Errors')
class SessionError(Exception):
    """Errors of `SessionError` type retire the session of the request and trigger a regular retry.

    The retry counts towards the `max_request_retries` limit, like a retry after any other error.
    """

    @override
    def __str__(self) -> str:
        prefix = 'Detected a session error, retiring session...'
        message = super().__str__()
        return f'{prefix} {message}' if message else prefix


@docs_group('Errors')
class ServiceConflictError(Exception):
    """Raised when attempting to reassign a service in service container that is already in use."""

    def __init__(self, service: type, new_value: object, existing_value: object) -> None:
        super().__init__(
            f'Service {service.__name__} is already in use. Existing value: {existing_value}, '
            f'attempted new value: {new_value}.'
        )


@docs_group('Errors')
class ProxyError(SessionError):
    """Raised when a proxy is being blocked or malfunctions."""


@docs_group('Errors')
class DownloadStartedError(Exception):
    """Raised when a browser navigation starts a file download, so there is no page to pass to the request handler.

    The request is retried like after any other error. The session is marked as good if the browser reported the
    download, and as bad otherwise.
    """

    def __init__(self, message: str, *, download: Download | None = None) -> None:
        super().__init__(message)
        self.download = download
        """The Playwright `Download` object of the file, or `None` if the browser didn't report it. This happens in
        Chromium when an error response, such as 403, has a `Content-Disposition: attachment` header.

        Save the file in the error handler or in the failed request handler. It may be deleted after they finish.
        """


@docs_group('Errors')
class HttpStatusCodeError(Exception):
    """Raised when the response status code indicates an error."""

    def __init__(self, message: str, status_code: int) -> None:
        super().__init__(f'{message} (status code: {status_code}).')
        self.status_code = status_code
        self.message = message


@docs_group('Errors')
class HttpClientStatusCodeError(HttpStatusCodeError, NonRetryableError):
    """Raised when the response status code indicates a client error, which fails the request without a retry."""


@docs_group('Errors')
class RequestHandlerError(Exception, Generic[TCrawlingContext]):
    """Wraps an exception thrown from a request handler (router) and extends it with crawling context."""

    def __init__(self, wrapped_exception: Exception, crawling_context: TCrawlingContext) -> None:
        super().__init__()
        self.wrapped_exception = wrapped_exception
        self.crawling_context = crawling_context


@docs_group('Errors')
class ContextPipelineInitializationError(Exception):
    """Wraps an exception thrown in the initialization step of a context pipeline middleware.

    We may not have the complete context at this point, so only `BasicCrawlingContext` is provided.
    """

    def __init__(self, wrapped_exception: Exception, crawling_context: BasicCrawlingContext) -> None:
        super().__init__()
        self.wrapped_exception = wrapped_exception
        self.crawling_context = crawling_context


@docs_group('Errors')
class ContextPipelineFinalizationError(Exception):
    """Wraps an exception thrown in the finalization step of a context pipeline middleware.

    We may not have the complete context at this point, so only `BasicCrawlingContext` is provided.
    """

    def __init__(self, wrapped_exception: Exception, crawling_context: BasicCrawlingContext) -> None:
        super().__init__()
        self.wrapped_exception = wrapped_exception
        self.crawling_context = crawling_context


@docs_group('Errors')
class ContextPipelineInterruptedError(Exception):
    """May be thrown in the initialization phase of a middleware to signal that the request should not be processed."""


@docs_group('Errors')
class RequestCollisionError(Exception):
    """Raised when a request cannot be processed due to a conflict with required resources."""


@docs_group('Errors')
class RequestThrottledError(Exception):
    """Raised when a 429 comes from a domain the crawler's request manager paces, such as a `ThrottlingRequestManager`.

    The request is retried later without spending a retry or marking the session as bad. If you raise it yourself, the
    crawler reports a rate limit to its request manager and defers the request only if the manager paces its domain, and
    handles it as an ordinary error otherwise. Raise it only when the server has refused the request, since a deferred
    request never fails.
    """

    _reported: bool = False
    """Whether this rate limit has already been reported to the crawler's request manager.

    The crawler skips its own report while it's `True`, and resets it to `False` once it defers the request.
    """

    def __init__(self, message: str = 'Request is being retried later because its domain is rate-limiting us') -> None:
        super().__init__(message)


@docs_group('Errors')
class PersistentRateLimitError(CriticalError):
    """Raised when a domain has rate-limited every request for longer than `max_domain_stall`.

    Raised only once no other requests are left. The domain's requests stay queued.
    """
