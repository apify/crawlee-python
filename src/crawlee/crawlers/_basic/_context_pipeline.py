from __future__ import annotations

import asyncio
from functools import partial
from typing import TYPE_CHECKING, Any, Generic, cast

from typing_extensions import TypeVar

from crawlee._types import BasicCrawlingContext
from crawlee._utils.docs import docs_group
from crawlee._utils.wait import as_error_unless_cancelled
from crawlee.errors import (
    ContextPipelineFinalizationError,
    ContextPipelineInitializationError,
    ContextPipelineInterruptedError,
    CriticalError,
    RequestHandlerError,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Generator

    from crawlee._types import DeferredCleanupCallback

TCrawlingContext = TypeVar('TCrawlingContext', bound=BasicCrawlingContext, default=BasicCrawlingContext)
TMiddlewareCrawlingContext = TypeVar('TMiddlewareCrawlingContext', bound=BasicCrawlingContext)


def _log_cleanup_error(crawling_context: BasicCrawlingContext, error: Exception) -> None:
    crawling_context.log.warning(
        'Failed to clean up a middleware for the request %s', crawling_context.request.url, exc_info=error
    )


def _is_critical(error: BaseException | None) -> bool:
    if isinstance(error, (RequestHandlerError, ContextPipelineInitializationError, ContextPipelineFinalizationError)):
        return isinstance(error.wrapped_exception, CriticalError)
    return False


def _replaceable_by_critical_error(pipeline_error: BaseException | None) -> bool:
    """Tell whether a `CriticalError` from a cleanup takes the place of the error that the pipeline raised.

    It does for an error that the crawler would handle for the request, but not for a cancellation or another
    `BaseException`, a broken middleware protocol or another `CriticalError`.
    """
    if pipeline_error is None:
        return True
    request_errors = (RequestHandlerError, ContextPipelineInitializationError, ContextPipelineInterruptedError)
    return isinstance(pipeline_error, request_errors) and not _is_critical(pipeline_error)


class _Middleware(Generic[TMiddlewareCrawlingContext, TCrawlingContext]):
    """Helper wrapper class to make the middleware easily observable by open telemetry instrumentation."""

    def __init__(
        self,
        middleware: Callable[
            [TCrawlingContext],
            AsyncGenerator[TMiddlewareCrawlingContext, Exception | None],
        ],
        input_context: TCrawlingContext,
    ) -> None:
        self.generator = middleware(input_context)
        self.input_context = input_context
        self.output_context: TMiddlewareCrawlingContext | None = None

    async def action(self) -> TMiddlewareCrawlingContext:
        self.output_context = await self.generator.__anext__()
        return self.output_context

    async def cleanup(self, final_consumer_exception: Exception | None) -> None:
        try:
            await self.generator.asend(final_consumer_exception)
        except StopAsyncIteration:
            pass
        except ContextPipelineInterruptedError as e:
            raise RuntimeError('Invalid state - pipeline interrupted in the finalization step') from e
        except Exception as e:
            raise ContextPipelineFinalizationError(e, self.output_context or self.input_context) from e
        except asyncio.CancelledError as e:
            if (error := as_error_unless_cancelled(e)) is None:
                raise
            raise ContextPipelineFinalizationError(error, self.output_context or self.input_context) from error
        else:
            raise RuntimeError('The middleware yielded more than once')


@docs_group('Other')
class ContextPipeline(Generic[TCrawlingContext]):
    """Encapsulates the logic of gradually enhancing the crawling context with additional information and utilities.

    The enhancement is done by a chain of middlewares that are added to the pipeline after it's creation.
    """

    def __init__(
        self,
        *,
        _middleware: Callable[
            [TCrawlingContext],
            AsyncGenerator[TMiddlewareCrawlingContext, Exception | None],
        ]
        | None = None,
        _parent: ContextPipeline[BasicCrawlingContext] | None = None,
    ) -> None:
        self._middleware = _middleware
        self._parent = _parent

    def _middleware_chain(self) -> Generator[ContextPipeline[Any], None, None]:
        yield self

        if self._parent is not None:
            yield from self._parent._middleware_chain()  # noqa: SLF001

    async def __call__(
        self,
        crawling_context: BasicCrawlingContext,
        final_context_consumer: Callable[[TCrawlingContext], Awaitable[None]],
        *,
        defer_cleanup: Callable[[DeferredCleanupCallback], None] | None = None,
    ) -> None:
        """Run a crawling context through the middleware chain and pipe it into a consumer function.

        Exceptions from the consumer function are wrapped together with the final crawling context, and those from a
        middleware together with the context it got. With `defer_cleanup`, the middleware cleanups don't run after such
        an exception. The pipeline passes them to `defer_cleanup` as one callback, so that the context stays open until
        the caller has handled the exception.

        A cleanup error doesn't stop the remaining cleanups. The first one is raised when no other exception propagates,
        while the first `CriticalError` from a cleanup takes the place of the first cleanup error or of an error of the
        consumer or a middleware. A cancellation or another `BaseException`, a broken middleware protocol and an earlier
        `CriticalError` keep their place. Every error that a cleanup error takes the place of, and every cleanup error
        that isn't raised, is logged. The callback passed to `defer_cleanup` raises and logs cleanup errors by the same
        rules, but it doesn't log the exception that the pipeline has already raised.
        """
        chain = list(self._middleware_chain())
        cleanup_stack: list[_Middleware[Any]] = []
        final_consumer_exception: Exception | None = None

        try:
            for member in reversed(chain):
                if member._middleware:  # noqa: SLF001
                    middleware_instance = _Middleware(middleware=member._middleware, input_context=crawling_context)  # noqa: SLF001
                    try:
                        result = await middleware_instance.action()
                    except StopAsyncIteration as e:
                        raise RuntimeError('The middleware did not yield') from e
                    except ContextPipelineInterruptedError:
                        raise
                    except Exception as e:
                        raise ContextPipelineInitializationError(e, crawling_context) from e
                    except asyncio.CancelledError as e:
                        if (error := as_error_unless_cancelled(e)) is None:
                            raise
                        raise ContextPipelineInitializationError(error, crawling_context) from error

                    crawling_context = result
                    cleanup_stack.append(middleware_instance)

            try:
                await final_context_consumer(cast('TCrawlingContext', crawling_context))
            except Exception as e:
                final_consumer_exception = e
                raise RequestHandlerError(e, crawling_context) from e
            except asyncio.CancelledError as e:
                if (error := as_error_unless_cancelled(e)) is None:
                    raise
                final_consumer_exception = error
                raise RequestHandlerError(error, crawling_context) from error
        except BaseException as pipeline_error:
            clean_up = partial(
                self._clean_up, cleanup_stack, crawling_context, pipeline_error, final_consumer_exception
            )
            if defer_cleanup and isinstance(pipeline_error, (RequestHandlerError, ContextPipelineInitializationError)):
                defer_cleanup(clean_up)
                raise

            try:
                await clean_up()
            except ContextPipelineFinalizationError:
                crawling_context.log.warning(
                    'A critical error in a middleware cleanup replaces the error of the request %s',
                    crawling_context.request.url,
                    exc_info=pipeline_error,
                )
                raise
            raise

        await self._clean_up(cleanup_stack, crawling_context, None, None)

    @staticmethod
    async def _clean_up(
        cleanup_stack: list[_Middleware[Any]],
        crawling_context: BasicCrawlingContext,
        pipeline_error: BaseException | None,
        final_consumer_exception: Exception | None,
    ) -> None:
        """Run the middleware cleanups, and raise the cleanup error that takes the place of `pipeline_error`, if any."""
        cleanup_error: ContextPipelineFinalizationError | None = None
        for middleware_instance in reversed(cleanup_stack):
            try:
                await middleware_instance.cleanup(final_consumer_exception)
            except ContextPipelineFinalizationError as e:
                first_on_success = pipeline_error is None and cleanup_error is None
                first_critical = _is_critical(e) and not _is_critical(cleanup_error)
                if first_on_success or (first_critical and _replaceable_by_critical_error(pipeline_error)):
                    if cleanup_error is not None:
                        _log_cleanup_error(crawling_context, cleanup_error)
                    cleanup_error = e
                else:
                    _log_cleanup_error(crawling_context, e)
            except BaseException:
                # Another exception, such as a cancellation or a broken middleware protocol, propagates in place of the
                # held cleanup error, so the held error is only logged.
                if cleanup_error is not None:
                    _log_cleanup_error(crawling_context, cleanup_error)
                raise

        if cleanup_error is not None:
            raise cleanup_error

    def compose(
        self,
        middleware: Callable[
            [TCrawlingContext],
            AsyncGenerator[TMiddlewareCrawlingContext, None],
        ],
    ) -> ContextPipeline[TMiddlewareCrawlingContext]:
        """Add a middleware to the pipeline.

        The middleware should yield exactly once, and it should yield an (optionally) extended crawling context object.
        The part before the yield can be used for initialization and the part after it for cleanup.

        Returns:
            The extended pipeline instance, providing a fluent interface
        """
        return ContextPipeline[TMiddlewareCrawlingContext](
            _middleware=cast(
                'Callable[[BasicCrawlingContext], AsyncGenerator[TMiddlewareCrawlingContext, Exception | None]]',
                middleware,
            ),
            _parent=cast('ContextPipeline[BasicCrawlingContext]', self),
        )
