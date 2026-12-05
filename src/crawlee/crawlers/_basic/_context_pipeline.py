from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, Generic, cast

from typing_extensions import TypeVar

from crawlee._types import BasicCrawlingContext
from crawlee._utils.docs import docs_group
from crawlee.errors import (
    ContextPipelineFinalizationError,
    ContextPipelineInitializationError,
    ContextPipelineInterruptedError,
    RequestHandlerError,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Generator

TCrawlingContext = TypeVar('TCrawlingContext', bound=BasicCrawlingContext, default=BasicCrawlingContext)
TMiddlewareCrawlingContext = TypeVar('TMiddlewareCrawlingContext', bound=BasicCrawlingContext)


def _as_error_unless_cancelled(exc: asyncio.CancelledError) -> RuntimeError | None:
    """Turn a `CancelledError` that no cancellation of the current task explains into an ordinary error.

    Code raises one when it awaits a future that something else cancelled, and the request is then retried and failed
    like on any other error. Returns `None` when the task is being cancelled.
    """
    task = asyncio.current_task()
    if task is None or task.cancelling() > 0:
        return None

    error = RuntimeError('`CancelledError` was raised, although nothing cancelled the task')
    error.__cause__ = exc
    return error


def _log_cleanup_error(crawling_context: BasicCrawlingContext, error: Exception) -> None:
    crawling_context.log.warning(
        'Failed to clean up a middleware for the request %s', crawling_context.request.url, exc_info=error
    )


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
            return
        except ContextPipelineInterruptedError as e:
            error: Exception = RuntimeError('Invalid state - pipeline interrupted in the finalization step')
            error.__cause__ = e
        except Exception as e:
            error = e
        except asyncio.CancelledError as e:
            if (stray_error := _as_error_unless_cancelled(e)) is None:
                raise
            error = stray_error
        else:
            error = RuntimeError('The middleware yielded more than once')

        raise ContextPipelineFinalizationError(error, self.output_context or self.input_context) from error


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
    ) -> None:
        """Run a crawling context through the middleware chain and pipe it into a consumer function.

        Exceptions from the consumer function are wrapped together with the final crawling context. A cleanup error
        doesn't stop the remaining cleanups. It's raised only when no other exception is. Otherwise, it's logged.
        """
        chain = list(self._middleware_chain())
        cleanup_stack: list[_Middleware[Any]] = []
        final_consumer_exception: Exception | None = None
        consumer_succeeded = False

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
                        if (error := _as_error_unless_cancelled(e)) is None:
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
                if (error := _as_error_unless_cancelled(e)) is None:
                    raise
                final_consumer_exception = error
                raise RequestHandlerError(error, crawling_context) from error

            consumer_succeeded = True
        finally:
            cleanup_error: Exception | None = None
            for middleware_instance in reversed(cleanup_stack):
                try:
                    await middleware_instance.cleanup(final_consumer_exception)
                except Exception as e:
                    if consumer_succeeded and cleanup_error is None:
                        cleanup_error = e
                    else:
                        _log_cleanup_error(crawling_context, e)
                except BaseException:
                    # Another exception, such as a cancellation, propagates in place of the held cleanup error, so the
                    # held error is only logged.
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
