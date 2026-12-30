from __future__ import annotations

import inspect
import logging
from typing import TYPE_CHECKING, Any

from opentelemetry.instrumentation.instrumentor import BaseInstrumentor
from opentelemetry.instrumentation.utils import unwrap
from opentelemetry.semconv.attributes.code_attributes import CODE_FUNCTION_NAME
from opentelemetry.semconv.attributes.http_attributes import HTTP_REQUEST_METHOD
from opentelemetry.semconv.attributes.url_attributes import URL_FULL
from opentelemetry.trace import SpanKind, get_tracer
from wrapt import wrap_function_wrapper

from crawlee._utils.docs import docs_group
from crawlee.crawlers import BasicCrawler, ContextPipeline
from crawlee.crawlers._basic._context_pipeline import _Middleware
from crawlee.otel._log_handler import OtelLogHandler

if TYPE_CHECKING:
    from collections.abc import Callable

    from opentelemetry.util.types import AttributeValue

    from crawlee import Request
    from crawlee.crawlers import BasicCrawlingContext

# The middlewares that send the crawled request to the target website.
_NAVIGATION_MIDDLEWARES = frozenset({'_make_http_request', '_navigate'})


def _get_request_attributes(request: Request) -> dict[str, AttributeValue]:
    return {
        'crawlee.request.id': request.unique_key,
        'crawlee.request.retry_count': request.retry_count,
        URL_FULL: request.url,
        HTTP_REQUEST_METHOD: request.method,
    }


@docs_group('Other')
class CrawlerInstrumentor(BaseInstrumentor):
    """Helper class for instrumenting crawlers with OpenTelemetry."""

    # The instrumentor is a singleton. This is set outside of `__init__`, so that creating it again keeps the handler.
    _log_handler: OtelLogHandler | None = None

    def __init__(
        self,
        *,
        instrument_classes: list[type] | None = None,
        request_handling_instrumentation: bool = True,
        log_instrumentation: bool = True,
    ) -> None:
        """Initialize the instrumentor.

        Args:
            instrument_classes: List of classes to be instrumented - all their public methods and coroutines will be
                wrapped by generic instrumentation wrapper that will create spans for them.
            request_handling_instrumentation: When `True`, the most relevant methods in the request handling pipeline
                will be instrumented. When `False`, no request handling instrumentation will be done.
            log_instrumentation: When `True`, the records of the `crawlee` logger and its children are forwarded to the
                global OpenTelemetry logger provider. Without a configured provider, they are dropped.
        """
        self._tracer = get_tracer(__name__)
        self._log_instrumentation = log_instrumentation

        async def _simple_async_wrapper(wrapped: Any, _: Any, args: Any, kwargs: Any) -> Any:
            with self._tracer.start_as_current_span(
                name=wrapped.__name__, attributes={CODE_FUNCTION_NAME: wrapped.__qualname__}
            ):
                return await wrapped(*args, **kwargs)

        def _simple_wrapper(wrapped: Any, _: Any, args: Any, kwargs: Any) -> Any:
            with self._tracer.start_as_current_span(
                name=wrapped.__name__, attributes={CODE_FUNCTION_NAME: wrapped.__qualname__}
            ):
                return wrapped(*args, **kwargs)

        def _init_wrapper(wrapped: Any, _: Any, args: Any, kwargs: Any) -> None:
            with self._tracer.start_as_current_span(
                name=wrapped.__name__, attributes={CODE_FUNCTION_NAME: wrapped.__qualname__}
            ):
                wrapped(*args, **kwargs)

        self._instrumented: list[tuple[Any, str, Callable]] = []
        self._simple_wrapper = _simple_wrapper
        self._simple_async_wrapper = _simple_async_wrapper
        self._init_wrapper = _init_wrapper

        if instrument_classes:
            for _class in instrument_classes:
                self._instrument_all_public_methods(on_class=_class)

        if request_handling_instrumentation:

            async def run_wrapper(wrapped: Any, instance: BasicCrawler, args: Any, kwargs: Any) -> Any:
                with self._tracer.start_as_current_span(
                    name='crawlee.crawler.run', attributes={'crawlee.crawler.type': type(instance).__name__}
                ):
                    return await wrapped(*args, **kwargs)

            async def middleware_wrapper(wrapped: Any, instance: _Middleware, args: Any, kwargs: Any) -> Any:
                middleware_name = instance.generator.__name__  # ty:ignore[missing-attribute]  # valid in our context
                is_navigation = wrapped.__name__ == 'action' and middleware_name in _NAVIGATION_MIDDLEWARES
                with self._tracer.start_as_current_span(
                    name=f'{middleware_name}, {wrapped.__name__}',
                    kind=SpanKind.CLIENT if is_navigation else SpanKind.INTERNAL,
                    attributes={
                        **_get_request_attributes(instance.input_context.request),
                        CODE_FUNCTION_NAME: instance.generator.__qualname__,  # ty:ignore[missing-attribute]  # valid in our context
                    },
                ):
                    return await wrapped(*args, **kwargs)

            async def context_pipeline_wrapper(
                wrapped: Any, _: ContextPipeline[BasicCrawlingContext], args: Any, kwargs: Any
            ) -> Any:
                context = args[0]
                final_context_consumer = args[1]

                async def wrapped_final_consumer(*args: Any, **kwargs: Any) -> Any:
                    with self._tracer.start_as_current_span(
                        name='request_handler',
                        attributes=_get_request_attributes(context.request),
                    ):
                        return await final_context_consumer(*args, **kwargs)

                with self._tracer.start_as_current_span(
                    name='ContextPipeline',
                    attributes=_get_request_attributes(context.request),
                ):
                    return await wrapped(context, wrapped_final_consumer, **kwargs)

            async def _commit_request_handler_result_wrapper(
                wrapped: Callable[[Any], Any], _: BasicCrawler, args: Any, kwargs: Any
            ) -> Any:
                context = args[0]
                with self._tracer.start_as_current_span(
                    name='Commit results',
                    attributes=_get_request_attributes(context.request),
                ):
                    return await wrapped(*args, **kwargs)

            async def error_handler_wrapper(wrapped: Any, instance: BasicCrawler, args: Any, kwargs: Any) -> Any:
                if instance._error_handler is None:  # noqa: SLF001
                    return await wrapped(*args, **kwargs)

                with self._tracer.start_as_current_span(
                    name='error_handler', attributes=_get_request_attributes(args[0].request)
                ):
                    return await wrapped(*args, **kwargs)

            async def failed_request_handler_wrapper(
                wrapped: Any, instance: BasicCrawler, args: Any, kwargs: Any
            ) -> Any:
                if instance._failed_request_handler is None:  # noqa: SLF001
                    return await wrapped(*args, **kwargs)

                with self._tracer.start_as_current_span(
                    name='failed_request_handler', attributes=_get_request_attributes(args[0].request)
                ):
                    return await wrapped(*args, **kwargs)

            # Handpicked interesting methods to instrument
            self._instrumented.extend(
                [
                    (BasicCrawler, 'run', run_wrapper),
                    (_Middleware, 'action', middleware_wrapper),
                    (_Middleware, 'cleanup', middleware_wrapper),
                    (ContextPipeline, '__call__', context_pipeline_wrapper),
                    (BasicCrawler, '_BasicCrawler__run_task_function', self._simple_async_wrapper),
                    (BasicCrawler, '_commit_request_handler_result', _commit_request_handler_result_wrapper),
                    (BasicCrawler, '_call_error_handler', error_handler_wrapper),
                    (BasicCrawler, '_handle_failed_request', failed_request_handler_wrapper),
                ]
            )

    def instrumentation_dependencies(self) -> list[str]:
        """Return a list of python packages with versions that will be instrumented."""
        return ['crawlee']

    def _instrument_all_public_methods(self, on_class: type) -> None:
        public_coroutines = {
            name
            for name, member in inspect.getmembers(on_class, predicate=inspect.iscoroutinefunction)
            if not name.startswith('_')
        }
        public_methods = {
            name
            for name, member in inspect.getmembers(on_class, predicate=inspect.isfunction)
            if not name.startswith('_')
        } - public_coroutines

        for coroutine in public_coroutines:
            self._instrumented.append((on_class, coroutine, self._simple_async_wrapper))

        for method in public_methods:
            self._instrumented.append((on_class, method, self._simple_wrapper))

        self._instrumented.append((on_class, '__init__', self._init_wrapper))

    def _instrument(self, **_: Any) -> None:
        for _class, method, wrapper in self._instrumented:
            wrap_function_wrapper(_class, method, wrapper)
        if self._log_instrumentation:
            self._log_handler = OtelLogHandler()
            logging.getLogger('crawlee').addHandler(self._log_handler)

    def _uninstrument(self, **_: Any) -> None:
        for _class, method, __ in self._instrumented:
            unwrap(_class, method)
        if self._log_handler is not None:
            logging.getLogger('crawlee').removeHandler(self._log_handler)
            self._log_handler = None
