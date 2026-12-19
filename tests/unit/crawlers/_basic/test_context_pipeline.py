from __future__ import annotations

import asyncio
import contextvars
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest

from crawlee import CrawlingRequest
from crawlee._types import BasicCrawlingContext
from crawlee.crawlers import ContextPipeline
from crawlee.errors import (
    ContextPipelineFinalizationError,
    ContextPipelineInitializationError,
    ContextPipelineInterruptedError,
    CriticalError,
    RequestHandlerError,
)
from crawlee.sessions._session import Session

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator


@dataclass(frozen=True)
class EnhancedCrawlingContext(BasicCrawlingContext):
    foo: str


@dataclass(frozen=True)
class MoreEnhancedCrawlingContext(EnhancedCrawlingContext):
    bar: int


class _CustomBaseError(BaseException):
    """A `BaseException` that is neither an `Exception` nor a cancellation."""


async def test_calls_consumer_without_middleware() -> None:
    consumer = AsyncMock()

    pipeline = ContextPipeline()
    context = BasicCrawlingContext(
        request=CrawlingRequest.from_url(url='https://test.io/'),
        send_request=AsyncMock(),
        add_requests=AsyncMock(),
        session=Session(),
        proxy_info=AsyncMock(),
        push_data=AsyncMock(),
        use_state=AsyncMock(),
        get_key_value_store=AsyncMock(),
        log=logging.getLogger(),
        register_deferred_cleanup=lambda _: None,
        extend_timeout=AsyncMock(),
    )

    await pipeline(context, consumer)

    consumer.assert_called_once_with(context)


async def test_calls_consumers_and_middlewares() -> None:
    events = list[str]()

    async def consumer(context: MoreEnhancedCrawlingContext) -> None:
        events.append('consumer_called')
        assert context.bar == 4

    async def middleware_a(context: BasicCrawlingContext) -> AsyncGenerator[EnhancedCrawlingContext, None]:
        events.append('middleware_a_in')
        yield EnhancedCrawlingContext(
            request=context.request,
            foo='foo',
            send_request=AsyncMock(),
            add_requests=AsyncMock(),
            session=context.session,
            proxy_info=AsyncMock(),
            push_data=AsyncMock(),
            use_state=AsyncMock(),
            get_key_value_store=AsyncMock(),
            log=logging.getLogger(),
            register_deferred_cleanup=context.register_deferred_cleanup,
            extend_timeout=context.extend_timeout,
        )
        events.append('middleware_a_out')

    async def middleware_b(context: EnhancedCrawlingContext) -> AsyncGenerator[MoreEnhancedCrawlingContext, None]:
        events.append('middleware_b_in')
        yield MoreEnhancedCrawlingContext(
            request=context.request,
            foo=context.foo,
            bar=4,
            send_request=AsyncMock(),
            add_requests=AsyncMock(),
            session=context.session,
            proxy_info=AsyncMock(),
            push_data=AsyncMock(),
            use_state=AsyncMock(),
            get_key_value_store=AsyncMock(),
            log=logging.getLogger(),
            register_deferred_cleanup=context.register_deferred_cleanup,
            extend_timeout=context.extend_timeout,
        )
        events.append('middleware_b_out')

    pipeline = ContextPipeline[BasicCrawlingContext]().compose(middleware_a).compose(middleware_b)

    context = BasicCrawlingContext(
        request=CrawlingRequest.from_url(url='https://test.io/'),
        send_request=AsyncMock(),
        add_requests=AsyncMock(),
        session=Session(),
        proxy_info=AsyncMock(),
        push_data=AsyncMock(),
        use_state=AsyncMock(),
        get_key_value_store=AsyncMock(),
        log=logging.getLogger(),
        register_deferred_cleanup=lambda _: None,
        extend_timeout=AsyncMock(),
    )
    await pipeline(context, consumer)

    assert events == [
        'middleware_a_in',
        'middleware_b_in',
        'consumer_called',
        'middleware_b_out',
        'middleware_a_out',
    ]


async def test_wraps_consumer_errors() -> None:
    consumer = AsyncMock(side_effect=RuntimeError('Arbitrary crash for testing purposes'))

    pipeline = ContextPipeline()
    context = BasicCrawlingContext(
        request=CrawlingRequest.from_url(url='https://test.io/'),
        send_request=AsyncMock(),
        add_requests=AsyncMock(),
        session=Session(),
        proxy_info=AsyncMock(),
        push_data=AsyncMock(),
        use_state=AsyncMock(),
        get_key_value_store=AsyncMock(),
        log=logging.getLogger(),
        register_deferred_cleanup=lambda _: None,
        extend_timeout=AsyncMock(),
    )

    with pytest.raises(RequestHandlerError):
        await pipeline(context, consumer)


async def test_handles_exceptions_in_middleware_initialization() -> None:
    consumer = AsyncMock()
    cleanup = AsyncMock()

    async def step_1(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        yield context
        await cleanup()

    async def step_2(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        raise RuntimeError('Crash during middleware initialization')
        yield context

    pipeline = ContextPipeline().compose(step_1).compose(step_2)
    context = BasicCrawlingContext(
        request=CrawlingRequest.from_url(url='https://test.io/'),
        send_request=AsyncMock(),
        add_requests=AsyncMock(),
        session=Session(),
        proxy_info=AsyncMock(),
        push_data=AsyncMock(),
        use_state=AsyncMock(),
        get_key_value_store=AsyncMock(),
        log=logging.getLogger(),
        register_deferred_cleanup=lambda _: None,
        extend_timeout=AsyncMock(),
    )

    with pytest.raises(ContextPipelineInitializationError):
        await pipeline(context, consumer)

    assert not consumer.called
    assert cleanup.called


@pytest.mark.parametrize(
    ('failure', 'cleanup_error_type', 'expected_error'),
    [
        pytest.param('consumer', RuntimeError, RequestHandlerError, id='consumer-error'),
        pytest.param('initialization', RuntimeError, ContextPipelineInitializationError, id='initialization-error'),
        pytest.param('interruption', RuntimeError, ContextPipelineInterruptedError, id='pipeline-interrupted'),
        pytest.param('cancellation', RuntimeError, asyncio.CancelledError, id='task-cancelled'),
        pytest.param('cleanup', RuntimeError, ContextPipelineFinalizationError, id='earlier-cleanup-error'),
        pytest.param('later-cancellation', RuntimeError, asyncio.CancelledError, id='later-cancellation'),
        pytest.param('later-second-yield', RuntimeError, RuntimeError, id='later-second-yield'),
        pytest.param('later-base-exception', RuntimeError, _CustomBaseError, id='later-base-exception'),
        pytest.param('cancellation', CriticalError, asyncio.CancelledError, id='critical-after-task-cancelled'),
        pytest.param('no-yield', CriticalError, RuntimeError, id='critical-after-no-yield'),
        pytest.param(
            'initialization-critical',
            CriticalError,
            ContextPipelineInitializationError,
            id='critical-after-critical-initialization-error',
        ),
        pytest.param(
            'consumer-critical', CriticalError, RequestHandlerError, id='critical-after-critical-consumer-error'
        ),
        pytest.param(
            'cleanup-critical', CriticalError, ContextPipelineFinalizationError, id='critical-after-critical-cleanup'
        ),
    ],
)
async def test_shadowed_cleanup_error_logged(
    caplog: pytest.LogCaptureFixture,
    failure: str,
    cleanup_error_type: type[Exception],
    expected_error: type[BaseException],
) -> None:
    """A cleanup error is only logged when an earlier error or a later cleanup's `BaseException` takes precedence."""
    cleanup = AsyncMock()
    cleanup_error = cleanup_error_type('Crash during middleware finalization')

    async def step_1(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        yield context
        await cleanup()
        if failure == 'later-cancellation':
            pipeline_task.cancel()
            await asyncio.sleep(0)
        if failure == 'later-second-yield':
            yield context
        if failure == 'later-base-exception':
            raise _CustomBaseError

    async def step_2(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        yield context
        raise cleanup_error

    async def step_3(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        if failure == 'initialization':
            raise RuntimeError('Crash during middleware initialization')
        if failure == 'interruption':
            raise ContextPipelineInterruptedError
        if failure == 'initialization-critical':
            raise CriticalError('Critical error during middleware initialization')
        if failure == 'no-yield':
            return
        yield context
        if failure == 'cleanup':
            raise RuntimeError('Earlier crash during middleware finalization')
        if failure == 'cleanup-critical':
            raise CriticalError('Earlier critical error during middleware finalization')

    async def consumer(_context: BasicCrawlingContext) -> None:
        if failure == 'consumer':
            raise RuntimeError('Crash in the consumer')
        if failure == 'consumer-critical':
            raise CriticalError('Critical error in the consumer')
        if failure == 'cancellation':
            pipeline_task.cancel()
            await asyncio.sleep(0)

    pipeline = ContextPipeline().compose(step_1).compose(step_2).compose(step_3)
    context = BasicCrawlingContext(
        request=CrawlingRequest.from_url(url='https://test.io/'),
        send_request=AsyncMock(),
        add_requests=AsyncMock(),
        session=Session(),
        proxy_info=AsyncMock(),
        push_data=AsyncMock(),
        use_state=AsyncMock(),
        get_key_value_store=AsyncMock(),
        log=logging.getLogger(),
        register_deferred_cleanup=lambda _: None,
        extend_timeout=AsyncMock(),
    )

    pipeline_task = asyncio.create_task(pipeline(context, consumer))

    with pytest.raises(expected_error):
        await pipeline_task

    cleanup.assert_awaited_once()
    [record] = caplog.records
    assert record.levelno == logging.WARNING
    assert record.getMessage() == 'Failed to clean up a middleware for the request https://test.io/'
    assert record.exc_info
    logged_error = record.exc_info[1]
    assert isinstance(logged_error, ContextPipelineFinalizationError)
    assert logged_error.wrapped_exception is cleanup_error


@pytest.mark.parametrize(
    ('failure', 'replaced_error', 'message'),
    [
        pytest.param(
            'consumer',
            RequestHandlerError,
            'A critical error in a middleware cleanup replaces the error of the request https://test.io/',
            id='consumer-error',
        ),
        pytest.param(
            'initialization',
            ContextPipelineInitializationError,
            'A critical error in a middleware cleanup replaces the error of the request https://test.io/',
            id='initialization-error',
        ),
        pytest.param(
            'interruption',
            ContextPipelineInterruptedError,
            'A critical error in a middleware cleanup replaces the error of the request https://test.io/',
            id='pipeline-interrupted',
        ),
        pytest.param(
            'cleanup',
            ContextPipelineFinalizationError,
            'Failed to clean up a middleware for the request https://test.io/',
            id='earlier-cleanup-error',
        ),
    ],
)
async def test_critical_cleanup_error_raised(
    caplog: pytest.LogCaptureFixture, failure: str, replaced_error: type[Exception], message: str
) -> None:
    """A `CriticalError` from a cleanup is raised in place of an earlier error, which is logged as a warning."""
    critical_error = CriticalError('Out of credits')

    async def step_1(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        yield context
        raise critical_error

    async def step_2(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        if failure == 'initialization':
            raise RuntimeError('Crash during middleware initialization')
        if failure == 'interruption':
            raise ContextPipelineInterruptedError
        yield context
        if failure == 'cleanup':
            raise RuntimeError('Earlier crash during middleware finalization')

    consumer = AsyncMock(side_effect=RuntimeError('Crash in the consumer') if failure == 'consumer' else None)
    pipeline = ContextPipeline().compose(step_1).compose(step_2)
    context = BasicCrawlingContext(
        request=CrawlingRequest.from_url(url='https://test.io/'),
        send_request=AsyncMock(),
        add_requests=AsyncMock(),
        session=Session(),
        proxy_info=AsyncMock(),
        push_data=AsyncMock(),
        use_state=AsyncMock(),
        get_key_value_store=AsyncMock(),
        log=logging.getLogger(),
        register_deferred_cleanup=lambda _: None,
        extend_timeout=AsyncMock(),
    )

    with pytest.raises(ContextPipelineFinalizationError) as exc_info:
        await pipeline(context, consumer)

    assert exc_info.value.wrapped_exception is critical_error
    [record] = caplog.records
    assert record.levelno == logging.WARNING
    assert record.getMessage() == message
    assert record.exc_info
    assert isinstance(record.exc_info[1], replaced_error)


@pytest.mark.parametrize(
    ('violation', 'message'),
    [
        pytest.param('interruption', 'pipeline interrupted in the finalization step', id='pipeline-interrupted'),
        pytest.param('second-yield', 'yielded more than once', id='second-yield'),
    ],
)
async def test_cleanup_protocol_error_propagates(violation: str, message: str) -> None:
    """A protocol violation in a middleware cleanup raises a plain `RuntimeError`, even after a consumer error."""

    async def step(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        yield context
        if violation == 'interruption':
            raise ContextPipelineInterruptedError
        yield context

    pipeline = ContextPipeline().compose(step)
    context = BasicCrawlingContext(
        request=CrawlingRequest.from_url(url='https://test.io/'),
        send_request=AsyncMock(),
        add_requests=AsyncMock(),
        session=Session(),
        proxy_info=AsyncMock(),
        push_data=AsyncMock(),
        use_state=AsyncMock(),
        get_key_value_store=AsyncMock(),
        log=logging.getLogger(),
        register_deferred_cleanup=lambda _: None,
        extend_timeout=AsyncMock(),
    )

    with pytest.raises(RuntimeError, match=message):
        await pipeline(context, AsyncMock(side_effect=RuntimeError('Crash in the consumer')))


@pytest.mark.parametrize(
    ('location', 'expected_error'),
    [
        pytest.param('consumer', RequestHandlerError, id='consumer'),
        pytest.param('initialization', ContextPipelineInitializationError, id='middleware-initialization'),
        pytest.param('cleanup', ContextPipelineFinalizationError, id='middleware-cleanup'),
    ],
)
async def test_wraps_stray_cancelled_error(
    *,
    location: str,
    expected_error: type[RequestHandlerError | ContextPipelineInitializationError | ContextPipelineFinalizationError],
) -> None:
    """A `CancelledError` raised while nothing cancels the task is wrapped like any other error."""
    consumer = AsyncMock(side_effect=asyncio.CancelledError if location == 'consumer' else None)

    async def step(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        if location == 'initialization':
            raise asyncio.CancelledError
        yield context
        if location == 'cleanup':
            raise asyncio.CancelledError

    pipeline = ContextPipeline().compose(step)
    context = BasicCrawlingContext(
        request=CrawlingRequest.from_url(url='https://test.io/'),
        send_request=AsyncMock(),
        add_requests=AsyncMock(),
        session=Session(),
        proxy_info=AsyncMock(),
        push_data=AsyncMock(),
        use_state=AsyncMock(),
        get_key_value_store=AsyncMock(),
        log=logging.getLogger(),
        register_deferred_cleanup=lambda _: None,
        extend_timeout=AsyncMock(),
    )

    with pytest.raises(expected_error) as exc_info:
        await pipeline(context, consumer)

    wrapped = exc_info.value.wrapped_exception
    assert isinstance(wrapped, RuntimeError)
    assert isinstance(wrapped.__cause__, asyncio.CancelledError)


@pytest.mark.parametrize(
    'in_middleware',
    [
        pytest.param(False, id='consumer'),
        pytest.param(True, id='middleware-initialization'),
    ],
)
async def test_task_cancellation_propagates(*, in_middleware: bool) -> None:
    """The `CancelledError` of a task that is being cancelled propagates unwrapped."""
    started = asyncio.Event()

    async def wait_forever(_context: BasicCrawlingContext) -> None:
        started.set()
        await asyncio.Event().wait()

    async def step(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        if in_middleware:
            await wait_forever(context)
        yield context

    pipeline = ContextPipeline().compose(step)
    context = BasicCrawlingContext(
        request=CrawlingRequest.from_url(url='https://test.io/'),
        send_request=AsyncMock(),
        add_requests=AsyncMock(),
        session=Session(),
        proxy_info=AsyncMock(),
        push_data=AsyncMock(),
        use_state=AsyncMock(),
        get_key_value_store=AsyncMock(),
        log=logging.getLogger(),
        register_deferred_cleanup=lambda _: None,
        extend_timeout=AsyncMock(),
    )

    pipeline_task = asyncio.create_task(pipeline(context, wait_forever))
    await started.wait()
    pipeline_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await pipeline_task


@pytest.mark.parametrize(
    ('failure', 'expected_error'),
    [
        pytest.param('cancellation', asyncio.CancelledError, id='cancellation'),
        pytest.param('interruption', RuntimeError, id='pipeline-interrupted'),
        pytest.param('second-yield', RuntimeError, id='second-yield'),
        pytest.param('base-exception', _CustomBaseError, id='base-exception'),
    ],
)
@pytest.mark.parametrize('consumer_fails', [False, True], ids=['consumer-ok', 'consumer-fails'])
async def test_outer_cleanup_runs_when_inner_cleanup_raises_base_exception(
    caplog: pytest.LogCaptureFixture,
    failure: str,
    expected_error: type[BaseException],
    *,
    consumer_fails: bool,
) -> None:
    """An interruption, protocol error, `BaseException`, or cancellation in cleanup runs outer cleanups."""
    var = contextvars.ContextVar[str]('outer_context_var')
    events = list[str]()
    later_cleanup_error = RuntimeError('Outer cleanup error after inner base exception')

    async def outer(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        token = var.set('active')
        try:
            yield context
            events.append('outer_after_yield')
        finally:
            var.reset(token)
            events.append('outer_finally')

    async def failing_outer(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        yield context
        events.append('failing_outer')
        raise later_cleanup_error

    async def inner(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        yield context
        events.append('inner_cleanup')
        if failure == 'cancellation':
            pipeline_task.cancel()
            await asyncio.sleep(0)
        elif failure == 'interruption':
            raise ContextPipelineInterruptedError
        elif failure == 'second-yield':
            yield context
        else:
            raise _CustomBaseError

    pipeline = ContextPipeline().compose(outer).compose(failing_outer).compose(inner)
    context = BasicCrawlingContext(
        request=CrawlingRequest.from_url(url='https://test.io/'),
        send_request=AsyncMock(),
        add_requests=AsyncMock(),
        session=Session(),
        proxy_info=AsyncMock(),
        push_data=AsyncMock(),
        use_state=AsyncMock(),
        get_key_value_store=AsyncMock(),
        log=logging.getLogger(),
        register_deferred_cleanup=lambda _: None,
        extend_timeout=AsyncMock(),
    )
    consumer = AsyncMock(side_effect=RuntimeError('Consumer failure') if consumer_fails else None)

    pipeline_task = asyncio.create_task(pipeline(context, consumer))

    with pytest.raises(expected_error):
        await pipeline_task

    assert events == ['inner_cleanup', 'failing_outer', 'outer_after_yield', 'outer_finally']
    [record] = caplog.records
    assert record.levelno == logging.WARNING
    assert record.exc_info
    assert isinstance(record.exc_info[1], ContextPipelineFinalizationError)
    assert record.exc_info[1].wrapped_exception is later_cleanup_error


async def test_first_base_exception_propagates_when_multiple_cleanups_fail(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When two cleanups raise `BaseException`s, the first propagates and the later one is logged."""
    events = list[str]()

    async def outer_second_yield(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        yield context
        events.append('outer_before_second_yield')
        yield context

    async def inner_cancel(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        yield context
        events.append('inner_cancel')
        pipeline_task.cancel()
        await asyncio.sleep(0)

    pipeline = ContextPipeline().compose(outer_second_yield).compose(inner_cancel)
    context = BasicCrawlingContext(
        request=CrawlingRequest.from_url(url='https://test.io/'),
        send_request=AsyncMock(),
        add_requests=AsyncMock(),
        session=Session(),
        proxy_info=AsyncMock(),
        push_data=AsyncMock(),
        use_state=AsyncMock(),
        get_key_value_store=AsyncMock(),
        log=logging.getLogger(),
        register_deferred_cleanup=lambda _: None,
        extend_timeout=AsyncMock(),
    )

    pipeline_task = asyncio.create_task(pipeline(context, AsyncMock()))

    with pytest.raises(asyncio.CancelledError):
        await pipeline_task

    assert events == ['inner_cancel', 'outer_before_second_yield']
    [record] = caplog.records
    assert record.levelno == logging.WARNING
    assert record.exc_info
    assert isinstance(record.exc_info[1], RuntimeError)
    assert 'yielded more than once' in str(record.exc_info[1])


async def test_generator_exit_in_cleanup_propagates_without_running_outer_awaits() -> None:
    """Closing the pipeline coroutine during cleanup does not catch `GeneratorExit`."""
    entered = asyncio.Event()
    outer_cleaned_up = False

    async def outer(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        nonlocal outer_cleaned_up
        yield context
        await asyncio.sleep(0)
        outer_cleaned_up = True

    async def inner(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        yield context
        entered.set()
        await asyncio.sleep(0)

    pipeline = ContextPipeline().compose(outer).compose(inner)
    context = BasicCrawlingContext(
        request=CrawlingRequest.from_url(url='https://test.io/'),
        send_request=AsyncMock(),
        add_requests=AsyncMock(),
        session=Session(),
        proxy_info=AsyncMock(),
        push_data=AsyncMock(),
        use_state=AsyncMock(),
        get_key_value_store=AsyncMock(),
        log=logging.getLogger(),
        register_deferred_cleanup=lambda _: None,
        extend_timeout=AsyncMock(),
    )

    coro = pipeline(context, AsyncMock())
    coro.send(None)
    await asyncio.sleep(0)
    assert entered.is_set()
    coro.close()
    assert not outer_cleaned_up
