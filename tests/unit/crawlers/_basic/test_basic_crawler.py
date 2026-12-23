# ruff: noqa: ARG001
from __future__ import annotations

import asyncio
import csv
import json
import logging
import os
import re
import signal
import sys
import time
from asyncio import Future
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from contextlib import nullcontext, suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from itertools import chain, product, repeat
from multiprocessing import get_context
from typing import TYPE_CHECKING, Any, Literal, cast
from unittest.mock import ANY, AsyncMock, MagicMock, Mock, call, create_autospec, patch

import pytest

from crawlee import ConcurrencySettings, CrawlingRequest, Glob, service_locator
from crawlee._log_config import CrawleeLogFormatter
from crawlee._request import Request, RequestState
from crawlee._types import BasicCrawlingContext, EnqueueLinksKwargs
from crawlee._utils.console import BORDER
from crawlee._utils.robots import RobotsTxtFile
from crawlee._utils.time import SharedTimeout
from crawlee.autoscaling import AutoscaledPool, ConcurrencyConsumer, ConcurrencySystem
from crawlee.configuration import Configuration
from crawlee.crawlers import BasicCrawler, ContextPipeline, HttpCrawlingContext
from crawlee.crawlers._basic._crawler_run import CrawlerRun
from crawlee.errors import (
    AfterCommitError,
    ContextPipelineInterruptedError,
    CriticalError,
    MissingRouteError,
    NonRetryableError,
    PersistentRateLimitError,
    RequestCollisionError,
    RequestThrottledError,
    RetryRequestError,
    SessionError,
    UserDefinedErrorHandlerError,
)
from crawlee.events import (
    Event,
    EventAbortingData,
    EventMigratingData,
    EventStatusMessageData,
    LocalEventManager,
)
from crawlee.http_clients import HttpResponse, IHttpClient, ImpitHttpClient
from crawlee.proxy_configuration import IProxyConfiguration, ProxyConfiguration, ProxyInfo
from crawlee.request_loaders import (
    AddRequestsResult,
    FinishedStatus,
    MinIntervalSignal,
    RateLimitedSignal,
    RequestList,
    RequestManager,
    RequestManagerTandem,
    RequestSourceStatus,
    StalledStatus,
    ThrottlingRequestManager,
    WaitingStatus,
)
from crawlee.router import Router
from crawlee.sessions import ISession, ISessionPool, Session, SessionCookies, SessionPool
from crawlee.statistics import FinalStatistics, Statistics, StatisticsState
from crawlee.storage_backends import FileSystemStorageBackend, MemoryStorageBackend
from crawlee.storages import Dataset, KeyValueStore, RequestQueue, StorageWritePolicy, direct_storage_access, use_state
from crawlee.storages import _utils as storages_utils
from tests._utils import open_throttler_held_until_reclaim, poll_until_condition

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
    from contextlib import AbstractContextManager
    from pathlib import Path

    from crawlee._types import JsonSerializable
    from crawlee.storage_backends.models import ProcessedRequest, RequestQueueMetadata


async def test_processes_requests_from_explicit_queue() -> None:
    queue = await RequestQueue.open()
    await queue.add_requests(['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com'])

    crawler = BasicCrawler(request_manager=queue)
    calls = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        calls.append(context.request.url)

    await crawler.run()

    assert calls == ['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com']


@pytest.mark.parametrize(
    'error_type',
    [pytest.param(RuntimeError, id='runtime-error'), pytest.param(TimeoutError, id='timeout-error')],
)
async def test_propagates_request_queue_status_errors(
    monkeypatch: pytest.MonkeyPatch, error_type: type[Exception]
) -> None:
    """A request manager failure reaches the caller, and the crawler can be run again once the manager recovers."""
    queue = await RequestQueue.open()
    await queue.add_request('https://a.placeholder.com')
    crawler = BasicCrawler(request_manager=queue)
    handled_urls = []

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        handled_urls.append(context.request.url)

    error = error_type('Queue status unavailable')
    with monkeypatch.context() as monkey:
        monkey.setattr(queue, 'check_readiness', AsyncMock(side_effect=error))
        with pytest.raises(error_type, match='Queue status unavailable') as exc_info:
            await crawler.run()
        assert exc_info.value is error

    assert handled_urls == []
    assert (await queue.check_readiness()).status == 'ready'

    await crawler.run()
    assert handled_urls == ['https://a.placeholder.com']
    assert (await queue.check_readiness()).status == 'finished'


async def test_crawler_is_usable_after_a_failed_run_setup(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failure before the crawl starts leaves the instance usable, so the caller can retry after handling it."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue)
    handled_urls = []

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        handled_urls.append(context.request.url)

    with monkeypatch.context() as monkey:
        monkey.setattr(queue, 'add_requests', AsyncMock(side_effect=RuntimeError('Queue unavailable')))
        with pytest.raises(RuntimeError, match='Queue unavailable'):
            await crawler.run(['https://a.placeholder.com'])

    await crawler.run(['https://a.placeholder.com'])
    assert handled_urls == ['https://a.placeholder.com']


async def test_failed_run_keeps_pending_requests_for_the_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Requests left pending by a failed run survive into the retry even when an earlier run completed."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue)
    handled_urls = []

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        handled_urls.append(context.request.url)

    await crawler.run(['https://a.placeholder.com'])
    assert handled_urls == ['https://a.placeholder.com']

    with monkeypatch.context() as monkey:
        monkey.setattr(queue, 'check_readiness', AsyncMock(side_effect=RuntimeError('Queue status unavailable')))
        with pytest.raises(RuntimeError, match='Queue status unavailable'):
            await crawler.run(['https://b.placeholder.com'])

    await crawler.run()
    assert handled_urls == ['https://a.placeholder.com', 'https://b.placeholder.com']


async def test_crawler_is_usable_after_a_failure_after_the_crawl(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failure after the crawl leaves the instance usable, and the next run continues the same queue."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue)
    handled_urls = []

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        handled_urls.append(context.request.url)

    await crawler.run(['https://a.placeholder.com'])
    assert handled_urls == ['https://a.placeholder.com']

    with monkeypatch.context() as monkey:
        monkey.setattr(crawler, '_save_crawler_state', AsyncMock(side_effect=RuntimeError('Key-value store down')))
        with pytest.raises(RuntimeError, match='Key-value store down'):
            await crawler.run()

    await queue.add_request('https://b.placeholder.com')
    await crawler.run()
    assert handled_urls == ['https://a.placeholder.com', 'https://b.placeholder.com']


async def test_processes_requests_from_request_source_tandem() -> None:
    request_queue = await RequestQueue.open()
    await request_queue.add_requests(
        ['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com']
    )

    request_list = RequestList(['https://a.placeholder.com', 'https://d.placeholder.com', 'https://e.placeholder.com'])

    crawler = BasicCrawler(request_manager=RequestManagerTandem(request_list, request_queue))
    calls = set[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        calls.add(context.request.url)

    await crawler.run()

    assert calls == {
        'https://a.placeholder.com',
        'https://b.placeholder.com',
        'https://c.placeholder.com',
        'https://d.placeholder.com',
        'https://e.placeholder.com',
    }


async def test_processes_requests_from_run_args() -> None:
    crawler = BasicCrawler()
    calls = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        calls.append(context.request.url)

    await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com'])

    assert calls == ['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com']


async def test_router_passed_as_request_handler() -> None:
    """A `Router` passed as `request_handler` becomes the crawler's router and handles the requests."""
    router = Router[BasicCrawlingContext]()
    visit = Mock()

    @router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visit(context.request.url)

    crawler = BasicCrawler(request_handler=router)
    await crawler.run(['https://a.placeholder.com'])

    assert crawler.router is router
    visit.assert_called_once_with('https://a.placeholder.com')


async def test_router_can_be_assigned_only_once() -> None:
    """A router assigned to `BasicCrawler.router` handles the requests, and assigning a second router raises."""
    router = Router[BasicCrawlingContext]()
    visit = Mock()

    @router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visit(context.request.url)

    crawler = BasicCrawler()
    crawler.router = router

    with pytest.raises(RuntimeError, match='A router is already set'):
        crawler.router = Router[BasicCrawlingContext]()

    await crawler.run(['https://a.placeholder.com'])

    visit.assert_called_once_with('https://a.placeholder.com')


async def test_allows_multiple_run_calls(caplog: pytest.LogCaptureFixture) -> None:
    """A repeated run continues the same queue, so it crawls only the new requests and doesn't warn."""
    crawler = BasicCrawler()
    calls = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        calls.append(context.request.url)

    await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com'])
    with caplog.at_level(logging.WARNING):
        await crawler.run(
            [
                'https://a.placeholder.com',
                'https://b.placeholder.com',
                'https://c.placeholder.com',
                'https://d.placeholder.com',
            ]
        )

    assert calls == [
        'https://a.placeholder.com',
        'https://b.placeholder.com',
        'https://c.placeholder.com',
        'https://d.placeholder.com',
    ]
    assert processed_no_requests_warnings(caplog) == []


@pytest.mark.parametrize(
    ('crawler_kwargs', 'max_retries', 'expected_attempts'),
    [
        pytest.param({}, None, 4, id='default-limit'),
        pytest.param({'max_request_retries': 0}, None, 1, id='crawler-limit'),
        pytest.param({'max_request_retries': 0}, 1, 2, id='request-limit'),
    ],
)
async def test_retry_limit(crawler_kwargs: dict[str, Any], max_retries: int | None, expected_attempts: int) -> None:
    """A failing request is retried up to its `max_retries`, else the crawler's `max_request_retries`, 3 by default."""
    handler_mock = AsyncMock(side_effect=RuntimeError('Arbitrary crash for testing purposes'))
    crawler = BasicCrawler(request_handler=handler_mock, **crawler_kwargs)

    await crawler.run([Request.from_url('https://a.placeholder.com', max_retries=max_retries)])

    assert handler_mock.await_count == expected_attempts


@pytest.mark.parametrize(
    'use_tandem',
    [
        pytest.param(False, id='request-queue'),
        pytest.param(True, id='tandem'),
    ],
)
async def test_no_new_tasks_while_only_request_in_progress(
    *, use_tandem: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No new tasks should be scheduled while queue is empty and only one request is in progress."""
    concurrency = 4
    url = 'https://a.placeholder.com'
    crawler = BasicCrawler(
        request_manager=await RequestList([url]).to_tandem() if use_tandem else None,
        concurrency_settings=ConcurrencySettings(desired_concurrency=concurrency, max_concurrency=concurrency),
    )

    request_manager = await crawler.get_request_manager()
    fetch_next_request = AsyncMock(wraps=request_manager.fetch_next_request)
    monkeypatch.setattr(request_manager, 'fetch_next_request', fetch_next_request)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await asyncio.sleep(0.2)

    await crawler.run(None if use_tandem else [url])

    fetch_next_request.assert_awaited_once()


@pytest.mark.parametrize(
    ('error', 'no_retry'),
    [
        pytest.param(RuntimeError('Arbitrary crash for testing purposes'), True, id='no-retry'),
        pytest.param(NonRetryableError('Arbitrary crash for testing purposes'), False, id='non-retryable-error'),
        pytest.param(RetryRequestError(), True, id='retry-request-error-with-no-retry'),
    ],
)
async def test_request_fails_without_retry(error: Exception, *, no_retry: bool) -> None:
    """A request with `no_retry` or a `NonRetryableError` fails at once, without the error handler."""
    crawler = BasicCrawler()
    handler_mock = AsyncMock(side_effect=error)
    error_handler_mock = AsyncMock()
    failed_request_handler_mock = AsyncMock()
    crawler.router.default_handler(handler_mock)
    crawler.error_handler(error_handler_mock)
    crawler.failed_request_handler(failed_request_handler_mock)

    await crawler.run([Request.from_url('https://a.placeholder.com', no_retry=no_retry)])

    handler_mock.assert_awaited_once()
    error_handler_mock.assert_not_awaited()
    failed_request_handler_mock.assert_awaited_once_with(ANY, error)


async def test_missing_route_fails_without_retry() -> None:
    """An unmatched request fails at once, counts as a good use of its session, and the crawl goes on."""
    # One request at a time, so the matching request is processed after the other one fails. Both use the only session.
    session_pool = SessionPool(max_pool_size=1)
    crawler = BasicCrawler(
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        session_pool=session_pool,
    )
    handler_mock = AsyncMock()
    error_handler_mock = AsyncMock()
    failed_request_handler_mock = AsyncMock()
    crawler.router.handler('A')(handler_mock)
    crawler.error_handler(error_handler_mock)
    crawler.failed_request_handler(failed_request_handler_mock)

    async with session_pool:
        await crawler.run(
            [
                Request.from_url('https://a.placeholder.com', label='B'),
                Request.from_url('https://b.placeholder.com', label='A'),
            ]
        )

    handler_mock.assert_awaited_once()
    error_handler_mock.assert_not_awaited()
    failed_request_handler_mock.assert_awaited_once()
    _, error = failed_request_handler_mock.await_args_list[0].args
    assert isinstance(error, MissingRouteError)
    session = cast('Session', handler_mock.await_args_list[0].args[0].session)
    assert session.usage_count == 2
    assert session.error_score == 0


@pytest.mark.parametrize(
    'max_retries',
    [
        pytest.param(None, id='crawler-limit'),
        pytest.param(1, id='request-limit'),
    ],
)
async def test_retry_request_error_skips_limit(max_retries: int | None) -> None:
    """A `RetryRequestError` retries past the crawler or request limit, calls the error handler and counts retries."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue, max_request_retries=1)
    request = Request.from_url('https://a.placeholder.com', max_retries=max_retries)
    handler_mock = AsyncMock(side_effect=[RetryRequestError(), RetryRequestError(), RetryRequestError(), None])
    error_handler_mock = AsyncMock()
    crawler.router.default_handler(handler_mock)
    crawler.error_handler(error_handler_mock)

    await crawler.run([request])

    assert handler_mock.await_count == 4
    assert error_handler_mock.await_count == 3
    stored_request = await queue.get_request(request.unique_key)
    assert stored_request is not None
    assert stored_request.retry_count == 3


async def test_calls_error_handler() -> None:
    # Data structure to better track the calls to the error handler.
    @dataclass(frozen=True)
    class Call:
        url: str
        error: Exception
        retry_count: int

    # List to store the information of calls to the error handler.
    calls = list[Call]()

    crawler = BasicCrawler(max_request_retries=2)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        if context.request.url == 'https://b.placeholder.com':
            raise RuntimeError('Arbitrary crash for testing purposes')

    @crawler.error_handler
    async def error_handler(context: BasicCrawlingContext, error: Exception) -> None:
        # Append the current call information.
        calls.append(Call(context.request.url, error, context.request.retry_count))

    await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com'])

    # Verify that the error handler was called twice
    assert len(calls) == 2

    # Check calls
    for error_call in calls:
        assert error_call.url == 'https://b.placeholder.com'
        assert isinstance(error_call.error, RuntimeError)

    # The error handler sees the number of retries before the failed attempt.
    assert [error_call.retry_count for error_call in calls] == [0, 1]


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(RuntimeError('Arbitrary crash for testing purposes'), id='regular-error'),
        pytest.param(SessionError('Arbitrary session error for testing purposes'), id='session-error'),
    ],
)
async def test_error_handler_return_ignored(error: Exception) -> None:
    """A request returned by the error handler isn't added, and the original request is retried until it fails."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue, max_request_retries=1)
    request = Request.from_url('https://a.placeholder.com')
    returned_request = Request.from_url('https://a.placeholder.com', unique_key='returned')
    handler_mock = AsyncMock(side_effect=error)
    error_handler_mock = AsyncMock(return_value=returned_request)
    crawler.router.default_handler(handler_mock)
    crawler.error_handler(error_handler_mock)

    await crawler.run([request])

    handled_keys = [call.args[0].request.unique_key for call in handler_mock.await_args_list]
    assert handled_keys == [request.unique_key, request.unique_key]
    error_handler_mock.assert_awaited()
    assert await queue.get_request(returned_request.unique_key) is None
    stored_request = await queue.get_request(request.unique_key)
    assert stored_request is not None
    assert CrawlingRequest.from_request(stored_request).state == RequestState.ERROR


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(RuntimeError('Arbitrary crash for testing purposes'), id='regular-error'),
        pytest.param(SessionError('Arbitrary session error for testing purposes'), id='session-error'),
        pytest.param(RetryRequestError(), id='retry-request-error'),
    ],
)
async def test_error_handler_no_retry_fails(error: Exception) -> None:
    """Setting `no_retry` in the error handler fails the request without another attempt."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue)
    request = Request.from_url('https://a.placeholder.com')
    handler_mock = AsyncMock(side_effect=[error, None])
    failed_request_handler_mock = AsyncMock()
    crawler.router.default_handler(handler_mock)
    crawler.failed_request_handler(failed_request_handler_mock)

    @crawler.error_handler
    async def error_handler(context: BasicCrawlingContext, _error: Exception) -> None:
        context.request.no_retry = True

    await crawler.run([request])

    handler_mock.assert_awaited_once()
    failed_request_handler_mock.assert_awaited_once()
    assert crawler.statistics.error_tracker.total == 1
    assert crawler.statistics.error_tracker_retry.total == 0
    stored_request = await queue.get_request(request.unique_key)
    assert stored_request is not None
    assert stored_request.retry_count == 0


async def test_no_retry_still_retires_session() -> None:
    """A `SessionError` retires the session also when the error handler stops the retries with `no_retry`."""
    crawler = BasicCrawler()
    handler_mock = AsyncMock(side_effect=SessionError('Arbitrary session error for testing purposes'))
    crawler.router.default_handler(handler_mock)

    @crawler.error_handler
    async def error_handler(context: BasicCrawlingContext, _error: Exception) -> None:
        context.request.no_retry = True

    await crawler.run(['https://a.placeholder.com'])

    handler_mock.assert_awaited_once()
    session = handler_mock.await_args_list[0].args[0].session
    assert session.retired


async def test_session_errors_spend_retries() -> None:
    """Session errors and other errors spend the same `max_request_retries` budget."""
    request_handler = AsyncMock(
        side_effect=[SessionError('blocked'), RuntimeError('crash'), SessionError('blocked'), RuntimeError('crash')]
    )
    failed_request_handler = AsyncMock()
    crawler = BasicCrawler(max_request_retries=3, request_handler=request_handler)
    crawler.failed_request_handler(failed_request_handler)

    await crawler.run(['https://a.placeholder.com'])

    assert request_handler.await_count == 4
    failed_request_handler.assert_awaited_once()
    context, error = failed_request_handler.call_args.args
    assert context.request.retry_count == 3
    assert isinstance(error, RuntimeError)


async def test_session_retired_every_attempt() -> None:
    """A session error retires the session on every attempt, including the last one, without marking it bad."""
    sessions = list[Session]()

    async def request_handler(context: BasicCrawlingContext) -> None:
        sessions.append(cast('Session', context.session))
        raise SessionError('blocked')

    session_pool = SessionPool(max_pool_size=1)
    crawler = BasicCrawler(max_request_retries=2, request_handler=request_handler, session_pool=session_pool)

    with patch.object(Session, 'mark_bad') as mark_bad:
        async with session_pool:
            await crawler.run(['https://a.placeholder.com'])

    assert len(sessions) == 3
    assert len({session.id for session in sessions}) == 3
    assert all(session.retired for session in sessions)
    mark_bad.assert_not_called()


async def test_session_retire_order() -> None:
    """A session error retires the session after the error handler, before the reclaim or failed request handler."""
    queue = await RequestQueue.open()
    sessions = list[Session]()
    observe = Mock()

    async def request_handler(context: BasicCrawlingContext) -> None:
        sessions.append(cast('Session', context.session))
        raise SessionError('blocked')

    async def error_handler(context: BasicCrawlingContext, error: Exception) -> None:
        observe('error_handler', retired=cast('Session', context.session).retired)

    async def failed_request_handler(context: BasicCrawlingContext, error: Exception) -> None:
        observe('failed_request_handler', retired=cast('Session', context.session).retired)

    reclaim_request = queue.reclaim_request

    async def observed_reclaim_request(request: Request, **kwargs: Any) -> ProcessedRequest | None:
        observe('reclaim_request', retired=sessions[-1].retired)
        return await reclaim_request(request, **kwargs)

    crawler = BasicCrawler(request_manager=queue, max_request_retries=1, request_handler=request_handler)
    crawler.error_handler(error_handler)
    crawler.failed_request_handler(failed_request_handler)

    with patch.object(queue, 'reclaim_request', side_effect=observed_reclaim_request):
        await crawler.run(['https://a.placeholder.com'])

    assert observe.call_args_list == [
        call('error_handler', retired=False),
        call('reclaim_request', retired=True),
        call('failed_request_handler', retired=True),
    ]


async def test_session_error_aborts_run() -> None:
    """With `abort_on_error`, a session error aborts the run like any other error."""
    request_handler = AsyncMock(side_effect=SessionError('blocked'))
    crawler = BasicCrawler(
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        abort_on_error=True,
        request_handler=request_handler,
    )

    await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com'])

    request_handler.assert_awaited_once()


async def test_session_error_retry_warning(caplog: pytest.LogCaptureFixture) -> None:
    """The retry warning of a session error says that the session is retired and keeps the error message."""
    request_handler = AsyncMock(side_effect=SessionError('captcha'))
    crawler = BasicCrawler(configure_logging=False, max_request_retries=1, request_handler=request_handler)

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        await crawler.run(['https://a.placeholder.com'])

    messages = [record.getMessage() for record in caplog.records]
    retry_messages = [message for message in messages if message.startswith('Retrying request')]
    assert len(retry_messages) == 1
    assert 'due to: Detected a session error, retiring session... captcha.' in retry_messages[0]


async def test_retry_reclaims_request_to_the_back() -> None:
    """A failed request is reclaimed for a retry at the back of the queue."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue, max_request_retries=1)

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        raise RuntimeError('Arbitrary crash for testing purposes')

    with patch.object(queue, 'reclaim_request', wraps=queue.reclaim_request) as reclaim_mock:
        await crawler.run(['https://a.placeholder.com'])

    reclaim_mock.assert_awaited_once_with(ANY, forefront=False)


async def test_error_handler_crash_reclaims_request() -> None:
    """A request whose error handler raised is reclaimed, and the failing run doesn't process it again."""
    crawler = BasicCrawler(configure_logging=False)
    handler_calls = Mock()

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        handler_calls()
        raise RuntimeError('Arbitrary crash for testing purposes')

    @crawler.error_handler
    async def error_handler(_context: BasicCrawlingContext, _error: Exception) -> None:
        raise RuntimeError('Crash in error handler')

    with pytest.raises(UserDefinedErrorHandlerError):
        await crawler.run(['https://a.placeholder.com'])

    request_manager = await crawler.get_request_manager()
    request = await request_manager.fetch_next_request()
    assert request is not None
    handler_calls.assert_called_once()


async def test_failed_request_copy_reclaims_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fetched request that can't be copied ends the crawl and goes back to the request manager unprocessed."""
    request_handler = AsyncMock()
    crawler = BasicCrawler(configure_logging=False, request_handler=request_handler)
    monkeypatch.setattr(CrawlingRequest, 'from_request', Mock(side_effect=TypeError('Copy failed')))

    with pytest.raises(TypeError, match='Copy failed'):
        async with asyncio.timeout(10):
            await crawler.run(['https://a.placeholder.com'])

    request_handler.assert_not_awaited()
    request_manager = await crawler.get_request_manager()
    assert await request_manager.fetch_next_request() is not None


async def test_failed_mark_ends_crawl() -> None:
    """A mark that fails on both attempts ends the crawl without retrying the request, which goes back to the queue."""
    request_handler = AsyncMock()
    error_handler = AsyncMock()
    crawler = BasicCrawler(configure_logging=False, request_handler=request_handler)
    crawler.error_handler(error_handler)
    request_queue = await crawler.get_request_manager()
    backend = cast('RequestQueue', request_queue)._backend

    async def mark_and_fail(request: Request) -> None:
        request.handled_at = datetime.now(UTC)
        raise RuntimeError('Mark failed')

    with (
        patch.object(backend, 'mark_request_as_handled', side_effect=mark_and_fail) as mark_mock,
        pytest.raises(RuntimeError, match='Mark failed'),
    ):
        async with asyncio.timeout(10):
            await crawler.run(['https://a.placeholder.com'])

    assert mark_mock.await_count == 2
    request_handler.assert_awaited_once()
    error_handler.assert_not_awaited()
    assert await request_queue.fetch_next_request() is not None


async def test_handled_request_skips_reclaim() -> None:
    """A failed request is counted and isn't reclaimed when its failed request handler raises."""
    crawler = BasicCrawler(configure_logging=False, max_request_retries=0)

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        raise RuntimeError('Arbitrary crash for testing purposes')

    @crawler.failed_request_handler
    async def failed_request_handler(_context: BasicCrawlingContext, _error: Exception) -> None:
        raise RuntimeError('Crash in failed request handler')

    request_manager = await crawler.get_request_manager()

    with (
        patch.object(request_manager, 'reclaim_request', wraps=request_manager.reclaim_request) as reclaim_mock,
        pytest.raises(UserDefinedErrorHandlerError),
    ):
        await crawler.run(['https://a.placeholder.com'])

    assert crawler.statistics.state.requests_failed == 1
    reclaim_mock.assert_not_awaited()


@pytest.mark.parametrize(
    'reclaim_error',
    [
        pytest.param(RuntimeError('Reclaim failed'), id='error'),
        pytest.param(asyncio.CancelledError(), id='cancelled-error'),
    ],
)
async def test_failed_reclaim_after_crash_logged(
    caplog: pytest.LogCaptureFixture, reclaim_error: BaseException
) -> None:
    """A reclaim that fails after the processing of a request failed logs a warning."""
    crawler = BasicCrawler(configure_logging=False)

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        raise RuntimeError('Arbitrary crash for testing purposes')

    @crawler.error_handler
    async def error_handler(_context: BasicCrawlingContext, _error: Exception) -> None:
        raise RuntimeError('Crash in error handler')

    request_manager = await crawler.get_request_manager()

    with (
        patch.object(request_manager, 'reclaim_request', side_effect=reclaim_error),
        pytest.raises(UserDefinedErrorHandlerError),
    ):
        await crawler.run(['https://a.placeholder.com'])

    warnings = [
        record
        for record in caplog.records
        if record.levelno == logging.WARNING and 'Failed to reclaim the unfinished request' in record.message
    ]
    assert len(warnings) == 1
    assert warnings[0].exc_info is not None


@pytest.mark.parametrize(
    ('method', 'attempts'),
    [
        pytest.param('fetch_next_request', 1, id='fetch'),
        pytest.param('mark_request_as_handled', 2, id='mark'),
    ],
)
async def test_failed_internal_call_ends_run(method: str, attempts: int) -> None:
    """A failing fetch of a request ends the run after one attempt, and a failing mark of a failed one after two."""
    crawler = BasicCrawler(
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        max_request_retries=0,
        request_handler=AsyncMock(side_effect=RuntimeError('Arbitrary crash for testing purposes')),
    )
    request_manager = await crawler.get_request_manager()

    with (
        patch.object(request_manager, method, side_effect=RuntimeError('Internal call failed')) as call_mock,
        pytest.raises(RuntimeError, match='Internal call failed'),
    ):
        await crawler.run(['https://a.placeholder.com'])

    assert call_mock.await_count == attempts


@pytest.mark.parametrize(
    'bound',
    [
        pytest.param(False, id='session'),
        pytest.param(True, id='bound-session'),
    ],
)
async def test_failed_session_lookup_retried(*, bound: bool) -> None:
    """A failed session lookup retries the request, and the error handler gets no proxy and a raising `send_request`."""
    request_handler = AsyncMock()
    error_handler = AsyncMock()
    lookup_error = RuntimeError('Session lookup failed')
    session_pool = SessionPool(proxy_configuration=ProxyConfiguration(proxy_urls=['http://proxy.placeholder.com:8000']))
    crawler = BasicCrawler(session_pool=session_pool, configure_logging=False, request_handler=request_handler)
    crawler.error_handler(error_handler)

    async with session_pool:
        session = await session_pool.get_session()
        request = Request.from_url('https://a.placeholder.com', session_id=session.id if bound else None)
        lookup = session_pool.get_session

        async def fail_first_lookup(*args: Any) -> Session | None:
            if lookup_mock.await_count == 1:
                raise lookup_error
            return await lookup(*args)

        with patch.object(session_pool, 'get_session', side_effect=fail_first_lookup) as lookup_mock:
            await crawler.run([request])

    request_handler.assert_awaited_once()
    error_handler.assert_awaited_once()
    context, error = error_handler.call_args.args
    assert error is lookup_error
    assert context.session.retired
    assert context.proxy_info is None
    with pytest.raises(RuntimeError, match='`send_request` is unavailable'):
        await context.send_request('https://b.placeholder.com')


async def test_lookup_in_exited_pool_ends_crawl() -> None:
    """A session lookup in a session pool that was exited during the run ends the crawl."""
    session_pool = SessionPool()
    crawler = BasicCrawler(
        session_pool=session_pool,
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
    )

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        await session_pool.__aexit__(None, None, None)

    await session_pool.__aenter__()

    with pytest.raises(RuntimeError, match='is not active'):
        await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com'])


@pytest.mark.parametrize(
    ('storage_getter', 'method'),
    [
        pytest.param(lambda crawler: crawler.get_key_value_store(name='results'), 'set_value', id='kvs'),
        pytest.param(lambda crawler: crawler.get_dataset(), 'push_data', id='dataset'),
    ],
)
async def test_failed_commit_retried(
    monkeypatch: pytest.MonkeyPatch,
    storage_getter: Callable[[BasicCrawler], Awaitable[Dataset | KeyValueStore]],
    method: str,
) -> None:
    """A commit that fails once retries the request without `mark_bad`, and the items are stored once."""
    crawler = BasicCrawler(configure_logging=False)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        kvs = await context.get_key_value_store(name='results')
        await kvs.set_value('key', 'value')
        await context.push_data({'n': 1})
        await context.push_data({'n': 2})

    backend = (await storage_getter(crawler))._backend
    backend_method = getattr(backend, method)

    async def fail_first_call(*args: Any, **kwargs: Any) -> None:
        if method_mock.await_count == 1:
            raise RuntimeError('Storage failed')
        await backend_method(*args, **kwargs)

    method_mock = AsyncMock(side_effect=fail_first_call)
    monkeypatch.setattr(backend, method, method_mock)
    mark_bad_mock = Mock()
    monkeypatch.setattr(Session, 'mark_bad', mark_bad_mock)

    async with asyncio.timeout(10):
        stats = await crawler.run(['https://a.placeholder.com'])

    assert (await crawler.get_data()).items == [{'n': 1}, {'n': 2}]
    kvs = await crawler.get_key_value_store(name='results')
    assert await kvs.get_value('key') == 'value'
    assert stats.retry_histogram == [0, 1]
    mark_bad_mock.assert_not_called()


async def test_failed_commit_fails_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """A commit that fails on every attempt passes the request to the failed request handler with its error."""
    storage_error = RuntimeError('Storage failed')
    request_handler = AsyncMock()
    failed_request_handler = AsyncMock()
    crawler = BasicCrawler(configure_logging=False, max_request_retries=1, request_handler=request_handler)
    crawler.failed_request_handler(failed_request_handler)
    monkeypatch.setattr(crawler, '_commit_request_handler_result', AsyncMock(side_effect=storage_error))

    await crawler.run(['https://a.placeholder.com'])

    assert request_handler.await_count == 2
    failed_request_handler.assert_awaited_once()
    assert failed_request_handler.await_args_list[0].args[1] is storage_error


@pytest.mark.parametrize(
    'applied',
    [
        pytest.param(True, id='applied'),
        pytest.param(False, id='not-applied'),
    ],
)
async def test_failed_mark_gets_second_attempt(caplog: pytest.LogCaptureFixture, *, applied: bool) -> None:
    """A failed mark logs a warning and gets a second attempt, so the request succeeds without running again."""
    request_handler = AsyncMock()
    crawler = BasicCrawler(
        configure_logging=False,
        request_handler=request_handler,
        configuration=Configuration(internal_timeout=timedelta(seconds=1)),
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
    )
    request_queue = await crawler.get_request_manager()
    backend = cast('RequestQueue', request_queue)._backend
    mark = backend.mark_request_as_handled

    async def fail_first_mark(request: Request) -> Any:
        if mark_mock.await_count == 1:
            if not applied:
                raise RuntimeError('Mark failed')
            # The mark takes effect, then the crawler's timeout cuts the call.
            await mark(request)
            await asyncio.sleep(5)
        return await mark(request)

    with patch.object(backend, 'mark_request_as_handled', side_effect=fail_first_mark) as mark_mock:
        stats = await crawler.run(['https://a.placeholder.com'])

    assert mark_mock.await_count == 2
    assert any('trying again' in record.message for record in caplog.records if record.levelno == logging.WARNING)
    request_handler.assert_awaited_once()
    assert stats.requests_succeeded == 1


@pytest.mark.parametrize(
    ('site', 'error_handler_calls', 'failed_request_handler_calls', 'requeued'),
    [
        pytest.param('request-handler', 0, 0, True, id='request-handler'),
        pytest.param('middleware-initialization', 0, 0, True, id='middleware-initialization'),
        pytest.param('middleware-cleanup', 0, 0, True, id='middleware-cleanup'),
        pytest.param('error-handler', 1, 0, True, id='error-handler'),
        pytest.param('failed-request-handler', 1, 1, False, id='failed-request-handler'),
    ],
)
async def test_critical_error_ends_crawl(
    caplog: pytest.LogCaptureFixture,
    site: str,
    error_handler_calls: int,
    failed_request_handler_calls: int,
    *,
    requeued: bool,
) -> None:
    """A `CriticalError` ends the crawl unwrapped, skips the error handlers and requeues an unhandled request."""
    caplog.set_level(logging.INFO)
    critical_error = CriticalError('Out of credits')

    async def step(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        if site == 'middleware-initialization':
            raise critical_error
        yield context
        if site == 'middleware-cleanup':
            raise critical_error

    crawler = BasicCrawler(
        configure_logging=False, max_request_retries=1, _context_pipeline=ContextPipeline().compose(step)
    )
    handler_error: Exception | None = RuntimeError('Arbitrary crash for testing purposes')
    if site == 'request-handler':
        handler_error = critical_error
    elif site == 'middleware-cleanup':
        handler_error = None
    crawler.router.default_handler(AsyncMock(side_effect=handler_error))
    error_handler = AsyncMock(side_effect=critical_error if site == 'error-handler' else None)
    crawler.error_handler(error_handler)
    failed_request_handler = AsyncMock(side_effect=critical_error if site == 'failed-request-handler' else None)
    crawler.failed_request_handler(failed_request_handler)

    with pytest.raises(CriticalError) as exc_info:
        await crawler.run(['https://a.placeholder.com'])

    assert exc_info.value is critical_error
    critical_logs = [record for record in caplog.records if record.getMessage().startswith('A critical error in')]
    assert [record.levelno for record in critical_logs] == [logging.ERROR]
    assert 'unknown state' not in caplog.text
    assert 'Final request statistics' in caplog.text
    # The error tracker doesn't count a `CriticalError`, only the `RuntimeError` that reached the error handlers.
    assert ('Error analysis' in caplog.text) == (error_handler_calls > 0)
    # The error handlers run only for the `RuntimeError` of the request handler.
    assert error_handler.await_count == error_handler_calls
    assert failed_request_handler.await_count == failed_request_handler_calls

    request_manager = await crawler.get_request_manager()
    next_request = await request_manager.fetch_next_request()
    assert (next_request is not None) == requeued


async def test_critical_error_waits_for_requests() -> None:
    """A `CriticalError` lets the requests in progress finish and leaves the unstarted ones in the request manager."""
    critical_url, slow_url, unstarted_url = (f'https://placeholder.com/{i}' for i in range(3))
    crawler = BasicCrawler(
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(min_concurrency=2, desired_concurrency=2, max_concurrency=2),
    )
    slow_request_started = asyncio.Event()
    critical_request_cleaned_up = asyncio.Event()

    async def handler(context: BasicCrawlingContext) -> None:
        if context.request.url == critical_url:
            context.register_deferred_cleanup(AsyncMock(side_effect=critical_request_cleaned_up.set))
            await slow_request_started.wait()
            raise CriticalError('Out of credits')
        slow_request_started.set()
        # The crawler takes no new requests by the time it runs the deferred cleanups of the failed one.
        async with asyncio.timeout(10):
            await critical_request_cleaned_up.wait()
        await context.push_data({'url': context.request.url})

    crawler.router.default_handler(handler)

    with pytest.raises(CriticalError):
        await crawler.run([critical_url, slow_url, unstarted_url])

    data = await crawler.get_data()
    assert data.items == [{'url': slow_url}]
    request_manager = await crawler.get_request_manager()
    pending_urls = set()
    while (request := await request_manager.fetch_next_request()) is not None:
        pending_urls.add(request.url)
    assert pending_urls == {critical_url, unstarted_url}


async def test_critical_error_logged_once(caplog: pytest.LogCaptureFixture) -> None:
    """Concurrent `CriticalError`s log the critical line once."""
    crawler = BasicCrawler(
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(min_concurrency=2, desired_concurrency=2, max_concurrency=2),
    )
    both_handlers_started = asyncio.Barrier(2)

    async def handler(context: BasicCrawlingContext) -> None:
        await both_handlers_started.wait()
        raise CriticalError(f'Out of credits at {context.request.url}')

    crawler.router.default_handler(handler)

    with pytest.raises(CriticalError):
        await crawler.run(['https://placeholder.com/0', 'https://placeholder.com/1'])

    critical_logs = [record for record in caplog.records if record.getMessage().startswith('A critical error in')]
    assert len(critical_logs) == 1


async def test_critical_error_survives_failed_save(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed save of the crawler state is logged, and `run()` still logs the statistics and raises the error."""
    caplog.set_level(logging.INFO)
    critical_error = CriticalError('Out of credits')
    save_error = RuntimeError('Storage failed')
    crawler = BasicCrawler(configure_logging=False)
    crawler.router.default_handler(AsyncMock(side_effect=critical_error))
    monkeypatch.setattr(crawler, '_save_crawler_state', AsyncMock(side_effect=save_error))

    with pytest.raises(CriticalError) as exc_info:
        await crawler.run(['https://a.placeholder.com'])

    assert exc_info.value is critical_error
    [save_record] = [record for record in caplog.records if record.getMessage() == 'Failed to save the crawler state']
    assert save_record.levelno == logging.ERROR
    assert save_record.exc_info
    assert save_record.exc_info[1] is save_error
    assert 'Final request statistics' in caplog.text


async def test_critical_error_keeps_its_context() -> None:
    """A `CriticalError` from the request handler reaches `run()` with its original `__context__`."""
    original_error = ValueError('Invalid API key')
    critical_error = CriticalError('Out of credits')
    critical_error.__context__ = original_error
    crawler = BasicCrawler(configure_logging=False)
    crawler.router.default_handler(AsyncMock(side_effect=critical_error))

    with pytest.raises(CriticalError) as exc_info:
        await crawler.run(['https://a.placeholder.com'])

    assert exc_info.value.__context__ is original_error


async def test_cleanup_error_retries_request() -> None:
    """A cleanup error retries without `mark_bad`, drops the results and passes the basic context to both handlers."""
    cleanup_error = RuntimeError('Crash during middleware finalization')

    async def step(context: BasicCrawlingContext) -> AsyncGenerator[BasicCrawlingContext, None]:
        yield HttpCrawlingContext.from_basic_crawling_context(context, Mock(spec=HttpResponse))
        raise cleanup_error

    async def push_url(context: BasicCrawlingContext) -> None:
        await context.push_data({'url': context.request.url})

    crawler = BasicCrawler(
        configure_logging=False, max_request_retries=1, _context_pipeline=ContextPipeline().compose(step)
    )
    handler_mock = AsyncMock(side_effect=push_url)
    crawler.router.default_handler(handler_mock)
    error_handler_mock = AsyncMock()
    crawler.error_handler(error_handler_mock)
    failed_request_handler_mock = AsyncMock()
    crawler.failed_request_handler(failed_request_handler_mock)

    with patch.object(Session, 'mark_bad') as mark_bad_mock:
        stats = await crawler.run(['https://a.placeholder.com'])

    data = await crawler.get_data()
    assert data.items == []
    assert handler_mock.await_count == 2
    assert stats.requests_failed == 1
    for handler in (error_handler_mock, failed_request_handler_mock):
        handler.assert_awaited_once()
        context, error = handler.await_args_list[0].args
        assert type(context) is BasicCrawlingContext
        assert error is cleanup_error
    mark_bad_mock.assert_not_called()


async def test_commit_timeout_retries_request(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A commit that times out retries the request."""
    crawler = BasicCrawler(
        configuration=Configuration(internal_timeout=timedelta(seconds=1)),
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
    )

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.push_data({'n': 1}, dataset_name='results')

    dataset = await Dataset.open(name='results')
    push_data = dataset._backend.push_data

    async def stall_first_push(*args: Any, **kwargs: Any) -> None:
        if push_data_mock.await_count == 1:
            await asyncio.sleep(5)
        await push_data(*args, **kwargs)

    push_data_mock = AsyncMock(side_effect=stall_first_push)
    monkeypatch.setattr(dataset._backend, 'push_data', push_data_mock)

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        stats = await crawler.run(['https://a.placeholder.com'])

    expected_warning = (
        'Retrying request to https://a.placeholder.com due to: '
        'Committing the request handler result timed out after 1.0 seconds'
    )
    messages = [record.getMessage() for record in caplog.records]
    assert len([message for message in messages if message.startswith(expected_warning)]) == 1
    assert stats.requests_succeeded == 1


@pytest.mark.parametrize(
    ('transactional_storage', 'stored_attempts'),
    [
        pytest.param(True, [1], id='transactional'),
        pytest.param(False, [0, 1], id='transactional-storage-off'),
    ],
)
async def test_failed_request_writes_by_mode(*, transactional_storage: bool, stored_attempts: list[int]) -> None:
    """A failed handler run's storage writes are dropped, also in storages it opens, unless transactions are off."""
    crawler = BasicCrawler(configure_logging=False, max_request_retries=1, transactional_storage=transactional_storage)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        attempt = context.request.retry_count
        dataset = await Dataset.open(name='opened-in-handler')
        await dataset.push_data({'attempt': attempt})
        kvs = await context.get_key_value_store(name='results')
        await kvs.set_value(f'attempt-{attempt}', attempt)
        if attempt == 0:
            raise RuntimeError('Handler failed')

    stats = await crawler.run(['https://a.placeholder.com'])

    assert stats.requests_succeeded == 1
    dataset = await Dataset.open(name='opened-in-handler')
    data = await dataset.get_data()
    assert data.items == [{'attempt': attempt} for attempt in stored_attempts]
    kvs = await KeyValueStore.open(name='results')
    for attempt in (0, 1):
        expected_value = attempt if attempt in stored_attempts else None
        assert await kvs.get_value(f'attempt-{attempt}') == expected_value


@pytest.mark.parametrize(
    ('policy', 'expected_urls'),
    [
        pytest.param(
            StorageWritePolicy(),
            [
                'https://a.placeholder.com',
                'https://b.placeholder.com',
                'https://c.placeholder.com',
                'https://d.placeholder.com',
            ],
            id='default',
        ),
        pytest.param(
            StorageWritePolicy(request_queue='write_through'),
            [
                'https://a.placeholder.com',
                'https://b.placeholder.com',
                'https://c.placeholder.com',
                'https://d.placeholder.com',
            ],
            id='write-through',
        ),
        pytest.param(
            StorageWritePolicy(request_queue='deferred'),
            ['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com'],
            id='deferred',
        ),
    ],
)
async def test_failed_request_adds_by_rq_policy(policy: StorageWritePolicy, expected_urls: list[str]) -> None:
    """A failed handler run's requests stay in the RQ when written through, and aren't added when deferred."""
    crawler = BasicCrawler(configure_logging=False, max_request_retries=0, transactional_storage=policy)
    added_urls = {
        'https://a.placeholder.com': 'https://c.placeholder.com',
        'https://b.placeholder.com': 'https://d.placeholder.com',
    }
    handle = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        handle(context.request.url)
        added_url = added_urls.get(context.request.url)
        if added_url is not None:
            await context.add_requests([added_url])
        if context.request.url == 'https://b.placeholder.com':
            raise RuntimeError('Handler failed')

    await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com'])

    handled_urls = sorted(handle_call.args[0] for handle_call in handle.call_args_list)
    assert handled_urls == expected_urls


def test_rejects_invalid_transactional_storage() -> None:
    """A `transactional_storage` that's neither a bool nor a `StorageWritePolicy` is rejected."""
    with pytest.raises(TypeError, match=re.escape('must be a bool or a `StorageWritePolicy`, got dict')):
        BasicCrawler(transactional_storage={'request_queue': 'deferred'})  # ty: ignore[invalid-argument-type]


async def test_after_storage_commit_sees_writes() -> None:
    """A callback runs after the writes are stored and before mark-as-handled, and its own writes are stored at once."""
    crawler = BasicCrawler(configure_logging=False)
    observe = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        dataset = await Dataset.open(name='results')
        await dataset.push_data({'n': 1})

        async def callback(error: Exception | None) -> None:
            await dataset.push_data({'n': 2})
            stored = await dataset.get_data()
            request_manager = await crawler.get_request_manager()
            handled_count = await request_manager.get_handled_count()
            observe(error, stored.items, handled_count)

        context.after_storage_commit(callback)

    await crawler.run(['https://a.placeholder.com'])

    observe.assert_called_once_with(None, [{'n': 1}, {'n': 2}], 0)


async def test_after_storage_commit_error_no_retry() -> None:
    """A callback that raises after the writes are stored fails the request without a retry, and the writes stay."""
    failed_request_handler = AsyncMock()
    crawler = BasicCrawler(configure_logging=False, max_request_retries=2)
    crawler.failed_request_handler(failed_request_handler)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.push_data({'n': 1})
        context.after_storage_commit(Mock(side_effect=RuntimeError('Callback failed')))

    stats = await crawler.run(['https://a.placeholder.com'])

    assert stats.retry_histogram == [1]
    assert (await crawler.get_data()).items == [{'n': 1}]
    assert isinstance(failed_request_handler.call_args.args[1], AfterCommitError)


@pytest.mark.parametrize(
    ('fail_first_push', 'expected_callback_calls', 'expected_state', 'expected_failed'),
    [
        pytest.param(False, 1, RequestState.ERROR, 1, id='writes-stored'),
        pytest.param(True, 2, RequestState.DONE, 0, id='writes-failed'),
    ],
)
async def test_after_storage_commit_critical_error_rerun(
    monkeypatch: pytest.MonkeyPatch,
    *,
    fail_first_push: bool,
    expected_callback_calls: int,
    expected_state: RequestState,
    expected_failed: int,
) -> None:
    """A callback's `CriticalError` fails a request with stored writes and reruns one whose writes failed."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(configure_logging=False, request_manager=queue)
    request = Request.from_url('https://a.placeholder.com')
    dataset = await Dataset.open(name='results')
    push_data = dataset._backend.push_data

    async def fail_first(*args: Any, **kwargs: Any) -> None:
        if fail_first_push and push_data_mock.await_count == 1:
            raise RuntimeError('Storage unavailable')
        await push_data(*args, **kwargs)

    push_data_mock = AsyncMock(side_effect=fail_first)
    monkeypatch.setattr(dataset._backend, 'push_data', push_data_mock)
    callback = Mock(side_effect=[CriticalError('Quota exceeded'), None])

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.push_data({'n': 1}, dataset_name='results')
        context.after_storage_commit(callback)

    with pytest.raises(CriticalError, match=r'Quota exceeded'):
        await crawler.run([request])
    await crawler.run()

    assert callback.call_count == expected_callback_calls
    assert (await dataset.get_data()).items == [{'n': 1}]
    assert crawler.statistics.state.requests_failed == expected_failed
    stored_request = await queue.get_request(request.unique_key)
    assert stored_request is not None
    assert CrawlingRequest.from_request(stored_request).state == expected_state


async def test_after_storage_commit_skipped_on_error() -> None:
    """A callback registered by a handler run that fails isn't called, also not after a successful retry."""
    crawler = BasicCrawler(configure_logging=False, max_request_retries=1)
    callback = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        context.after_storage_commit(partial(callback, context.request.retry_count))
        if context.request.retry_count == 0:
            raise RuntimeError('Handler failed')

    await crawler.run(['https://a.placeholder.com'])

    callback.assert_called_once_with(1, None)


@pytest.mark.parametrize(
    ('transactional_storage', 'storage_access'),
    [
        pytest.param(True, direct_storage_access, id='direct-storage-access'),
        pytest.param(False, nullcontext, id='transactional-storage-off'),
    ],
)
async def test_after_storage_commit_needs_transaction(
    *, transactional_storage: bool, storage_access: Callable[[], AbstractContextManager[None]]
) -> None:
    """`after_storage_commit` raises outside of a storage transaction."""
    failed_request_handler = AsyncMock()
    crawler = BasicCrawler(configure_logging=False, max_request_retries=0, transactional_storage=transactional_storage)
    crawler.failed_request_handler(failed_request_handler)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        with storage_access():
            context.after_storage_commit(Mock())

    await crawler.run(['https://a.placeholder.com'])

    error = failed_request_handler.call_args.args[1]
    assert isinstance(error, RuntimeError)
    assert str(error) == (
        '`after_storage_commit()` needs an active storage transaction, such as in a request handler. With '
        '`transactional_storage=False`, the crawler writes to the storages right away, so a write that fails raises '
        'where it is made.'
    )


async def test_context_add_requests_without_pause(monkeypatch: pytest.MonkeyPatch) -> None:
    """`context.add_requests` adds its batches without a pause between them."""
    crawler = BasicCrawler()
    request_manager = await crawler.get_request_manager()
    add_requests = AsyncMock(wraps=request_manager.add_requests)
    monkeypatch.setattr(request_manager, 'add_requests', add_requests)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.add_requests(['https://b.placeholder.com'])

    await crawler.run(['https://a.placeholder.com'])

    assert add_requests.await_args is not None
    added_urls = [request.url for request in add_requests.await_args.args[0]]
    assert added_urls == ['https://b.placeholder.com']
    assert add_requests.await_args.kwargs['wait_time_between_batches'] == timedelta(0)


async def test_add_requests_failed_batch_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    """`context.add_requests` waits for every batch, so a batch that fails retries the request."""
    crawler = BasicCrawler(configure_logging=False)
    urls = [f'https://placeholder.com/{i}' for i in range(1001)]

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.add_requests(urls, rq_name='links')

    links = await RequestQueue.open(name='links')
    add_batch_of_requests = links._backend.add_batch_of_requests

    async def fail_second_batch(*args: Any, **kwargs: Any) -> Any:
        if add_batch_mock.await_count == 2:
            raise RuntimeError('Batch failed')
        return await add_batch_of_requests(*args, **kwargs)

    add_batch_mock = AsyncMock(side_effect=fail_second_batch)
    monkeypatch.setattr(links._backend, 'add_batch_of_requests', add_batch_mock)

    stats = await crawler.run(['https://a.placeholder.com'])

    assert stats.retry_histogram == [0, 1]
    assert await links.get_total_count() == len(urls)


@pytest.mark.parametrize(
    ('error', 'session_retired'),
    [
        pytest.param(RuntimeError('Arbitrary crash for testing purposes'), False, id='error'),
        pytest.param(SessionError('blocked'), True, id='session-error'),
    ],
)
async def test_failure_timeout_retries_request(
    caplog: pytest.LogCaptureFixture, error: Exception, *, session_retired: bool
) -> None:
    """A request whose failure handling times out is retried and counted, and a session error retires its session."""
    crawler = BasicCrawler(
        configuration=Configuration(internal_timeout=timedelta(seconds=1)),
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        max_request_retries=2,
    )
    sessions = list[Session]()
    observe = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        sessions.append(cast('Session', context.session))
        raise error

    @crawler.error_handler
    async def error_handler(context: BasicCrawlingContext, _error: Exception) -> None:
        observe(retry_count=context.request.retry_count, retired=sessions[0].retired)
        if context.request.retry_count == 0:
            await asyncio.Event().wait()

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        async with asyncio.timeout(10):
            await crawler.run(['https://a.placeholder.com'])

    messages = [record.getMessage() for record in caplog.records]
    expected_warning = (
        'Retrying request to https://a.placeholder.com due to: Handling request failure timed out after 1.0 seconds'
    )
    assert messages.count(expected_warning) == 1
    assert observe.call_args_list == [call(retry_count=0, retired=False), call(retry_count=1, retired=session_retired)]


async def test_failure_timeout_counts_one_retry() -> None:
    """A timeout after the retry was counted retries the request without counting it again."""
    crawler = BasicCrawler(
        configuration=Configuration(internal_timeout=timedelta(seconds=1)),
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        max_request_retries=1,
        request_handler=AsyncMock(side_effect=RuntimeError('Arbitrary crash for testing purposes')),
    )
    failed_request_handler = AsyncMock()
    crawler.failed_request_handler(failed_request_handler)
    request_manager = await crawler.get_request_manager()
    reclaim_request = request_manager.reclaim_request

    async def reclaim_after_first_hang(request: Request, **kwargs: Any) -> ProcessedRequest | None:
        if reclaim_mock.await_count == 1:
            await asyncio.Event().wait()
        return await reclaim_request(request, **kwargs)

    with patch.object(request_manager, 'reclaim_request', side_effect=reclaim_after_first_hang) as reclaim_mock:
        async with asyncio.timeout(10):
            await crawler.run(['https://a.placeholder.com'])

    context = failed_request_handler.call_args.args[0]
    assert context.request.retry_count == 1


async def test_failure_timeout_skips_limit() -> None:
    """A `RetryRequestError` whose failure handling times out is retried even with no retries left."""
    crawler = BasicCrawler(
        configuration=Configuration(internal_timeout=timedelta(seconds=1)),
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        max_request_retries=0,
    )
    handler_mock = AsyncMock(side_effect=[RetryRequestError(), None])
    crawler.router.default_handler(handler_mock)

    @crawler.error_handler
    async def error_handler(_context: BasicCrawlingContext, _error: Exception) -> None:
        await asyncio.Event().wait()

    async with asyncio.timeout(10):
        await crawler.run(['https://a.placeholder.com'])

    assert handler_mock.await_count == 2


async def test_failure_timeout_reclaim_fails() -> None:
    """A reclaim that fails after a timed-out failure handling ends the crawl."""
    crawler = BasicCrawler(
        configuration=Configuration(internal_timeout=timedelta(seconds=1)),
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        max_request_retries=1,
        request_handler=AsyncMock(side_effect=RuntimeError('Arbitrary crash for testing purposes')),
    )

    @crawler.error_handler
    async def error_handler(_context: BasicCrawlingContext, _error: Exception) -> None:
        await asyncio.Event().wait()

    request_manager = await crawler.get_request_manager()

    with (
        patch.object(request_manager, 'reclaim_request', side_effect=RuntimeError('Reclaim failed')),
        pytest.raises(RuntimeError, match='Reclaim failed'),
    ):
        async with asyncio.timeout(10):
            await crawler.run(['https://a.placeholder.com'])


@pytest.mark.parametrize(
    ('max_request_retries', 'mark_sets_handled_at'),
    [
        pytest.param(0, False, id='no-retries-left'),
        pytest.param(0, True, id='mark-sets-handled-at'),
        pytest.param(1, False, id='no-retry-set'),
    ],
)
async def test_final_failure_timeout_ends_crawl(max_request_retries: int, *, mark_sets_handled_at: bool) -> None:
    """A failure handling that times out for a request that can't be retried ends the crawl without another attempt."""
    request_handler = AsyncMock(side_effect=RuntimeError('Arbitrary crash for testing purposes'))
    crawler = BasicCrawler(
        configuration=Configuration(internal_timeout=timedelta(seconds=1)),
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        max_request_retries=max_request_retries,
        request_handler=request_handler,
    )

    @crawler.error_handler
    async def error_handler(context: BasicCrawlingContext, _error: Exception) -> None:
        context.request.no_retry = True

    request_manager = await crawler.get_request_manager()

    async def hanging_mark(request: Request) -> None:
        if mark_sets_handled_at:
            request.handled_at = datetime.now(UTC)
        await asyncio.Event().wait()

    with (
        patch.object(request_manager, 'mark_request_as_handled', side_effect=hanging_mark),
        pytest.raises(TimeoutError, match='Handling request failure timed out'),
    ):
        async with asyncio.timeout(10):
            await crawler.run(['https://a.placeholder.com'])

    assert request_handler.await_count == 1


async def test_failed_handler_timeout_warns(caplog: pytest.LogCaptureFixture) -> None:
    """A failed request handler that times out logs a warning, the request stays failed, and the crawl goes on."""
    crawler = BasicCrawler(
        configuration=Configuration(internal_timeout=timedelta(seconds=1)),
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        max_request_retries=0,
        request_handler=AsyncMock(side_effect=RuntimeError('Arbitrary crash for testing purposes')),
    )

    @crawler.failed_request_handler
    async def failed_request_handler(_context: BasicCrawlingContext, _error: Exception) -> None:
        await asyncio.Event().wait()

    request_manager = await crawler.get_request_manager()

    with (
        patch.object(request_manager, 'reclaim_request', wraps=request_manager.reclaim_request) as reclaim_mock,
        caplog.at_level(logging.WARNING, logger='crawlee'),
    ):
        stats = await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com'])

    messages = [record.getMessage() for record in caplog.records]
    expected_warning = (
        'The failed request handler of https://a.placeholder.com was cancelled: '
        'Handling request failure timed out after 1.0 seconds'
    )
    assert messages.count(expected_warning) == 1
    assert stats.requests_failed == 2
    reclaim_mock.assert_not_awaited()


async def test_handler_cancelled_error_fails_request() -> None:
    """A `CancelledError` that the request handler raises itself is retried and then fails the request."""
    crawler = BasicCrawler(configure_logging=False, max_request_retries=1)
    handler_calls = Mock()
    failed_errors = list[Exception]()

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        handler_calls()
        raise asyncio.CancelledError

    @crawler.failed_request_handler
    async def failed_request_handler(_context: BasicCrawlingContext, error: Exception) -> None:
        failed_errors.append(error)

    await crawler.run(['https://a.placeholder.com'])

    assert handler_calls.call_count == 2
    assert len(failed_errors) == 1
    assert isinstance(failed_errors[0].__cause__, asyncio.CancelledError)


@pytest.mark.parametrize(
    ('callback', 'max_request_retries', 'allowed_by_robots'),
    [
        pytest.param('error_handler', 1, True, id='error-handler'),
        pytest.param('failed_request_handler', 0, True, id='failed-request-handler'),
        pytest.param('on_skipped_request', 0, False, id='skipped-request-callback'),
    ],
)
async def test_callback_cancelled_error_ends_crawl(
    callback: str, max_request_retries: int, *, allowed_by_robots: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A `CancelledError` that an error handler or the skipped request callback raises itself ends `run()` like
    their other errors.
    """
    crawler = BasicCrawler(configure_logging=False, max_request_retries=max_request_retries)
    crawler.router.default_handler(AsyncMock(side_effect=RuntimeError('Arbitrary crash for testing purposes')))
    register_callback = getattr(crawler, callback)
    register_callback(AsyncMock(side_effect=asyncio.CancelledError))
    # Added before the robots.txt check is patched, so that the request is skipped while it's processed.
    await crawler.add_requests(['https://a.placeholder.com'])
    monkeypatch.setattr(crawler, '_is_allowed_based_on_robots_txt_file', AsyncMock(return_value=allowed_by_robots))

    with pytest.raises(UserDefinedErrorHandlerError) as exc_info:
        await crawler.run()

    assert isinstance(exc_info.value.__cause__, RuntimeError)
    assert isinstance(exc_info.value.__cause__.__cause__, asyncio.CancelledError)


async def test_cleanup_cancelled_error_logged(caplog: pytest.LogCaptureFixture) -> None:
    """A `CancelledError` that a deferred cleanup raises itself is logged, and the remaining cleanups still run."""
    crawler = BasicCrawler(configure_logging=False)
    later_cleanup = AsyncMock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        context.register_deferred_cleanup(AsyncMock(side_effect=asyncio.CancelledError))
        context.register_deferred_cleanup(later_cleanup)

    await crawler.run(['https://a.placeholder.com'])

    later_cleanup.assert_awaited_once()
    cleanup_errors = [record for record in caplog.records if record.getMessage() == 'Error in deferred cleanup']
    assert [record.levelno for record in cleanup_errors] == [logging.ERROR]


async def test_failed_run_fetches_no_request() -> None:
    """A task that the pool starts after the run has failed doesn't fetch a request."""
    crawler = BasicCrawler(configure_logging=False)
    request_handler = AsyncMock()
    crawler.router.default_handler(request_handler)
    original_is_task_ready = cast('Any', crawler)._BasicCrawler__is_task_ready_function

    async def fail_run_after_ready_check() -> bool:
        is_ready = await original_is_task_ready()
        # The run fails between the readiness check and the start of the task that the pool books for it.
        if is_ready:
            cast('Any', crawler)._run.fail()
        return is_ready

    with patch.object(crawler, '_BasicCrawler__is_task_ready_function', side_effect=fail_run_after_ready_check):
        await crawler.run(['https://a.placeholder.com'])

    request_handler.assert_not_awaited()
    request_manager = await crawler.get_request_manager()
    assert await request_manager.fetch_next_request() is not None


async def test_cancelled_task_keeps_run_going() -> None:
    """A request whose task was cancelled while the run goes on is reclaimed and handled in the same run."""
    crawler = BasicCrawler(configure_logging=False)
    handler_calls = Mock()

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        handler_calls()
        if handler_calls.call_count == 1:
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)

    stats = await crawler.run(['https://a.placeholder.com'])

    assert stats.requests_succeeded == 1


@pytest.mark.parametrize(
    ('max_request_retries', 'crashing_hook'),
    [
        pytest.param(1, 'error_handler', id='unhandled-request'),
        pytest.param(0, 'failed_request_handler', id='handled-request'),
    ],
)
async def test_failed_run_starts_no_new_request(max_request_retries: int, crashing_hook: str) -> None:
    """An error that ends the run starts no new request while the deferred cleanup of the failed one still runs."""
    crawler = BasicCrawler(
        configure_logging=False,
        max_request_retries=max_request_retries,
        concurrency_settings=ConcurrencySettings(desired_concurrency=2, max_concurrency=2),
    )
    started_urls = list[str]()

    async def close_page() -> None:
        await asyncio.sleep(0.5)

    cleanup = AsyncMock(side_effect=close_page)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        started_urls.append(context.request.url)
        if context.request.url == 'https://a.placeholder.com':
            context.register_deferred_cleanup(cleanup)
            raise RuntimeError('Arbitrary crash for testing purposes')

    async def crash(_context: BasicCrawlingContext, _error: Exception) -> None:
        raise RuntimeError('Crash in a user-defined handler')

    getattr(crawler, crashing_hook)(crash)

    with pytest.raises(UserDefinedErrorHandlerError):
        await crawler.run([f'https://{name}.placeholder.com' for name in 'abcdef'])

    cleanup.assert_awaited_once()
    assert set(started_urls) <= {'https://a.placeholder.com', 'https://b.placeholder.com'}


async def test_failed_run_rechecks_readiness() -> None:
    """A run that fails while the request manager is asked for a ready request starts no new request."""
    crawler = BasicCrawler(
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=2, max_concurrency=2),
    )
    handler_calls = Mock()
    cleanup_done = asyncio.Event()

    async def set_cleanup_done() -> None:
        cleanup_done.set()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        handler_calls()
        context.register_deferred_cleanup(set_cleanup_done)
        raise RuntimeError('Arbitrary crash for testing purposes')

    @crawler.error_handler
    async def error_handler(_context: BasicCrawlingContext, _error: Exception) -> None:
        raise RuntimeError('Crash in error handler')

    request_manager = await crawler.get_request_manager()
    check_readiness = request_manager.check_readiness
    readiness_calls = Mock()

    async def gated_check_readiness() -> RequestSourceStatus:
        readiness_calls()
        # The first check lets the first request start, the next one returns once that request has failed the run.
        if readiness_calls.call_count > 1:
            await cleanup_done.wait()
        return await check_readiness()

    with (
        patch.object(request_manager, 'check_readiness', side_effect=gated_check_readiness),
        pytest.raises(UserDefinedErrorHandlerError),
    ):
        async with asyncio.timeout(10):
            await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com'])

    handler_calls.assert_called_once()


@pytest.mark.parametrize(
    'handler',
    [
        pytest.param('failed_request_handler', id='failed-request-handler'),
        pytest.param('error_handler', id='error-handler'),
    ],
)
async def test_handlers_use_context_helpers(tmp_path: Path, handler: str) -> None:
    """Test that context helpers used in `failed_request_handler` and in `error_handler` have effect."""
    # Prepare crawler
    storage_backend = FileSystemStorageBackend()
    crawler = BasicCrawler(
        max_request_retries=1, storage_backend=storage_backend, configuration=Configuration(storage_dir=str(tmp_path))
    )
    # Test data
    rq_alias = 'other'
    test_data = {'some': 'data'}
    test_key = 'key'
    test_value = 'value'
    test_request = Request.from_url('https://d.placeholder.com')

    # Request handler with injected error
    @crawler.router.default_handler
    async def request_handler(context: BasicCrawlingContext) -> None:
        raise RuntimeError('Arbitrary crash for testing purposes')

    # Apply one of the handlers
    @getattr(crawler, handler)
    async def handler_implementation(context: BasicCrawlingContext, error: Exception) -> None:
        await context.push_data(test_data)
        await context.add_requests(requests=[test_request], rq_alias=rq_alias)
        kvs = await context.get_key_value_store()
        await kvs.set_value(test_key, test_value)

    await crawler.run(['https://b.placeholder.com'])

    # Verify that the context helpers used in handlers had effect on used storages
    dataset = await Dataset.open(storage_backend=storage_backend)
    kvs = await KeyValueStore.open(storage_backend=storage_backend)
    rq = await RequestQueue.open(alias=rq_alias, storage_backend=storage_backend)

    assert test_value == await kvs.get_value(test_key)
    assert [test_data] == (await dataset.get_data()).items
    fetched_request = await rq.fetch_next_request()
    assert fetched_request is not None
    assert fetched_request.unique_key == test_request.unique_key


async def test_error_while_handling_failed_request_ends_crawl(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """An error from the RQ while a failed request is retried ends the crawl, is logged, and reaches the caller."""
    queue = await RequestQueue.open()
    monkeypatch.setattr(queue, 'reclaim_request', AsyncMock(side_effect=RuntimeError('Storage unavailable')))
    crawler = BasicCrawler(request_manager=queue, configure_logging=False)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        raise ValueError('Arbitrary crash for testing purposes')

    with caplog.at_level(logging.ERROR, logger='crawlee'), pytest.raises(RuntimeError, match='Storage unavailable'):
        # If the error does not end the crawl, the request is never handled and `run` does not return.
        await asyncio.wait_for(crawler.run(['https://a.placeholder.com']), timeout=30)

    assert 'An exception occurred during handling of failed request' in caplog.text


async def test_send_request_forwards_arguments_to_http_client() -> None:
    """Test that `context.send_request` passes all its arguments to the HTTP client."""
    http_client = AsyncMock(spec=IHttpClient, active=True)
    response = Mock(spec=HttpResponse)
    http_client.send_request.return_value = response
    crawler = BasicCrawler(http_client=http_client, max_requests_per_crawl=1)
    timeout = timedelta(seconds=12)
    cookies = SessionCookies({'name': 'value'})
    result = None
    session = None

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        nonlocal result, session
        session = context.session
        result = await context.send_request(
            'https://example.com',
            method='POST',
            payload=b'Hello, world!',
            headers={'Content-Type': 'text/plain'},
            cookies=cookies,
            timeout=timeout,
            ignore_tls_errors=True,
        )

    await crawler.run(['https://a.placeholder.com'])

    assert result is response
    assert session is not None
    http_client.send_request.assert_awaited_once_with(
        url='https://example.com',
        method='POST',
        payload=b'Hello, world!',
        headers={'Content-Type': 'text/plain'},
        session=session,
        cookies=cookies,
        proxy_info=None,
        timeout=timeout,
        ignore_tls_errors=True,
    )


async def test_send_request_default_timeout() -> None:
    """Test that `context.send_request` without a `timeout` leaves the timeout to the default of the HTTP client."""
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.return_value = Mock(spec=HttpResponse)
    crawler = BasicCrawler(http_client=http_client, max_requests_per_crawl=1)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.send_request('https://example.com')

    await crawler.run(['https://a.placeholder.com'])

    assert http_client.send_request.call_args.kwargs['timeout'] == 'default'


@pytest.mark.parametrize(
    'handler_fails',
    [
        pytest.param(False, id='handled'),
        pytest.param(True, id='failed'),
    ],
)
async def test_send_request_response_closed_after_request(*, handler_fails: bool) -> None:
    """Test that a response of `context.send_request` stays open in the handler and is closed after the request."""
    http_client = AsyncMock(spec=IHttpClient, active=True)
    response = Mock(spec=HttpResponse)
    http_client.send_request.return_value = response
    crawler = BasicCrawler(http_client=http_client, max_request_retries=0, max_requests_per_crawl=1)
    handler_call = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.send_request('https://example.com')
        handler_call(closed=response.aclose.called)
        if handler_fails:
            raise RuntimeError('Arbitrary crash for testing purposes')

    await crawler.run(['https://a.placeholder.com'])

    handler_call.assert_called_once_with(closed=False)
    response.aclose.assert_awaited_once()


@dataclass
class AddRequestsTestInput:
    start_url: str
    loaded_url: str
    requests: Sequence[str | Request]
    expected_urls: Sequence[str]
    kwargs: EnqueueLinksKwargs


STRATEGY_TEST_URLS = (
    'https://someplace.com/',
    'http://someplace.com/index.html',
    'https://blog.someplace.com/index.html',
    'https://redirect.someplace.com',
    'https://other.place.com/index.html',
    'https://someplace.jp/',
)


INCLUDE_TEST_URLS = (
    'https://someplace.com/',
    'https://someplace.com/blog/category/cats',
    'https://someplace.com/blog/category/boots',
    'https://someplace.com/blog/archive/index.html',
    'https://someplace.com/blog/archive/cats',
)


@pytest.mark.parametrize(
    'test_input',
    argvalues=[
        # Basic use case
        pytest.param(
            AddRequestsTestInput(
                start_url='https://a.placeholder.com',
                loaded_url='https://a.placeholder.com',
                requests=[
                    'https://a.placeholder.com',
                    Request.from_url('https://b.placeholder.com'),
                    'https://c.placeholder.com',
                ],
                kwargs={},
                expected_urls=['https://b.placeholder.com', 'https://c.placeholder.com'],
            ),
            id='basic',
        ),
        # Enqueue strategy
        pytest.param(
            AddRequestsTestInput(
                start_url=STRATEGY_TEST_URLS[0],
                loaded_url=STRATEGY_TEST_URLS[0],
                requests=STRATEGY_TEST_URLS,
                kwargs=EnqueueLinksKwargs(),
                expected_urls=STRATEGY_TEST_URLS[1:],
            ),
            id='enqueue-strategy-default',
        ),
        pytest.param(
            AddRequestsTestInput(
                start_url=STRATEGY_TEST_URLS[0],
                loaded_url=STRATEGY_TEST_URLS[0],
                requests=STRATEGY_TEST_URLS,
                kwargs=EnqueueLinksKwargs(strategy='all'),
                expected_urls=STRATEGY_TEST_URLS[1:],
            ),
            id='enqueue-strategy-all',
        ),
        pytest.param(
            AddRequestsTestInput(
                start_url=STRATEGY_TEST_URLS[0],
                loaded_url=STRATEGY_TEST_URLS[0],
                requests=STRATEGY_TEST_URLS,
                kwargs=EnqueueLinksKwargs(strategy='same-domain'),
                expected_urls=STRATEGY_TEST_URLS[1:4],
            ),
            id='enqueue-strategy-same-domain',
        ),
        pytest.param(
            AddRequestsTestInput(
                start_url=STRATEGY_TEST_URLS[0],
                loaded_url=STRATEGY_TEST_URLS[0],
                requests=STRATEGY_TEST_URLS,
                kwargs=EnqueueLinksKwargs(strategy='same-hostname'),
                expected_urls=[STRATEGY_TEST_URLS[1]],
            ),
            id='enqueue-strategy-same-hostname',
        ),
        pytest.param(
            AddRequestsTestInput(
                start_url=STRATEGY_TEST_URLS[0],
                loaded_url=STRATEGY_TEST_URLS[0],
                requests=STRATEGY_TEST_URLS,
                kwargs=EnqueueLinksKwargs(strategy='same-origin'),
                expected_urls=[],
            ),
            id='enqueue-strategy-same-origin',
        ),
        # Enqueue strategy with redirect
        pytest.param(
            AddRequestsTestInput(
                start_url=STRATEGY_TEST_URLS[3],
                loaded_url=STRATEGY_TEST_URLS[0],
                requests=STRATEGY_TEST_URLS,
                kwargs=EnqueueLinksKwargs(),
                expected_urls=STRATEGY_TEST_URLS[:3] + STRATEGY_TEST_URLS[4:],
            ),
            id='redirect-enqueue-strategy-default',
        ),
        pytest.param(
            AddRequestsTestInput(
                start_url=STRATEGY_TEST_URLS[3],
                loaded_url=STRATEGY_TEST_URLS[0],
                requests=STRATEGY_TEST_URLS,
                kwargs=EnqueueLinksKwargs(strategy='all'),
                expected_urls=STRATEGY_TEST_URLS[:3] + STRATEGY_TEST_URLS[4:],
            ),
            id='redirect-enqueue-strategy-all',
        ),
        pytest.param(
            AddRequestsTestInput(
                start_url=STRATEGY_TEST_URLS[3],
                loaded_url=STRATEGY_TEST_URLS[0],
                requests=STRATEGY_TEST_URLS,
                kwargs=EnqueueLinksKwargs(strategy='same-domain'),
                expected_urls=STRATEGY_TEST_URLS[:3],
            ),
            id='redirect-enqueue-strategy-same-domain',
        ),
        pytest.param(
            AddRequestsTestInput(
                start_url=STRATEGY_TEST_URLS[3],
                loaded_url=STRATEGY_TEST_URLS[0],
                requests=STRATEGY_TEST_URLS,
                kwargs=EnqueueLinksKwargs(strategy='same-hostname'),
                expected_urls=[],
            ),
            id='redirect-enqueue-strategy-same-hostname',
        ),
        pytest.param(
            AddRequestsTestInput(
                start_url=STRATEGY_TEST_URLS[3],
                loaded_url=STRATEGY_TEST_URLS[0],
                requests=STRATEGY_TEST_URLS,
                kwargs=EnqueueLinksKwargs(strategy='same-origin'),
                expected_urls=[],
            ),
            id='redirect-enqueue-strategy-same-origin',
        ),
        # Include/exclude
        pytest.param(
            AddRequestsTestInput(
                start_url=INCLUDE_TEST_URLS[0],
                loaded_url=INCLUDE_TEST_URLS[0],
                requests=INCLUDE_TEST_URLS,
                kwargs=EnqueueLinksKwargs(include=[Glob('https://someplace.com/**/cats')]),
                expected_urls=[INCLUDE_TEST_URLS[1], INCLUDE_TEST_URLS[4]],
            ),
            id='include-exclude-1',
        ),
        pytest.param(
            AddRequestsTestInput(
                start_url=INCLUDE_TEST_URLS[0],
                loaded_url=INCLUDE_TEST_URLS[0],
                requests=INCLUDE_TEST_URLS,
                kwargs=EnqueueLinksKwargs(exclude=[Glob('https://someplace.com/**/cats')]),
                expected_urls=[INCLUDE_TEST_URLS[2], INCLUDE_TEST_URLS[3]],
            ),
            id='include-exclude-2',
        ),
        pytest.param(
            AddRequestsTestInput(
                start_url=INCLUDE_TEST_URLS[0],
                loaded_url=INCLUDE_TEST_URLS[0],
                requests=INCLUDE_TEST_URLS,
                kwargs=EnqueueLinksKwargs(
                    include=[Glob('https://someplace.com/**/cats')], exclude=[Glob('https://**/archive/**')]
                ),
                expected_urls=[INCLUDE_TEST_URLS[1]],
            ),
            id='include-exclude-3',
        ),
        pytest.param(
            AddRequestsTestInput(
                start_url=INCLUDE_TEST_URLS[0],
                loaded_url=INCLUDE_TEST_URLS[0],
                requests=INCLUDE_TEST_URLS,
                kwargs=EnqueueLinksKwargs(include=[re.compile(r'/cats$')], exclude=[re.compile(r'/archive/')]),
                expected_urls=[INCLUDE_TEST_URLS[1]],
            ),
            id='include-exclude-regex-matches-anywhere',
        ),
        pytest.param(
            AddRequestsTestInput(
                start_url=INCLUDE_TEST_URLS[0],
                loaded_url=INCLUDE_TEST_URLS[0],
                requests=INCLUDE_TEST_URLS,
                kwargs=EnqueueLinksKwargs(include=[Glob('https://SomePlace.com/**/CATS')]),
                expected_urls=[INCLUDE_TEST_URLS[1], INCLUDE_TEST_URLS[4]],
            ),
            id='include-glob-case-insensitive',
        ),
        pytest.param(
            AddRequestsTestInput(
                start_url=INCLUDE_TEST_URLS[0],
                loaded_url=INCLUDE_TEST_URLS[0],
                requests=INCLUDE_TEST_URLS[1:],
                kwargs=EnqueueLinksKwargs(exclude=[Glob('https://**/category/**')], limit=1),
                expected_urls=[INCLUDE_TEST_URLS[3]],
            ),
            id='limit-counts-requests-passing-filters',
        ),
    ],
)
async def test_enqueue_strategy(test_input: AddRequestsTestInput) -> None:
    visit = Mock()

    crawler = BasicCrawler()

    @crawler.router.handler('start')
    async def start_handler(context: BasicCrawlingContext) -> None:
        # Assign test value to loaded_url - BasicCrawler does not do any navigation by itself
        context.request.loaded_url = test_input.loaded_url
        await context.add_requests(
            test_input.requests,
            **test_input.kwargs,
        )

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visit(context.request.url)

    await crawler.run([Request.from_url(test_input.start_url, label='start')])

    visited = {call[0][0] for call in visit.call_args_list}
    assert visited == set(test_input.expected_urls)


def test_enqueue_links_filter_skips_url_with_invalid_idna_host() -> None:
    """The enqueue links filter skips a URL whose host cannot be decoded and keeps the other URLs."""
    crawler = BasicCrawler()
    urls = ['http://example.com/a', 'http://xn--a.com/', 'http://example.com/b']

    filtered = crawler._enqueue_links_filter_iterator(iter(urls), 'http://example.com/', strategy='same-hostname')

    assert list(filtered) == ['http://example.com/a', 'http://example.com/b']


def test_enqueue_links_filter_warns_once_per_call(caplog: pytest.LogCaptureFixture) -> None:
    """The enqueue links filter logs each kind of rejected URL once per call and stays silent on strategy mismatches."""
    crawler = BasicCrawler(configure_logging=False)
    origin_url = 'http://example.com/'
    urls = [
        'mailto:a@example.com',
        'http:///no-host-a',
        'javascript:void(0)',
        'https:///no-host-b',
        'ftp://example.com/file',
        'http://other.com/',
        'http://example.com/a',
    ]

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        for _ in range(2):
            filtered = crawler._enqueue_links_filter_iterator(iter(urls), origin_url, strategy='same-hostname')
            assert list(filtered) == ['http://example.com/a']

    messages = [record.getMessage() for record in caplog.records if 'Skipping enqueue' in record.getMessage()]
    assert len(messages) == 4
    assert sum('unsupported URL scheme' in message for message in messages) == 2
    assert sum('Missing hostname in target_url' in message for message in messages) == 2


async def test_add_requests_skips_urls_with_unsupported_scheme(caplog: pytest.LogCaptureFixture) -> None:
    """`context.add_requests` skips non-HTTP URLs with one warning and enqueues the other URLs."""
    crawler = BasicCrawler()
    visit = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visit(context.request.url)
        if context.request.url == 'https://a.placeholder.com/':
            await context.add_requests(['mailto:a@b.com', 'javascript:void(0)', 'https://a.placeholder.com/next'])

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        stats = await crawler.run(['https://a.placeholder.com/'])

    assert visit.call_args_list == [call('https://a.placeholder.com/'), call('https://a.placeholder.com/next')]
    assert stats.requests_failed == 0
    scheme_warnings = [record for record in caplog.records if 'unsupported URL scheme' in record.getMessage()]
    assert len(scheme_warnings) == 1


async def test_final_statistics() -> None:
    crawler = BasicCrawler(max_request_retries=2)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        id_param = context.request.get_query_param_from_url('id')
        assert id_param is not None
        id = int(id_param)

        await asyncio.sleep(0.001)

        if context.request.retry_count == 0 and id % 2 == 0:
            raise RuntimeError('First crash')

        if context.request.retry_count == 1 and id % 3 == 0:
            raise RuntimeError('Second crash')

        if context.request.retry_count == 2 and id % 4 == 0:
            raise RuntimeError('Third crash')

    final_statistics = await crawler.run(
        [Request.from_url(f'https://someplace.com/?id={id}', label='start') for id in range(50)]
    )

    assert final_statistics.requests_total == 50
    assert final_statistics.requests_succeeded == 45
    assert final_statistics.requests_failed == 5

    assert final_statistics.retry_histogram == [25, 16, 9]

    assert final_statistics.request_avg_succeeded_duration is not None
    assert final_statistics.request_avg_succeeded_duration > timedelta()

    assert final_statistics.request_avg_failed_duration is not None
    assert final_statistics.request_avg_failed_duration > timedelta()

    assert final_statistics.request_total_duration > timedelta()

    assert final_statistics.crawler_runtime > timedelta()

    assert final_statistics.requests_succeeded_per_minute > 0
    assert final_statistics.requests_failed_per_minute > 0


async def test_crawler_get_storages() -> None:
    crawler = BasicCrawler()

    rp = await crawler.get_request_manager()
    assert isinstance(rp, RequestQueue)

    dataset = await crawler.get_dataset()
    assert isinstance(dataset, Dataset)

    kvs = await crawler.get_key_value_store()
    assert isinstance(kvs, KeyValueStore)


async def test_crawler_run_requests() -> None:
    crawler = BasicCrawler()
    seen_urls = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        seen_urls.append(context.request.url)

    start_urls = [
        'http://test.io/1',
        'http://test.io/2',
        'http://test.io/3',
    ]
    stats = await crawler.run(start_urls)

    assert seen_urls == start_urls
    assert stats.requests_total == 3
    assert stats.requests_succeeded == 3


async def test_context_push_and_get_data() -> None:
    crawler = BasicCrawler()
    dataset = await Dataset.open()

    await dataset.push_data({'a': 1})
    assert (await crawler.get_data()).items == [{'a': 1}]

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.push_data({'b': 2})

    await dataset.push_data({'c': 3})
    assert (await crawler.get_data()).items == [{'a': 1}, {'c': 3}]

    stats = await crawler.run(['http://test.io/1'])

    assert (await crawler.get_data()).items == [{'a': 1}, {'c': 3}, {'b': 2}]
    assert stats.requests_total == 1
    assert stats.requests_succeeded == 1


async def test_context_push_and_get_data_handler_error() -> None:
    crawler = BasicCrawler()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.push_data({'b': 2})
        raise RuntimeError('Watch me crash')

    stats = await crawler.run(['https://a.placeholder.com'])

    assert (await crawler.get_data()).items == []
    assert stats.requests_total == 1
    assert stats.requests_succeeded == 0
    assert stats.requests_failed == 1


async def test_crawler_push_and_export_data(tmp_path: Path) -> None:
    crawler = BasicCrawler()
    dataset = await Dataset.open()

    await dataset.push_data([{'id': 0, 'test': 'test'}, {'id': 1, 'test': 'test'}])
    await dataset.push_data({'id': 2, 'test': 'test'})

    await crawler.export_data(path=tmp_path / 'dataset.json')
    await crawler.export_data(path=tmp_path / 'dataset.csv')

    assert json.load((tmp_path / 'dataset.json').open()) == [
        {'id': 0, 'test': 'test'},
        {'id': 1, 'test': 'test'},
        {'id': 2, 'test': 'test'},
    ]

    # The rows end with the platform line separator, which is \r\n on Windows and \n elsewhere.
    if sys.platform == 'win32':
        assert (tmp_path / 'dataset.csv').read_bytes() == b'id,test\r\n0,test\r\n1,test\r\n2,test\r\n'
    else:
        assert (tmp_path / 'dataset.csv').read_bytes() == b'id,test\n0,test\n1,test\n2,test\n'


async def test_crawler_export_data_additional_kwargs(tmp_path: Path) -> None:
    crawler = BasicCrawler()
    dataset = await Dataset.open()

    await dataset.push_data({'z': 1, 'a': 2})

    json_path = tmp_path / 'dataset.json'
    csv_path = tmp_path / 'dataset.csv'

    await crawler.export_data(path=json_path, sort_keys=True, separators=(',', ':'))
    await crawler.export_data(path=csv_path, delimiter=';', lineterminator='\n')

    assert json_path.read_text() == '[{"a":2,"z":1}]'
    assert csv_path.read_text() == 'z;a\n1;2\n'


async def test_crawler_export_data_csv_collect_all_keys(tmp_path: Path) -> None:
    crawler = BasicCrawler()
    dataset = await Dataset.open()

    await dataset.push_data([{'a': 1}, {'a': 2, 'b': 3}])

    default_path = tmp_path / 'default.csv'
    all_keys_path = tmp_path / 'all_keys.csv'

    await crawler.export_data(path=default_path, lineterminator='\n')
    await crawler.export_data(path=all_keys_path, collect_all_keys=True, lineterminator='\n')

    assert default_path.read_text() == 'a\n1\n2\n'
    assert all_keys_path.read_text() == 'a,b\n1,\n2,3\n'


async def test_crawler_export_data_csv_keeps_line_breaks(tmp_path: Path) -> None:
    """The CSV export keeps line breaks inside values and ends each row with the line terminator unchanged."""
    crawler = BasicCrawler()
    dataset = await Dataset.open()

    await dataset.push_data({'text': 'a\nb\r\nc'})

    default_path = tmp_path / 'default.csv'
    crlf_path = tmp_path / 'crlf.csv'
    lf_path = tmp_path / 'lf.csv'

    await crawler.export_data(path=default_path)
    await crawler.export_data(path=crlf_path, lineterminator='\r\n')
    await crawler.export_data(path=lf_path, lineterminator='\n')

    with default_path.open(newline='', encoding='utf-8') as file:
        assert list(csv.reader(file)) == [['text'], ['a\nb\r\nc']]

    assert crlf_path.read_bytes() == b'text\r\n"a\nb\r\nc"\r\n'
    assert lf_path.read_bytes() == b'text\n"a\nb\r\nc"\n'


async def test_crawler_export_data_csv_uses_dialect_line_terminator(tmp_path: Path) -> None:
    """The CSV export ends rows with the line terminator of the given dialect."""
    crawler = BasicCrawler()
    dataset = await Dataset.open()

    await dataset.push_data({'id': 1})

    excel_path = tmp_path / 'excel.csv'
    unix_path = tmp_path / 'unix.csv'

    await crawler.export_data(path=excel_path, dialect='excel')
    await crawler.export_data(path=unix_path, dialect='unix')

    assert excel_path.read_bytes() == b'id\r\n1\r\n'
    assert unix_path.read_bytes() == b'"id"\n"1"\n'


async def test_context_push_and_export_data(tmp_path: Path) -> None:
    crawler = BasicCrawler()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.push_data([{'id': 0, 'test': 'test'}, {'id': 1, 'test': 'test'}])
        await context.push_data({'id': 2, 'test': 'test'})

    await crawler.run(['http://test.io/1'])

    await crawler.export_data(path=tmp_path / 'dataset.json')
    await crawler.export_data(path=tmp_path / 'dataset.csv')

    assert json.load((tmp_path / 'dataset.json').open()) == [
        {'id': 0, 'test': 'test'},
        {'id': 1, 'test': 'test'},
        {'id': 2, 'test': 'test'},
    ]

    # The rows end with the platform line separator, which is \r\n on Windows and \n elsewhere.
    if sys.platform == 'win32':
        assert (tmp_path / 'dataset.csv').read_bytes() == b'id,test\r\n0,test\r\n1,test\r\n2,test\r\n'
    else:
        assert (tmp_path / 'dataset.csv').read_bytes() == b'id,test\n0,test\n1,test\n2,test\n'


async def test_context_update_kv_store() -> None:
    crawler = BasicCrawler()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        store = await context.get_key_value_store()
        await store.set_value('foo', 'bar')

    await crawler.run(['https://hello.world'])

    store = await crawler.get_key_value_store()
    assert (await store.get_value('foo')) == 'bar'


async def test_context_kv_store_reads_value_set_to_none_as_default() -> None:
    """A value set to `None` in a handler reads as the default value there, and the record is deleted afterwards."""
    crawler = BasicCrawler()
    read_value = Mock()
    store = await crawler.get_key_value_store()
    await store.set_value('foo', 'stored before the run')

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        store = await context.get_key_value_store()
        await store.set_value('foo', 'bar')
        await store.set_value('foo', None)
        read_value(await store.get_value('foo', 'default'))

    await crawler.run(['https://hello.world'])

    read_value.assert_called_once_with('default')
    assert await store.record_exists('foo') is False


async def test_context_kv_store_reads_pending_value_as_stored() -> None:
    """A value set in a handler reads there the same way as after it's stored."""
    crawler = BasicCrawler()
    read_value = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        store = await context.get_key_value_store()
        await store.set_value('foo', '{"a": 1}', content_type='application/json')
        read_value(await store.get_value('foo'))

    await crawler.run(['https://hello.world'])

    read_value.assert_called_once_with({'a': 1})
    store = await crawler.get_key_value_store()
    assert await store.get_value('foo') == {'a': 1}


async def test_context_kv_store_keeps_value_as_it_was_set() -> None:
    """Changing an object after `set_value` in a handler changes neither the value read back nor the committed one."""
    crawler = BasicCrawler()
    read_value = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        store = await context.get_key_value_store()
        value = ['item']
        await store.set_value('foo', value)
        value.append('changed')
        read_value(await store.get_value('foo'))

    await crawler.run(['https://hello.world'])

    read_value.assert_called_once_with(['item'])
    store = await crawler.get_key_value_store()
    assert await store.get_value('foo') == ['item']


async def test_context_kv_store_unstorable_value_fails_request() -> None:
    """A value that can't be stored raises in the handler, so only the request fails and the crawl goes on."""
    crawler = BasicCrawler(
        max_request_retries=0,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
    )
    failed_request_handler = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        store = await context.get_key_value_store()
        if context.request.url == 'https://a.com':
            await store.set_value('foo', 5, content_type='text/plain')
        else:
            await store.set_value('bar', 'stored')

    @crawler.failed_request_handler
    async def on_failed_request(context: BasicCrawlingContext, error: Exception) -> None:
        failed_request_handler(type(error))

    stats = await crawler.run(['https://a.com', 'https://b.com'])

    failed_request_handler.assert_called_once_with(TypeError)
    assert stats.requests_failed == 1
    store = await crawler.get_key_value_store()
    assert await store.get_value('bar') == 'stored'


async def test_context_push_data_keeps_item_as_it_was_pushed(monkeypatch: pytest.MonkeyPatch) -> None:
    """An item pushed in a handler is copied once, at the push, so changing it afterwards doesn't change the commit."""
    round_trip = Mock(wraps=storages_utils._json_round_trip)
    monkeypatch.setattr(storages_utils, '_json_round_trip', round_trip)
    crawler = BasicCrawler()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        item = {'value': 'pushed'}
        await context.push_data(item)
        item['value'] = 'changed'

    await crawler.run(['https://hello.world'])

    dataset = await crawler.get_dataset()
    assert (await dataset.get_data()).items == [{'value': 'pushed'}]
    assert round_trip.call_count == 1


async def test_context_push_data_invalid_item_fails_request() -> None:
    """An item that can't be serialized raises in the handler, so only the request fails and the crawl goes on."""
    crawler = BasicCrawler(
        max_request_retries=0,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
    )
    failed_request_handler = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        if context.request.url == 'https://a.com':
            await context.push_data({'created_at': datetime.now(UTC)})  # ty: ignore[invalid-argument-type]
        else:
            await context.push_data({'value': 'stored'})

    @crawler.failed_request_handler
    async def on_failed_request(context: BasicCrawlingContext, error: Exception) -> None:
        failed_request_handler(type(error))

    stats = await crawler.run(['https://a.com', 'https://b.com'])

    failed_request_handler.assert_called_once_with(TypeError)
    assert stats.requests_failed == 1
    dataset = await crawler.get_dataset()
    assert (await dataset.get_data()).items == [{'value': 'stored'}]


async def test_context_kv_store_unparsable_pending_value_names_key() -> None:
    """Reading a pending value that can't be parsed raises in the handler with a note that names its key."""
    crawler = BasicCrawler(max_request_retries=0)
    failed_request_handler = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        store = await context.get_key_value_store()
        await store.set_value('foo', 'not json', content_type='application/json')
        await store.get_value('foo')

    @crawler.failed_request_handler
    async def on_failed_request(context: BasicCrawlingContext, error: Exception) -> None:
        failed_request_handler(error)

    await crawler.run(['https://hello.world'])

    error = failed_request_handler.call_args.args[0]
    assert isinstance(error, json.JSONDecodeError)
    assert any("key 'foo'" in note for note in error.__notes__)


async def test_context_use_state() -> None:
    crawler = BasicCrawler()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.use_state({'hello': 'world'})

    await crawler.run(['https://hello.world'])

    kvs = await crawler.get_key_value_store()
    value = await kvs.get_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_0')

    assert value == {'hello': 'world'}


async def test_crawler_use_state() -> None:
    crawler = BasicCrawler()

    await crawler.use_state({'hello': 'world'})

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        # The state set by the crawler must be available in the context of the request handler
        state = await context.use_state()
        assert state == {'hello': 'world'}

    await crawler.run(['https://hello.world'])


async def test_crawlers_share_state_through_standalone_use_state() -> None:
    """Crawlers with distinct IDs share state through the standalone `use_state` with an explicit key."""

    async def handler(context: BasicCrawlingContext) -> None:
        state = await use_state('shared-state', {'urls': []})
        assert isinstance(state['urls'], list)
        state['urls'].append(context.request.url)

    crawler_1 = BasicCrawler(id='first', request_handler=handler)
    crawler_2 = BasicCrawler(id='second', request_handler=handler)

    await crawler_1.run(['https://a.com'])
    await crawler_2.run(['https://b.com'])

    kvs = await KeyValueStore.open()
    assert await kvs.get_value('shared-state') == {'urls': ['https://a.com', 'https://b.com']}


def test_duplicate_explicit_id_is_rejected() -> None:
    """A crawler with an explicit ID that another live crawler already uses fails, while a distinct ID is accepted."""
    BasicCrawler(id='listing')

    with pytest.raises(ValueError, match='Crawler ID "listing" is already in use by another crawler instance'):
        BasicCrawler(id='listing')

    BasicCrawler(id='detail')


def test_explicit_id_is_released_when_construction_fails() -> None:
    """An explicit ID can be reused after a constructor that used it raised."""
    with pytest.raises(ValueError, match='`concurrency_settings` cannot be combined with `concurrency_system`'):
        BasicCrawler(
            id='listing',
            concurrency_system=ConcurrencySystem(),
            concurrency_settings=ConcurrencySettings(),
        )

    BasicCrawler(id='listing')


async def test_explicit_id_is_kept_after_run_and_freed_by_destroy() -> None:
    """A finished run keeps the ID taken, and `destroy` frees it for a new crawler."""
    crawler = BasicCrawler(id='listing', request_handler=AsyncMock())
    await crawler.run([])

    with pytest.raises(ValueError, match='Crawler ID "listing" is already in use'):
        BasicCrawler(id='listing')

    await crawler.destroy()

    BasicCrawler(id='listing')


async def test_destroy_aborts_run_in_progress() -> None:
    """`destroy` during a run cancels the requests in progress, lets `run` return and frees the ID."""
    handler_started = asyncio.Event()

    async def handler(_: BasicCrawlingContext) -> None:
        handler_started.set()
        await asyncio.Event().wait()

    crawler = BasicCrawler(id='listing', request_handler=handler)
    run_task = asyncio.create_task(crawler.run(['https://a.placeholder.com']))
    await handler_started.wait()

    await crawler.destroy()
    statistics = await asyncio.wait_for(run_task, timeout=10)

    assert statistics.requests_succeeded == 0
    BasicCrawler(id='listing')


async def test_destroy_in_request_handler_frees_id() -> None:
    """`destroy` called from a request handler cancels that handler, lets `run` return and frees the ID."""
    crawler = BasicCrawler(id='listing')
    destroy_error: list[BaseException] = []

    @crawler.router.default_handler
    async def handler(_: BasicCrawlingContext) -> None:
        try:
            await crawler.destroy()
        except BaseException as exc:
            destroy_error.append(exc)
            raise

    await asyncio.wait_for(crawler.run(['https://a.placeholder.com']), timeout=10)

    assert [type(exc) for exc in destroy_error] == [asyncio.CancelledError]
    BasicCrawler(id='listing')


async def test_destroy_before_dispatching_ends_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """A run that `destroy` meets before it dispatches requests ends without handling any."""
    request_handler = AsyncMock()
    crawler = BasicCrawler(id='listing', request_handler=request_handler)
    await crawler.add_requests(['https://a.placeholder.com'])

    adding_started = asyncio.Event()
    adding_released = asyncio.Event()

    async def add_requests(*_: object, **__: object) -> AddRequestsResult:
        adding_started.set()
        await adding_released.wait()
        return AddRequestsResult()

    monkeypatch.setattr(crawler, 'add_requests', add_requests)
    run_task = asyncio.create_task(crawler.run(['https://b.placeholder.com']))
    await adding_started.wait()

    await crawler.destroy()
    adding_released.set()
    await asyncio.wait_for(run_task, timeout=10)

    request_handler.assert_not_called()
    BasicCrawler(id='listing')


async def test_destroy_leaves_crawler_sharing_concurrency_system_running() -> None:
    """`destroy` of one crawler doesn't affect another crawler that shares its concurrency system."""
    first_started = asyncio.Event()

    async def blocking_handler(_: BasicCrawlingContext) -> None:
        first_started.set()
        await asyncio.Event().wait()

    second_handler = AsyncMock()
    first_queue = await RequestQueue.open(name='first')
    second_queue = await RequestQueue.open(name='second')

    async with ConcurrencySystem() as concurrency_system:
        first = BasicCrawler(
            id='first',
            concurrency_system=concurrency_system,
            request_manager=first_queue,
            request_handler=blocking_handler,
        )
        second = BasicCrawler(
            id='second',
            concurrency_system=concurrency_system,
            request_manager=second_queue,
            request_handler=second_handler,
        )

        first_run = asyncio.create_task(first.run(['https://a.placeholder.com']))
        await first_started.wait()
        await first.destroy()
        await asyncio.wait_for(first_run, timeout=10)

        assert concurrency_system.active

        second_statistics = await asyncio.wait_for(
            second.run([f'https://b.placeholder.com/{i}' for i in range(3)]), timeout=10
        )

    assert second_statistics.requests_succeeded == 3


async def test_repeated_destroy_keeps_id_of_newer_crawler() -> None:
    """A repeated `destroy` doesn't free the ID of a crawler created after the first call."""
    first = BasicCrawler(id='listing')
    await first.destroy()
    BasicCrawler(id='listing')
    await first.destroy()

    with pytest.raises(ValueError, match='Crawler ID "listing" is already in use'):
        BasicCrawler(id='listing')


async def test_leaving_async_with_frees_id() -> None:
    """Leaving an `async with` block of a crawler frees its ID."""
    async with BasicCrawler(id='listing') as crawler:
        await crawler.run(['https://a.placeholder.com'])

    BasicCrawler(id='listing')


async def test_leaving_async_with_on_error_frees_id() -> None:
    """An exception raised in an `async with` block of a crawler propagates, and the crawler's ID is freed."""
    with pytest.raises(RuntimeError, match='block failed'):
        async with BasicCrawler(id='listing'):
            raise RuntimeError('block failed')

    BasicCrawler(id='listing')


async def test_leaving_async_with_aborts_run_in_progress() -> None:
    """Leaving an `async with` block during a run cancels the requests in progress and lets `run` return."""
    handler_started = asyncio.Event()

    async def handler(_: BasicCrawlingContext) -> None:
        handler_started.set()
        await asyncio.Event().wait()

    async with BasicCrawler(id='listing', request_handler=handler) as crawler:
        run_task = asyncio.create_task(crawler.run(['https://a.placeholder.com']))
        await handler_started.wait()

    statistics = await asyncio.wait_for(run_task, timeout=10)

    assert statistics.requests_succeeded == 0
    BasicCrawler(id='listing')


def test_explicit_id_cannot_take_generated_id() -> None:
    """An explicit ID equal to the ID generated for a live crawler without one is rejected."""
    BasicCrawler()

    with pytest.raises(ValueError, match=r'Crawler ID "0" is already in use by .*which gets a generated numeric ID'):
        BasicCrawler(id='0')


def test_generated_id_skips_ids_in_use() -> None:
    """A crawler without an ID gets a generated ID that no live crawler holds."""
    BasicCrawler(id='1')
    crawler = BasicCrawler()

    assert crawler._id == '2'


async def test_crawlers_share_stats() -> None:
    async def handler(context: BasicCrawlingContext) -> None:
        await context.use_state({'urls': []})

    crawler_1 = BasicCrawler(id='first', request_handler=handler)
    crawler_2 = BasicCrawler(id='second', request_handler=handler, statistics=crawler_1.statistics)

    result1 = await crawler_1.run(['https://a.com'])
    result2 = await crawler_2.run(['https://b.com'])

    assert crawler_1.statistics == crawler_2.statistics
    assert result1.requests_succeeded == 1
    assert result2.requests_succeeded == 2


async def test_context_use_state_crawlers_own_state() -> None:
    """Crawlers without an `id` keep their `use_state` states apart under `CRAWLEE_STATE_{id}`."""

    async def handler(context: BasicCrawlingContext) -> None:
        state = await context.use_state({'urls': []})
        assert isinstance(state['urls'], list)
        state['urls'].append(context.request.url)

    crawler_1 = BasicCrawler(request_handler=handler)
    crawler_2 = BasicCrawler(request_handler=handler)

    await crawler_1.run(['https://a.com'])
    await crawler_2.run(['https://b.com'])

    kvs = await KeyValueStore.open()
    assert await kvs.get_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_0') == {'urls': ['https://a.com']}
    assert await kvs.get_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_1') == {'urls': ['https://b.com']}


@pytest.mark.parametrize(
    ('crawler_id', 'expected_id'),
    [
        pytest.param(None, '1', id='generated-id'),
        pytest.param('my-crawler', 'my-crawler', id='explicit-id'),
    ],
)
async def test_default_statistics_use_crawler_id(crawler_id: str | None, expected_id: str) -> None:
    """The default statistics take the explicit crawler ID, or the next `Statistics` counter value without one."""
    # Advance the `Statistics` counter, so a generated statistics ID differs from the crawler's creation index.
    Statistics.with_default_state()
    crawler = BasicCrawler(request_handler=AsyncMock(), id=crawler_id)

    await crawler.run(['https://a.placeholder.com'])

    assert crawler.statistics.state.stats_id == expected_id
    kvs = await crawler.get_key_value_store()
    persisted_state = await kvs.get_value(f'CRAWLEE_CRAWLER_STATISTICS_{expected_id}')
    assert persisted_state['statsId'] == expected_id


@pytest.mark.parametrize(
    ('crawler_id', 'expected_id'),
    [
        pytest.param(None, '1', id='generated-id'),
        pytest.param('my-crawler', 'my-crawler', id='explicit-id'),
    ],
)
def test_default_session_pool_uses_crawler_id(crawler_id: str | None, expected_id: str) -> None:
    """The session pool the crawler creates takes the explicit crawler ID, or the next pool counter value otherwise."""
    # Advance the `SessionPool` counter, so a generated pool ID differs from the crawler's creation index.
    SessionPool()
    crawler = BasicCrawler(id=crawler_id)

    assert isinstance(crawler._session_pool, SessionPool)
    assert crawler._session_pool._id == expected_id


async def test_default_session_pool_persists_to_crawler_store() -> None:
    """The session pool a crawler creates persists to the crawler's key-value store."""
    crawler = BasicCrawler(request_handler=AsyncMock(), storage_backend=MemoryStorageBackend())
    assert isinstance(crawler._session_pool, SessionPool)
    key = f'CRAWLEE_SESSION_POOL_STATE_{crawler._session_pool._id}'

    await crawler.run(['https://a.placeholder.com'])

    crawler_kvs = await crawler.get_key_value_store()
    global_kvs = await KeyValueStore.open()
    assert await crawler_kvs.get_value(key) is not None
    assert await global_kvs.get_value(key) is None


def test_generated_id_follows_creation_order() -> None:
    """A crawler without an ID takes its creation index, which crawlers with an explicit ID advance too."""
    assert BasicCrawler()._id == '0'
    assert BasicCrawler(id='custom')._id == 'custom'
    assert BasicCrawler()._id == '2'


def test_default_statistics_keys_differ_from_statistics_created_in_between() -> None:
    """Statistics created between two crawlers without an ID don't persist under the key of either crawler."""
    first_crawler = BasicCrawler()
    statistics = Statistics.with_default_state(persistence_enabled=True)
    second_crawler = BasicCrawler()

    crawler_keys = {
        first_crawler.statistics._state._persist_state_key,
        second_crawler.statistics._state._persist_state_key,
    }
    assert len(crawler_keys) == 2
    assert statistics._state._persist_state_key not in crawler_keys


def test_default_statistics_key_differs_from_later_statistics() -> None:
    """Statistics created after a crawler with default statistics don't persist under the crawler's key."""
    crawler = BasicCrawler()
    statistics = Statistics.with_default_state(persistence_enabled=True)

    assert statistics._state._persist_state_key != crawler.statistics._state._persist_state_key


async def test_only_first_crawler_uses_default_request_queue() -> None:
    """Only the first crawler opens the default RQ, the later ones open their own under an alias from their ID."""
    crawler_1 = BasicCrawler(id='first')
    crawler_2 = BasicCrawler()
    crawler_3 = BasicCrawler(id='custom')

    assert await crawler_1.get_request_manager() is await RequestQueue.open()
    assert await crawler_2.get_request_manager() is await RequestQueue.open(alias='__default_1__')
    assert await crawler_3.get_request_manager() is await RequestQueue.open(alias='__default_custom__')


async def test_crawlers_do_not_share_requests() -> None:
    """Two crawlers without a request manager each crawl the same URL, since they don't share a queue."""
    crawler_1 = BasicCrawler(request_handler=AsyncMock())
    crawler_2 = BasicCrawler(request_handler=AsyncMock())

    stats_1 = await crawler_1.run(['https://a.placeholder.com'])
    stats_2 = await crawler_2.run(['https://a.placeholder.com'])

    assert stats_1.requests_succeeded == 1
    assert stats_2.requests_succeeded == 1


@pytest.mark.parametrize(
    'crawler_id',
    [
        pytest.param('shop/products', id='slash'),
        pytest.param('my crawler', id='space'),
        pytest.param('crawler-\u00fc', id='non-ascii'),
        pytest.param('', id='empty'),
        pytest.param('x' * 218, id='too-long'),
    ],
)
def test_invalid_id_is_rejected(crawler_id: str) -> None:
    """A crawler `id` that can't be part of a key-value store key is rejected."""
    with pytest.raises(ValueError, match='The `id` of `BasicCrawler` must'):
        BasicCrawler(id=crawler_id)


def test_non_string_id_is_rejected() -> None:
    """A crawler `id` that isn't a string, such as a v1 `int`, is rejected with a `TypeError` that names it."""
    with pytest.raises(TypeError, match='The `id` of `BasicCrawler` must be a string, got int'):
        BasicCrawler(id=5)  # ty: ignore[invalid-argument-type]


@pytest.mark.parametrize(
    'crawler_id',
    [
        pytest.param('my-crawler', id='hyphen'),
        pytest.param("a.b_c!(1)'", id='all-allowed-special-characters'),
        pytest.param('x' * 217, id='max-length'),
    ],
)
def test_valid_id_is_accepted(crawler_id: str) -> None:
    """A crawler `id` that can be part of a key-value store key is accepted."""
    assert BasicCrawler(id=crawler_id)._id == crawler_id


async def test_later_crawler_with_request_manager_uses_it() -> None:
    """A crawler created after the first one, with an explicit ID and a `request_manager`, uses that manager."""
    BasicCrawler()
    request_manager = Mock()
    crawler = BasicCrawler(id='shop-products', request_manager=request_manager)
    assert await crawler.get_request_manager() is request_manager


async def test_context_handlers_use_state(key_value_store: KeyValueStore) -> None:
    state_in_handler_one: dict[str, JsonSerializable] = {}
    state_in_handler_two: dict[str, JsonSerializable] = {}
    state_in_handler_three: dict[str, JsonSerializable] = {}

    crawler = BasicCrawler()

    @crawler.router.handler('one')
    async def handler_one(context: BasicCrawlingContext) -> None:
        state = await context.use_state({'hello': 'world'})
        state_in_handler_one.update(state)
        state['hello'] = 'new_world'
        await context.add_requests([Request.from_url('https://crawlee.dev/docs/quick-start', label='two')])

    @crawler.router.handler('two')
    async def handler_two(context: BasicCrawlingContext) -> None:
        state = await context.use_state({'hello': 'world'})
        state_in_handler_two.update(state)
        state['hello'] = 'last_world'

    @crawler.router.handler('three')
    async def handler_three(context: BasicCrawlingContext) -> None:
        state = await context.use_state({'hello': 'world'})
        state_in_handler_three.update(state)

    await crawler.run([Request.from_url('https://crawlee.dev/', label='one')])
    await crawler.run([Request.from_url('https://crawlee.dev/docs/examples', label='three')])

    # The state in handler_one must match the default state
    assert state_in_handler_one == {'hello': 'world'}

    # The state in handler_two must match the state updated in handler_one
    assert state_in_handler_two == {'hello': 'new_world'}

    # The state in handler_three must match the final state updated in previous run
    assert state_in_handler_three == {'hello': 'last_world'}

    store = await crawler.get_key_value_store()

    # The state in the KVS must match with the last set state
    assert (await store.get_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_0')) == {'hello': 'last_world'}


@pytest.mark.parametrize(
    'use_failed_requests', [pytest.param(True, id='failed-requests'), pytest.param(False, id='finished-requests')]
)
async def test_max_requests_per_crawl(*, use_failed_requests: bool) -> None:
    start_urls = [
        'http://test.io/1',
        'http://test.io/2',
        'http://test.io/3',
        'http://test.io/4',
        'http://test.io/5',
    ]
    processed_urls = []

    # Set max_concurrency to 1 to ensure testing max_requests_per_crawl accurately
    crawler = BasicCrawler(
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        max_requests_per_crawl=3,
    )

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        if use_failed_requests:
            raise RuntimeError('Arbitrary crash for testing purposes')
        processed_urls.append(context.request.url)

    # Added past the crawler, which would leave out the requests over `max_requests_per_crawl`.
    request_manager = await crawler.get_request_manager()
    await request_manager.add_requests(start_urls)
    stats = await crawler.run()

    # Verify that only 3 out of the 5 provided URLs were made
    if not use_failed_requests:
        assert len(processed_urls) == 3
        assert stats.requests_succeeded == 3
    assert stats.requests_total == 3


@pytest.mark.parametrize(
    'kwargs',
    [
        pytest.param(EnqueueLinksKwargs(), id='no-call-limit'),
        pytest.param(EnqueueLinksKwargs(limit=2), id='call-limit-above-the-rest'),
    ],
)
async def test_handler_adds_stop_at_crawl_limit(kwargs: EnqueueLinksKwargs) -> None:
    """Handled and pending requests use up `max_requests_per_crawl` for handler adds, and the rest is skipped."""
    # One request at a time, so the first request is handled before the second one adds the links.
    crawler = BasicCrawler(
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        max_requests_per_crawl=3,
    )
    on_skipped = AsyncMock()
    crawler.on_skipped_request(on_skipped)
    results = list[AddRequestsResult]()
    start_url = 'https://someplace.com/start'
    links = [start_url, 'https://someplace.com/1', 'https://someplace.com/2', 'https://someplace.com/3']

    @crawler.router.handler('start')
    async def start_handler(context: BasicCrawlingContext) -> None:
        results.append(await context.add_requests(links, **kwargs))

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        pass

    await crawler.run(['https://someplace.com/first', Request.from_url(start_url, label='start')])

    # One request is handled and the adding one is pending, so the limit leaves room for one new request.
    [result] = results
    assert {request.unique_key: request.was_already_present for request in result.processed_requests} == {
        links[0]: True,
        links[1]: False,
    }
    assert [request.url for request in result.requests_over_limit] == links[2:]
    assert [(call.args[0].url, call.args[1]) for call in on_skipped.await_args_list] == [
        (url, 'limit') for url in links[2:]
    ]


async def test_crawl_limit_skips_other_queue() -> None:
    """Handler adds to another queue don't count towards `max_requests_per_crawl`."""
    crawler = BasicCrawler(max_requests_per_crawl=1)
    on_skipped = AsyncMock()
    crawler.on_skipped_request(on_skipped)
    links = ['https://someplace.com/1', 'https://someplace.com/2']

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.add_requests(links, rq_name='other-queue')

    await crawler.run(['https://someplace.com/start'])

    other_queue = await RequestQueue.open(name='other-queue')
    assert await other_queue.get_total_count() == 2
    on_skipped.assert_not_awaited()


async def test_add_requests_stops_at_crawl_limit() -> None:
    """`crawler.add_requests()` waits for every batch and adds only the new requests `max_requests_per_crawl` leaves."""
    crawler = BasicCrawler(max_requests_per_crawl=2)
    on_skipped = AsyncMock()
    crawler.on_skipped_request(on_skipped)
    urls = [f'https://someplace.com/{index}' for index in range(4)]

    result = await crawler.add_requests(urls, batch_size=1)

    assert [request.unique_key for request in result.processed_requests] == urls[:2]
    assert [request.url for request in result.requests_over_limit] == urls[2:]
    assert [(call.args[0].url, call.args[1]) for call in on_skipped.await_args_list] == [
        (url, 'limit') for url in urls[2:]
    ]


async def test_add_requests_timeout_needs_wait() -> None:
    """Under `max_requests_per_crawl`, a timeout without `wait_for_all_requests_to_be_added` cancels no batch."""
    crawler = BasicCrawler(max_requests_per_crawl=10)
    urls = [f'https://someplace.com/{index}' for index in range(4)]

    result = await crawler.add_requests(urls, batch_size=1, wait_for_all_requests_to_be_added_timeout=timedelta(0))

    assert [request.unique_key for request in result.processed_requests] == urls


@pytest.mark.parametrize(
    ('limit', 'expected_over_limit'),
    [
        pytest.param(1, ['https://someplace.com/2'], id='stored-request-not-counted'),
        pytest.param(-1, ['https://someplace.com/1', 'https://someplace.com/2'], id='negative-adds-nothing'),
    ],
)
async def test_add_requests_limit_counts_new(
    caplog: pytest.LogCaptureFixture, limit: int, expected_over_limit: list[str]
) -> None:
    """`limit` counts only new requests and a negative one adds nothing, without the crawl limit log."""
    crawler = BasicCrawler(max_requests_per_crawl=100)
    on_skipped = AsyncMock()
    crawler.on_skipped_request(on_skipped)
    links = ['https://someplace.com/start', 'https://someplace.com/1', 'https://someplace.com/2']

    @crawler.router.handler('start')
    async def start_handler(context: BasicCrawlingContext) -> None:
        await context.add_requests(links, limit=limit)

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        pass

    with caplog.at_level(logging.INFO):
        await crawler.run([Request.from_url(links[0], label='start')])

    assert [(call.args[0].url, call.args[1]) for call in on_skipped.await_args_list] == [
        (url, 'limit') for url in expected_over_limit
    ]
    assert not [record for record in caplog.records if 'requests per crawl' in record.getMessage()]


async def test_adds_past_exceeded_crawl_limit() -> None:
    """With more pending requests than `max_requests_per_crawl`, an add leaves out all its requests."""
    rq = await RequestQueue.open()
    await rq.add_requests(['https://someplace.com/1', 'https://someplace.com/2'])
    crawler = BasicCrawler(request_manager=rq, max_requests_per_crawl=1)

    result = await crawler.add_requests(['https://someplace.com/3'])

    assert [request.url for request in result.requests_over_limit] == ['https://someplace.com/3']
    assert await rq.get_total_count() == 2


async def test_crawl_limit_logged_once(caplog: pytest.LogCaptureFixture) -> None:
    """Adding requests over `max_requests_per_crawl` logs once that the crawler reached the limit."""
    crawler = BasicCrawler(max_requests_per_crawl=1)

    with caplog.at_level(logging.INFO):
        await crawler.add_requests(['https://someplace.com/1', 'https://someplace.com/2'])
        await crawler.add_requests(['https://someplace.com/3'])

    assert [record.getMessage() for record in caplog.records if 'requests per crawl' in record.getMessage()] == [
        'The crawler reached its limit of 1 requests per crawl, so it adds no more requests.'
    ]


def _yield_after_metadata_read(rq: RequestQueue, monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the backend of `rq` yield after reading its metadata, as a backend that awaits I/O does."""
    get_metadata = rq._backend.get_metadata

    async def read_then_yield() -> RequestQueueMetadata:
        metadata = await get_metadata()
        await asyncio.sleep(0)
        return metadata

    monkeypatch.setattr(rq._backend, 'get_metadata', AsyncMock(side_effect=read_then_yield))


async def test_concurrent_adds_share_crawl_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Concurrent `crawler.add_requests()` calls together add only the new requests `max_requests_per_crawl` leaves."""
    rq = await RequestQueue.open()
    _yield_after_metadata_read(rq, monkeypatch)
    crawler = BasicCrawler(request_manager=rq, max_requests_per_crawl=2)
    urls = [f'https://someplace.com/{index}' for index in range(4)]

    _, second_result = await asyncio.gather(crawler.add_requests(urls[:2]), crawler.add_requests(urls[2:]))

    assert await rq.get_total_count() == 2
    assert [request.url for request in second_result.requests_over_limit] == urls[2:]


async def test_handler_adds_share_crawl_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Request handlers that add at the same time together add only the new requests `max_requests_per_crawl` leaves."""
    rq = await RequestQueue.open()
    _yield_after_metadata_read(rq, monkeypatch)
    crawler = BasicCrawler(
        request_manager=rq,
        concurrency_settings=ConcurrencySettings(min_concurrency=2, desired_concurrency=2, max_concurrency=2),
        max_requests_per_crawl=4,
    )
    both_started = asyncio.Barrier(2)

    @crawler.router.handler('start')
    async def start_handler(context: BasicCrawlingContext) -> None:
        await both_started.wait()
        await context.add_requests([f'{context.request.url}/1', f'{context.request.url}/2'])

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        pass

    await crawler.run([Request.from_url(f'https://someplace.com/{index}', label='start') for index in range(2)])

    # The two requests are pending while their handlers add, so the limit leaves room for two new requests.
    assert await rq.get_total_count() == 4


async def test_add_limit_spans_runs() -> None:
    """Adds count the earlier runs towards `max_requests_per_crawl`, so a repeated `run()` skips its requests."""
    crawler = BasicCrawler(request_handler=AsyncMock(), max_requests_per_crawl=1)
    on_skipped = AsyncMock()
    crawler.on_skipped_request(on_skipped)

    await crawler.run(['https://someplace.com/1'])
    await crawler.run(['https://someplace.com/2'])

    assert [(call.args[0].url, call.args[1]) for call in on_skipped.await_args_list] == [
        ('https://someplace.com/2', 'limit')
    ]
    request_manager = await crawler.get_request_manager()
    assert await request_manager.get_total_count() == 1


async def test_over_limit_kept_for_next_run() -> None:
    """Requests over the crawl limit that a handler adds to the queue itself are left for the crawler of a later run."""
    request_queue = await RequestQueue.open(name='crawled-in-parts')
    handled_urls = list[str]()
    over_limit_urls = list[str]()

    async def handler(context: BasicCrawlingContext) -> None:
        handled_urls.append(context.request.url)
        if context.request.label == 'start':
            result = await context.add_requests([f'https://someplace.com/{i}' for i in range(3)])
            over_limit_urls.extend(request.url for request in result.requests_over_limit)
            await request_queue.add_requests(result.requests_over_limit)

    for _ in range(2):
        crawler = BasicCrawler(
            request_manager=request_queue,
            request_handler=handler,
            max_requests_per_crawl=2,
            concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        )
        await crawler.run([Request.from_url('https://someplace.com/start', label='start')])

    assert over_limit_urls == ['https://someplace.com/1', 'https://someplace.com/2']
    assert handled_urls == ['https://someplace.com/start', *(f'https://someplace.com/{i}' for i in range(3))]


async def test_add_requests_while_run_starts(monkeypatch: pytest.MonkeyPatch) -> None:
    """`crawler.add_requests()` adds requests under `max_requests_per_crawl` while a starting run loads statistics."""
    crawler = BasicCrawler(max_requests_per_crawl=1, keep_alive=True)
    crawler.router.default_handler(AsyncMock())
    state = crawler.statistics._state
    load_state = state._load_saved_state
    release_load = asyncio.Event()

    async def load_on_release() -> None:
        await release_load.wait()
        await load_state()

    monkeypatch.setattr(state, '_load_saved_state', AsyncMock(side_effect=load_on_release))
    run_task = asyncio.create_task(crawler.run())

    try:
        await poll_until_condition(lambda: crawler.statistics.active)
        result = await crawler.add_requests(['https://someplace.com/1'])
    finally:
        release_load.set()
        crawler.stop()
        await run_task

    assert [request.unique_key for request in result.processed_requests] == ['https://someplace.com/1']


async def test_max_crawl_depth() -> None:
    processed_urls = []

    # Set max_concurrency to 1 to ensure testing max_requests_per_crawl accurately
    crawler = BasicCrawler(
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        max_crawl_depth=2,
    )

    @crawler.router.handler('start')
    async def start_handler(context: BasicCrawlingContext) -> None:
        processed_urls.append(context.request.url)
        await context.add_requests(['https://someplace.com/too-deep'])

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        processed_urls.append(context.request.url)

    start_request = CrawlingRequest.from_url('https://someplace.com/', label='start')
    start_request.crawl_depth = 2

    stats = await crawler.run([start_request])

    assert len(processed_urls) == 1
    assert stats.requests_total == 1
    assert stats.requests_succeeded == 1


@pytest.mark.parametrize(
    ('total_requests', 'fail_at_request', 'expected_starts', 'expected_succeeded'),
    [
        pytest.param(3, None, 3, 3, id='all-requests-successful'),
        pytest.param(3, 2, 2, 1, id='abort-on-second-request'),
    ],
)
async def test_abort_on_error(
    total_requests: int, fail_at_request: int | None, expected_starts: int, expected_succeeded: int
) -> None:
    starts_urls = []

    crawler = BasicCrawler(
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        abort_on_error=True,
    )

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        starts_urls.append(context.request.url)

        if context.request.user_data.get('n_request') == fail_at_request:
            raise ValueError('Error request')

    stats = await crawler.run(
        [
            Request.from_url('https://crawlee.dev', always_enqueue=True, user_data={'n_request': i + 1})
            for i in range(total_requests)
        ]
    )

    assert len(starts_urls) == expected_starts
    assert stats.requests_succeeded == expected_succeeded


async def test_abort_on_error_applies_to_one_run() -> None:
    """An abort on error ends only the run it happened in, so the next run crawls again."""
    # Without retries, the failed request isn't left in the queue for the second run.
    crawler = BasicCrawler(abort_on_error=True, max_request_retries=0)
    handled_urls = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        handled_urls.append(context.request.url)
        raise ValueError('Error request')

    await crawler.run(['https://a.placeholder.com'])
    await crawler.run(['https://b.placeholder.com'])

    assert handled_urls == ['https://a.placeholder.com', 'https://b.placeholder.com']


async def test_request_limit_spans_runs() -> None:
    """`max_requests_per_crawl` counts the earlier runs, so a run that starts at the limit handles no request."""
    handler = AsyncMock()
    crawler = BasicCrawler(request_handler=handler, max_requests_per_crawl=1)

    await crawler.run(['https://a.placeholder.com'])
    # Added past the crawler, which would leave out the request over `max_requests_per_crawl`.
    request_manager = await crawler.get_request_manager()
    await request_manager.add_request('https://b.placeholder.com')
    await crawler.run()

    handler.assert_awaited_once()


@pytest.mark.parametrize(
    'statistics',
    [
        pytest.param(None, id='own'),
        pytest.param(Statistics.with_default_state(), id='passed'),
    ],
)
async def test_repeated_run_keeps_stats(statistics: Statistics[StatisticsState] | None) -> None:
    """A repeated `run()` adds to the statistics of the crawler, built by it or passed to it."""
    crawler = BasicCrawler(request_handler=AsyncMock(), statistics=statistics)

    await crawler.run(['https://a.placeholder.com'])
    stats = await crawler.run(['https://b.placeholder.com'])

    assert stats.requests_succeeded == 2


async def test_repeated_run_keeps_errors() -> None:
    """A repeated `run()` adds to the errors that the error tracker collected in the earlier runs."""
    crawler = BasicCrawler(max_request_retries=0)
    crawler.router.default_handler(AsyncMock(side_effect=RuntimeError('Handler failed')))

    await crawler.run(['https://a.placeholder.com'])
    await crawler.run(['https://b.placeholder.com'])

    assert crawler.statistics.error_tracker.total == 2


async def test_stats_reset_between_runs() -> None:
    """Statistics reset between runs make the next run count from zero, although the crawler persists them."""
    crawler = BasicCrawler(request_handler=AsyncMock())

    await crawler.run(['https://a.placeholder.com'])
    crawler.statistics.reset()
    stats = await crawler.run(['https://b.placeholder.com'])

    assert stats.requests_succeeded == 1


async def test_crawlers_share_stats_in_turn() -> None:
    """Statistics passed to two crawlers that run one after the other add up the requests and the runtime of both."""
    statistics = Statistics.with_default_state()
    first_crawler = BasicCrawler(request_handler=AsyncMock(), statistics=statistics)
    second_crawler = BasicCrawler(request_handler=AsyncMock(), statistics=statistics)

    await first_crawler.run(['https://a.placeholder.com'])
    started_at = statistics.state.crawler_started_at
    first_runtime = statistics.state.crawler_runtime
    stats = await second_crawler.run(['https://b.placeholder.com'])

    assert stats.requests_succeeded == 2
    assert statistics.state.crawler_started_at == started_at
    assert statistics.state.accumulated_runtime == first_runtime


async def test_shared_stats_concurrent_raises() -> None:
    """Two crawlers can't run with the same statistics at the same time, since the first one has them entered."""
    statistics = Statistics.with_default_state()
    handler_started = asyncio.Event()
    release_handler = asyncio.Event()

    async def blocking_handler(_context: BasicCrawlingContext) -> None:
        handler_started.set()
        await release_handler.wait()

    first_crawler = BasicCrawler(request_handler=blocking_handler, statistics=statistics)
    second_crawler = BasicCrawler(request_handler=AsyncMock(), statistics=statistics)

    first_run = asyncio.create_task(first_crawler.run(['https://a.placeholder.com']))
    await handler_started.wait()

    with pytest.raises(RuntimeError, match='statistics of the crawler are already active'):
        await second_crawler.run(['https://b.placeholder.com'])

    release_handler.set()
    stats = await first_run

    assert stats.requests_succeeded == 1


async def test_shared_stats_started_together(monkeypatch: pytest.MonkeyPatch) -> None:
    """A crawler started while another crawler is still entering the shared statistics raises."""
    statistics = Statistics.with_default_state()
    entry_started = asyncio.Event()
    release_entry = asyncio.Event()
    initialize = statistics._state.initialize

    async def hold_first_initialize() -> StatisticsState:
        # Only the first entry waits, so that an unblocked second entry finishes instead of hanging the test.
        if not entry_started.is_set():
            entry_started.set()
            await release_entry.wait()
        return await initialize()

    monkeypatch.setattr(statistics._state, 'initialize', AsyncMock(side_effect=hold_first_initialize))
    first_crawler = BasicCrawler(request_handler=AsyncMock(), statistics=statistics)
    second_crawler = BasicCrawler(request_handler=AsyncMock(), statistics=statistics)

    first_run = asyncio.create_task(first_crawler.run(['https://a.placeholder.com']))
    await entry_started.wait()

    # The first entry makes the statistics active before its first await, so the second crawler stops in `run()`.
    with pytest.raises(RuntimeError, match='statistics of the crawler are already active'):
        await second_crawler.run(['https://b.placeholder.com'])

    release_entry.set()
    stats = await first_run

    assert stats.requests_succeeded == 1
    assert not statistics.active


async def test_run_after_failed_exit(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed exit of an object the crawler built doesn't keep it active, so the next run works."""
    monkeypatch.setattr(ImpitHttpClient, 'cleanup', AsyncMock(side_effect=[RuntimeError('cleanup failed'), None]))
    handler = AsyncMock()
    crawler = BasicCrawler(request_handler=handler)

    with pytest.raises(RuntimeError, match='cleanup failed'):
        await crawler.run(['https://a.placeholder.com'])

    await crawler.run(['https://b.placeholder.com'])

    assert handler.await_count == 2


async def test_run_rejects_entered_stats() -> None:
    """Statistics the caller entered make `run()` raise, since the crawler enters them itself."""
    async with Statistics.with_default_state() as statistics:
        crawler = BasicCrawler(request_handler=AsyncMock(), statistics=statistics)

        with pytest.raises(RuntimeError, match='statistics of the crawler are already active'):
            await crawler.run(['https://a.placeholder.com'])


async def test_repeated_run_keeps_sessions() -> None:
    """A repeated `run()` keeps the sessions of a persisted session pool passed to the crawler, and leaves it open."""
    async with SessionPool(max_pool_size=1, persistence_enabled=True) as session_pool:
        session = await session_pool.get_session()
        crawler = BasicCrawler(request_handler=AsyncMock(), session_pool=session_pool)

        await crawler.run(['https://a.placeholder.com'])
        await crawler.run(['https://b.placeholder.com'])

        assert set(session_pool.get_state(as_dict=False).sessions) == {session.id}
        assert session_pool.active


async def test_repeated_run_keeps_own_pool() -> None:
    """A repeated `run()` keeps the sessions of the session pool the crawler built, since it continues the crawl."""
    crawler = BasicCrawler()
    pool_session_ids = list[set[str]]()

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        session_pool = cast('SessionPool', crawler._session_pool)
        pool_session_ids.append(set(session_pool.get_state(as_dict=False).sessions))

    await crawler.run(['https://a.placeholder.com'])
    await crawler.run(['https://b.placeholder.com'])

    first_run_ids, second_run_ids = pool_session_ids
    assert first_run_ids <= second_run_ids


async def test_run_needs_entered_session_pool() -> None:
    """A session pool passed to the crawler has to be entered before the crawler runs."""
    session_pool = SessionPool()
    crawler = BasicCrawler(request_handler=AsyncMock(), session_pool=session_pool)

    with pytest.raises(RuntimeError, match='SessionPool passed to the crawler is not active'):
        await crawler.run(['https://a.placeholder.com'])

    async with session_pool:
        stats = await crawler.run(['https://a.placeholder.com'])

    assert stats.requests_succeeded == 1


async def test_run_needs_entered_http_client() -> None:
    """An HTTP client passed to the crawler has to be entered before the crawler runs."""
    http_client = ImpitHttpClient()
    crawler = BasicCrawler(request_handler=AsyncMock(), http_client=http_client)

    with pytest.raises(RuntimeError, match='ImpitHttpClient passed to the crawler is not active'):
        await crawler.run(['https://a.placeholder.com'])


async def test_passed_http_client_left_open() -> None:
    """The crawler doesn't close an HTTP client passed to it."""
    http_client = ImpitHttpClient()
    crawler = BasicCrawler(request_handler=AsyncMock(), http_client=http_client)

    async with http_client:
        await crawler.run(['https://a.placeholder.com'])
        assert http_client.active


def test_default_http_client_sized_to_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    """The default HTTP client keeps as many clients as the session pool keeps sessions."""
    http_client_class = Mock(wraps=ImpitHttpClient)
    monkeypatch.setattr(sys.modules[BasicCrawler.__module__], 'ImpitHttpClient', http_client_class)

    BasicCrawler(session_pool=SessionPool(max_pool_size=5))

    http_client_class.assert_called_once_with(client_cache_size=5)


def test_crawler_log() -> None:
    crawler = BasicCrawler()
    assert isinstance(crawler.log, logging.Logger)
    crawler.log.info('Test log message')


def test_default_logger_named_after_crawler_class() -> None:
    """The default crawler logger is `crawlee.crawlers.<class name>`, so it sits under the `crawlee` logger."""
    assert BasicCrawler().log.name == 'crawlee.crawlers.BasicCrawler'


async def test_crawler_logs_to_given_logger(caplog: pytest.LogCaptureFixture) -> None:
    """A crawler given a `logger` logs its own records and the autoscaled pool's records under that logger."""
    logger = logging.getLogger('tests.crawler_logs_to_given_logger')
    crawler = BasicCrawler(logger=logger)
    assert crawler.log is logger

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        await crawler.run([])

    logger_names = {record.name for record in caplog.records}
    assert logger.name in logger_names
    assert f'{logger.name}.autoscaled_pool' in logger_names


def test_configure_logging_preserves_host_app_root_handlers() -> None:
    """Constructing a crawler must not remove handlers installed on the root logger by the host application."""
    root_logger = logging.getLogger()
    host_handler = logging.NullHandler()
    root_logger.addHandler(host_handler)

    try:
        BasicCrawler()
        assert host_handler in root_logger.handlers
        # The host-configured root logger must not gain Crawlee's own handler either.
        assert not any(isinstance(handler.formatter, CrawleeLogFormatter) for handler in root_logger.handlers)
    finally:
        root_logger.removeHandler(host_handler)


def test_configure_logging_sets_up_unconfigured_root_logger() -> None:
    """A crawler sets up a root logger without handlers, at the log level of the crawler's configuration."""
    root_logger = logging.getLogger()
    saved_handlers = root_logger.handlers[:]
    saved_level = root_logger.level
    for handler in saved_handlers:
        root_logger.removeHandler(handler)

    try:
        BasicCrawler(configuration=Configuration(log_level='ERROR'))
        assert any(isinstance(handler.formatter, CrawleeLogFormatter) for handler in root_logger.handlers)
        assert root_logger.level == logging.ERROR
    finally:
        for handler in root_logger.handlers[:]:
            root_logger.removeHandler(handler)
        for handler in saved_handlers:
            root_logger.addHandler(handler)
        root_logger.setLevel(saved_level)


async def test_consecutive_runs_recrawl_after_purge() -> None:
    """Purging the request manager between runs lets the same requests be crawled again."""
    crawler = BasicCrawler()
    visit = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visit(context.request.url)

    for _ in range(3):
        await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com'])
        request_manager = await crawler.get_request_manager()
        await request_manager.purge()

    counter = Counter(args[0][0] for args in visit.call_args_list)
    assert counter == {
        'https://a.placeholder.com': 3,
        'https://b.placeholder.com': 3,
        'https://c.placeholder.com': 3,
    }


async def test_consecutive_runs_do_not_purge_named_request_queue() -> None:
    """A second `run()` must not purge a user-supplied named request queue, as named storages persist across runs."""
    queue = await RequestQueue.open(name='persistent-queue')
    crawler = BasicCrawler(request_manager=queue)
    visited = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)

    await crawler.run(['https://a.placeholder.com'])

    # Simulate new work added to the persistent queue between runs.
    await queue.add_request('https://b.placeholder.com')
    await crawler.run()

    assert visited == ['https://a.placeholder.com', 'https://b.placeholder.com']


async def test_consecutive_runs_do_not_purge_named_queue_wrapped_in_throttling_manager() -> None:
    """A second `run()` must not purge a named request queue wrapped in a `ThrottlingRequestManager`."""
    queue = await RequestQueue.open(name='persistent-queue')
    throttler = ThrottlingRequestManager(inner=queue, domains=[], request_manager_opener=RequestQueue.open)
    crawler = BasicCrawler(request_manager=throttler)
    visited = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)

    await crawler.run(['https://a.placeholder.com'])

    # Simulate new work added to the persistent queue between runs.
    await queue.add_request('https://b.placeholder.com')
    await crawler.run()

    assert visited == ['https://a.placeholder.com', 'https://b.placeholder.com']


async def test_repeated_run_over_throttling_manager_does_not_recrawl() -> None:
    """A second `run()` over a `ThrottlingRequestManager` doesn't crawl a request its domain queue already handled."""
    throttler = ThrottlingRequestManager(
        inner=await RequestQueue.open(), domains=['a.placeholder.com'], request_manager_opener=RequestQueue.open
    )
    crawler = BasicCrawler(request_manager=throttler)
    visited = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)

    await crawler.run(['https://a.placeholder.com'])
    await crawler.run(['https://a.placeholder.com'])

    assert visited == ['https://a.placeholder.com']


def processed_no_requests_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    """Return the logged warnings about a crawl that processed no requests."""
    return [record.message for record in caplog.records if 'processed no requests' in record.message]


async def test_repeated_run_over_handled_requests_warns_once(caplog: pytest.LogCaptureFixture) -> None:
    """A repeated run over requests that are all handled warns once, explaining how to crawl them again."""
    crawler = BasicCrawler()
    handler = AsyncMock()
    crawler.router.default_handler(handler)

    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            await crawler.run(['https://a.placeholder.com'])

    handler.assert_awaited_once()
    warnings = processed_no_requests_warnings(caplog)
    assert len(warnings) == 1
    assert 'holds 1 request,' in warnings[0]


async def test_crawler_over_exhausted_queue_warns(caplog: pytest.LogCaptureFixture) -> None:
    """A second crawler over a queue that another crawler worked through warns that it processed nothing."""
    queue = await RequestQueue.open()
    first_crawler = BasicCrawler(request_manager=queue)
    first_crawler.router.default_handler(AsyncMock())
    await first_crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com'])

    second_crawler = BasicCrawler(request_manager=queue)
    second_crawler.router.default_handler(AsyncMock())
    with caplog.at_level(logging.WARNING):
        await second_crawler.run()

    warnings = processed_no_requests_warnings(caplog)
    assert len(warnings) == 1
    assert 'holds 2 requests,' in warnings[0]


async def test_run_past_crawl_limit_does_not_warn(caplog: pytest.LogCaptureFixture) -> None:
    """A repeated run that starts with `max_requests_per_crawl` reached doesn't suggest purging the queue."""
    crawler = BasicCrawler(request_handler=AsyncMock(), max_requests_per_crawl=1)
    await crawler.run(['https://a.placeholder.com'])

    with caplog.at_level(logging.WARNING):
        await crawler.run(['https://b.placeholder.com'])

    assert processed_no_requests_warnings(caplog) == []


async def test_run_with_nothing_to_crawl_does_not_warn(caplog: pytest.LogCaptureFixture) -> None:
    """A run over an empty queue processes nothing without warning."""
    crawler = BasicCrawler()

    with caplog.at_level(logging.WARNING):
        await crawler.run()

    assert processed_no_requests_warnings(caplog) == []


async def test_failed_request_counts_as_handled_for_a_repeated_run(caplog: pytest.LogCaptureFixture) -> None:
    """A request that failed isn't crawled again by a repeated run, which warns instead."""
    crawler = BasicCrawler(max_request_retries=0)
    handler = AsyncMock(side_effect=RuntimeError('Handler failed'))
    crawler.router.default_handler(handler)

    with caplog.at_level(logging.WARNING):
        first_stats = await crawler.run(['https://a.placeholder.com'])
        assert first_stats.requests_failed == 1
        assert processed_no_requests_warnings(caplog) == []

        await crawler.run(['https://a.placeholder.com'])

    handler.assert_awaited_once()
    assert len(processed_no_requests_warnings(caplog)) == 1


async def test_handled_count_error_does_not_fail_the_run(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A request manager that fails to report its handled count doesn't fail the run, which then doesn't warn."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue)
    crawler.router.default_handler(AsyncMock())
    first_stats = await crawler.run(['https://a.placeholder.com'])

    get_handled_count = AsyncMock(side_effect=RuntimeError('Handled count unavailable'))
    monkeypatch.setattr(queue, 'get_handled_count', get_handled_count)
    with caplog.at_level(logging.WARNING):
        stats = await crawler.run(['https://a.placeholder.com'])

    assert stats.requests_total == first_stats.requests_total
    get_handled_count.assert_awaited_once()
    assert processed_no_requests_warnings(caplog) == []


@pytest.mark.parametrize(
    ('method_name', 'skip'),
    [
        pytest.param('_is_allowed_based_on_robots_txt_file', AsyncMock(return_value=False), id='robots-disallowed'),
        pytest.param(
            '_run_request_handler', AsyncMock(side_effect=ContextPipelineInterruptedError), id='pipeline-interrupted'
        ),
    ],
)
async def test_run_that_only_skips_requests_does_not_warn(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    skip: AsyncMock,
) -> None:
    """A run that only skips requests marks them handled without warning that it processed nothing."""
    queue = await RequestQueue.open()
    await queue.add_request('https://a.placeholder.com')
    crawler = BasicCrawler(request_manager=queue)
    crawler.router.default_handler(AsyncMock())
    monkeypatch.setattr(crawler, method_name, skip)

    with caplog.at_level(logging.WARNING):
        stats = await crawler.run()

    assert stats.requests_total == 0
    assert await queue.get_handled_count() == 1
    assert processed_no_requests_warnings(caplog) == []


async def test_aborted_crawl_with_pending_requests_does_not_warn(caplog: pytest.LogCaptureFixture) -> None:
    """A crawl aborted before it processed anything doesn't warn while the aborted request is still pending."""
    crawler = BasicCrawler(
        abort_on_error=True,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
    )
    handler = AsyncMock(side_effect=[None, RuntimeError('Handler failed')])
    crawler.router.default_handler(handler)
    first_stats = await crawler.run(['https://a.placeholder.com'])

    with caplog.at_level(logging.WARNING):
        stats = await crawler.run(['https://b.placeholder.com'])

    assert stats.requests_total == first_stats.requests_total
    assert processed_no_requests_warnings(caplog) == []


async def test_handled_count_not_read_when_requests_were_processed(monkeypatch: pytest.MonkeyPatch) -> None:
    """A run that processed requests doesn't ask the request manager for its handled count."""
    queue = await RequestQueue.open()
    get_handled_count = AsyncMock(wraps=queue.get_handled_count)
    monkeypatch.setattr(queue, 'get_handled_count', get_handled_count)
    crawler = BasicCrawler(request_manager=queue)
    crawler.router.default_handler(AsyncMock())

    await crawler.run(['https://a.placeholder.com'])

    get_handled_count.assert_not_awaited()


@pytest.mark.skipif(os.name == 'nt' and 'CI' in os.environ, reason='Skipped in Windows CI')
@pytest.mark.parametrize(
    ('statistics_log_format'),
    [
        pytest.param('table', id='with-table-for-logs'),
        pytest.param('inline', id='with-inline-logs'),
    ],
)
async def test_logs_final_statistics(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, statistics_log_format: Literal['table', 'inline']
) -> None:
    # Set the log level to INFO to capture the final statistics log.
    caplog.set_level(logging.INFO)

    crawler = BasicCrawler(configure_logging=False, statistics_log_format=statistics_log_format)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.push_data({'something': 'something'})

    fake_statistics = FinalStatistics(
        requests_succeeded=4,
        requests_failed=33,
        retry_histogram=[1, 4, 8],
        request_avg_failed_duration=timedelta(seconds=99),
        request_avg_succeeded_duration=timedelta(milliseconds=483),
        requests_succeeded_per_minute=0.33,
        requests_failed_per_minute=0.1,
        request_total_duration=timedelta(minutes=12),
        requests_total=37,
        crawler_runtime=timedelta(minutes=5),
    )

    monkeypatch.setattr(crawler._statistics, 'calculate', lambda: fake_statistics)

    result = await crawler.run()
    assert result is fake_statistics

    final_statistics = next(
        (record for record in caplog.records if record.getMessage().startswith('Final')),
        None,
    )

    assert final_statistics is not None
    if statistics_log_format == 'table':
        # Map the box-drawing border to ASCII, so the expected table stays readable in ASCII source.
        border_to_ascii = str.maketrans(dict.fromkeys(BORDER.values(), '+') | {BORDER['H']: '-', BORDER['V']: '|'})
        table_lines = [line.translate(border_to_ascii) for line in final_statistics.getMessage().splitlines()]
        assert table_lines == [
            'Final request statistics:',
            '+--------------------------------+------------+',
            '| requests_succeeded             | 4          |',
            '| requests_failed                | 33         |',
            '| retry_histogram                | [1, 4, 8]  |',
            '| request_avg_failed_duration    | 1min 39.0s |',
            '| request_avg_succeeded_duration | 483.0ms    |',
            '| requests_succeeded_per_minute  | 0.33       |',
            '| requests_failed_per_minute     | 0.1        |',
            '| request_total_duration         | 12min      |',
            '| requests_total                 | 37         |',
            '| crawler_runtime                | 5min       |',
            '+--------------------------------+------------+',
        ]
    else:
        assert final_statistics.getMessage() == 'Final request statistics:'

        # `extra` parameters are not defined on `LogRecord`, so we cast to `Any` to access them.
        record = cast('Any', final_statistics)

        assert record.requests_succeeded == 4
        assert record.requests_failed == 33
        assert record.retry_histogram == [1, 4, 8]
        assert record.request_avg_failed_duration == 99.0
        assert record.request_avg_succeeded_duration == 0.483
        assert record.requests_succeeded_per_minute == 0.33
        assert record.requests_failed_per_minute == 0.1
        assert record.request_total_duration == 720.0
        assert record.requests_total == 37
        assert record.crawler_runtime == 300.0


async def test_crawler_manual_stop() -> None:
    """Test that no new requests are handled after crawler.stop() is called."""
    start_urls = [
        'http://test.io/1',
        'http://test.io/2',
        'http://test.io/3',
    ]
    processed_urls = []

    # Set max_concurrency to 1 to ensure testing urls are visited one by one in order.
    crawler = BasicCrawler(concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1))

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        processed_urls.append(context.request.url)
        if context.request.url == start_urls[1]:
            crawler.stop()

    stats = await crawler.run(start_urls)

    # Verify that only 2 out of the 3 provided URLs were made
    assert len(processed_urls) == 2
    assert stats.requests_total == 2
    assert stats.requests_succeeded == 2


async def test_crawler_multiple_stops_in_parallel() -> None:
    """Test that no new requests are handled after crawler.stop() is called, but ongoing requests can still finish."""

    start_urls = [
        'http://test.io/1',
        'http://test.io/2',
        'http://test.io/3',
    ]
    processed_urls = []

    # Set concurrency to 2 so two URLs are visited in parallel. An overloaded system still runs `min_concurrency` tasks,
    # so this holds on a busy machine too.
    crawler = BasicCrawler(
        concurrency_settings=ConcurrencySettings(min_concurrency=2, desired_concurrency=2, max_concurrency=2)
    )

    both_handlers_started = asyncio.Barrier(2)
    only_one_handler_at_a_time = asyncio.Semaphore(1)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await both_handlers_started.wait()  # Block until both handlers are started.

        async with only_one_handler_at_a_time:
            # Reliably create situation where one handler called `crawler.stop()`, while other handler is still running.
            crawler.stop(reason=f'Stop called on {context.request.url}')
            processed_urls.append(context.request.url)

    stats = await crawler.run(start_urls)

    # Verify that only 2 out of the 3 provided URLs were made
    assert len(processed_urls) == 2
    assert stats.requests_total == 2
    assert stats.requests_succeeded == 2


async def test_stop_logged_once(caplog: pytest.LogCaptureFixture) -> None:
    """The stop is logged once, while the requests in flight still finish one by one."""
    start_urls = [f'https://placeholder.com/{i}' for i in range(3)]
    crawler = BasicCrawler(
        concurrency_settings=ConcurrencySettings(min_concurrency=3, desired_concurrency=3, max_concurrency=3),
        max_requests_per_crawl=1,
    )

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        # Finish one by one, so that the crawler is asked for new requests several times after the limit is reached.
        await asyncio.sleep(0.05 * start_urls.index(context.request.url))

    # Added past the crawler, which would leave out the requests over `max_requests_per_crawl`.
    request_manager = await crawler.get_request_manager()
    await request_manager.add_requests(start_urls)
    with caplog.at_level(logging.INFO, logger='crawlee'):
        await crawler.run()

    assert caplog.text.count('Crawler.stop() was called') == 1
    assert caplog.text.count('No new requests are allowed') == 1


async def test_stop_applies_to_one_run(caplog: pytest.LogCaptureFixture) -> None:
    """A stop ends only the run it was called in, so the next run crawls and logs its own stop."""
    crawler = BasicCrawler(concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1))
    handled_urls = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        handled_urls.append(context.request.url)
        crawler.stop()

    with caplog.at_level(logging.INFO, logger='crawlee'):
        await crawler.run(['https://a.placeholder.com'])
        await crawler.run(['https://b.placeholder.com'])

    assert handled_urls == ['https://a.placeholder.com', 'https://b.placeholder.com']
    assert caplog.text.count('No new requests are allowed') == 2


async def test_stop_before_run_starts() -> None:
    """A stop called right after scheduling `run` as a task applies to that run."""
    crawler = BasicCrawler(keep_alive=True, request_handler=AsyncMock())

    run_task = asyncio.create_task(crawler.run())
    crawler.stop()

    await asyncio.wait_for(run_task, timeout=10)


async def test_stop_between_runs() -> None:
    """A stop called between runs ends the next run and doesn't affect the one after it."""
    handler = AsyncMock()
    crawler = BasicCrawler(request_handler=handler)
    await crawler.run()

    crawler.stop()
    await crawler.run(['https://a.placeholder.com'])
    handler.assert_not_called()

    await crawler.run()
    handler.assert_called_once()


async def test_run_while_running() -> None:
    """A second `run` call raises and leaves the run in progress going."""
    crawler = BasicCrawler(keep_alive=True, request_handler=AsyncMock())

    run_task = asyncio.create_task(crawler.run())
    await asyncio.sleep(0)

    with pytest.raises(RuntimeError, match='already running'):
        await crawler.run()

    assert not run_task.done()

    crawler.stop()
    await asyncio.wait_for(run_task, timeout=10)


async def test_pause_holds_requests_until_resume() -> None:
    """`pause()` waits for the request in progress, and the paused run starts nothing new until `resume()`."""
    crawler = BasicCrawler(concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1))
    started = asyncio.Event()
    release = asyncio.Event()
    visited = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)
        started.set()
        await release.wait()

    urls = ['https://a.placeholder.com', 'https://b.placeholder.com']
    run_task = asyncio.create_task(crawler.run(urls))
    await asyncio.wait_for(started.wait(), timeout=30)

    pause_task = asyncio.create_task(crawler.pause())
    await asyncio.sleep(0)
    assert not pause_task.done()

    release.set()
    await asyncio.wait_for(pause_task, timeout=30)

    # Give a pause that doesn't hold the task loop the chance to start the next request.
    await asyncio.sleep(0.1)
    assert visited == urls[:1]
    assert not run_task.done()

    crawler.resume()
    await asyncio.wait_for(run_task, timeout=30)

    assert visited == urls


async def test_stop_ends_paused_run() -> None:
    """`stop()` ends a paused run without waiting for `resume()` and starts no new request."""
    crawler = BasicCrawler(concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1))
    started = asyncio.Event()
    release = asyncio.Event()
    visited = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)
        started.set()
        await release.wait()

    urls = ['https://a.placeholder.com', 'https://b.placeholder.com']
    run_task = asyncio.create_task(crawler.run(urls))
    await asyncio.wait_for(started.wait(), timeout=30)

    pause_task = asyncio.create_task(crawler.pause())
    await asyncio.sleep(0)
    release.set()
    await asyncio.wait_for(pause_task, timeout=30)

    crawler.stop()
    await asyncio.wait_for(run_task, timeout=30)

    assert visited == urls[:1]


async def test_pause_after_stop_ends_run() -> None:
    """`pause()` after `stop()` waits for the request in progress, and the run still ends."""
    crawler = BasicCrawler(concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1))
    started = asyncio.Event()
    release = asyncio.Event()
    visited = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)
        started.set()
        await release.wait()

    urls = ['https://a.placeholder.com', 'https://b.placeholder.com']
    run_task = asyncio.create_task(crawler.run(urls))
    await asyncio.wait_for(started.wait(), timeout=30)

    crawler.stop()
    pause_task = asyncio.create_task(crawler.pause())
    await asyncio.sleep(0)
    assert not pause_task.done()

    release.set()
    await asyncio.wait_for(pause_task, timeout=30)
    await asyncio.wait_for(run_task, timeout=30)

    assert visited == urls[:1]


async def test_pause_timeout_after_stop_ends_run() -> None:
    """`pause()` after `stop()` that times out still lets the run end once the request in progress finishes."""
    crawler = BasicCrawler(concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1))
    started = asyncio.Event()
    release = asyncio.Event()
    visited = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)
        started.set()
        await release.wait()

    urls = ['https://a.placeholder.com', 'https://b.placeholder.com']
    run_task = asyncio.create_task(crawler.run(urls))
    await asyncio.wait_for(started.wait(), timeout=30)

    crawler.stop()
    with pytest.raises(TimeoutError):
        await crawler.pause(timeout=timedelta(milliseconds=50))

    release.set()
    await asyncio.wait_for(run_task, timeout=30)

    assert visited == urls[:1]


async def test_migration_after_stop_ends_run() -> None:
    """A migration after `stop()` still lets the run end once the request in progress finishes."""
    crawler = BasicCrawler(concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1))
    started = asyncio.Event()
    release = asyncio.Event()
    visited = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)
        started.set()
        await release.wait()

    urls = ['https://a.placeholder.com', 'https://b.placeholder.com']
    run_task = asyncio.create_task(crawler.run(urls))
    await asyncio.wait_for(started.wait(), timeout=30)

    crawler.stop()
    event_manager = service_locator.get_event_manager()
    event_manager.emit(event=Event.MIGRATING, event_data=EventMigratingData())
    await asyncio.sleep(0)

    release.set()
    await event_manager.wait_for_all_listeners_to_complete()
    await asyncio.wait_for(run_task, timeout=30)

    assert visited == urls[:1]


async def test_abort_on_error_ends_paused_run() -> None:
    """A request that fails with `abort_on_error` on a paused crawler ends the run without `resume()`."""
    crawler = BasicCrawler(
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        abort_on_error=True,
    )
    started = asyncio.Event()
    release = asyncio.Event()
    visited = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)
        started.set()
        await release.wait()
        raise RuntimeError('Request failed')

    urls = ['https://a.placeholder.com', 'https://b.placeholder.com']
    run_task = asyncio.create_task(crawler.run(urls))
    await asyncio.wait_for(started.wait(), timeout=30)

    # The pause gives up on the request in progress, so the request fails while the crawler is already paused.
    with pytest.raises(TimeoutError):
        await crawler.pause(timeout=timedelta(milliseconds=50))

    release.set()
    await asyncio.wait_for(run_task, timeout=30)

    assert visited == urls[:1]


async def test_pause_after_abort_on_error_ends_run() -> None:
    """`pause()` after a request fails with `abort_on_error` waits for the request in progress, and the run ends."""
    crawler = BasicCrawler(
        # An overloaded system still runs `min_concurrency` tasks, so the second request starts on a busy machine too.
        concurrency_settings=ConcurrencySettings(min_concurrency=2, desired_concurrency=2, max_concurrency=2),
        abort_on_error=True,
        max_request_retries=0,
    )
    second_started = asyncio.Event()
    release = asyncio.Event()
    visited = list[str]()
    failed_request_handler = AsyncMock()
    crawler.failed_request_handler(failed_request_handler)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)

        # The first request fails only once the second one is in progress, so that `pause()` has a request to wait for.
        if len(visited) == 1:
            await second_started.wait()
            raise RuntimeError('Request failed')

        second_started.set()
        await release.wait()

    urls = ['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com']
    run_task = asyncio.create_task(crawler.run(urls))
    assert await poll_until_condition(lambda: failed_request_handler.await_count == 1, timeout=30)

    pause_task = asyncio.create_task(crawler.pause())
    await asyncio.sleep(0)
    assert not pause_task.done()

    release.set()
    await asyncio.wait_for(pause_task, timeout=30)
    await asyncio.wait_for(run_task, timeout=30)

    assert len(visited) == 2


async def test_pause_and_resume_before_run_warn(caplog: pytest.LogCaptureFixture) -> None:
    """`pause()` and `resume()` before a run only log a warning."""
    crawler = BasicCrawler()

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        await crawler.pause()
        crawler.resume()

    assert 'Cannot pause a crawler that is not dispatching requests.' in caplog.text
    assert 'Cannot resume a crawler that is not dispatching requests.' in caplog.text


async def test_pause_and_resume_after_run_warn(caplog: pytest.LogCaptureFixture) -> None:
    """`pause()` and `resume()` on a crawler whose run has finished only log a warning."""
    crawler = BasicCrawler(request_handler=AsyncMock())
    await crawler.run(['https://a.placeholder.com'])

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        await crawler.pause()
        crawler.resume()

    assert 'Cannot pause a crawler that is not dispatching requests.' in caplog.text
    assert 'Cannot resume a crawler that is not dispatching requests.' in caplog.text


@pytest.mark.parametrize(
    ('event', 'event_data'),
    [
        pytest.param(Event.MIGRATING, EventMigratingData(), id='migrating'),
        pytest.param(Event.ABORTING, EventAbortingData(), id='aborting'),
    ],
)
async def test_migration_pauses_crawl_and_persists_statistics(
    event: Event, event_data: EventMigratingData | EventAbortingData
) -> None:
    """A migration or an abort pauses the crawl and persists the statistics once the request in progress finishes."""
    crawler = BasicCrawler(concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1))
    started = asyncio.Event()
    release = asyncio.Event()
    visited = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)
        started.set()
        await release.wait()

    urls = ['https://a.placeholder.com', 'https://b.placeholder.com']
    run_task = asyncio.create_task(crawler.run(urls))
    await asyncio.wait_for(started.wait(), timeout=30)

    succeeded_when_persisted = list[int]()
    persist_state = AsyncMock(
        side_effect=lambda: succeeded_when_persisted.append(crawler.statistics.state.requests_succeeded)
    )
    event_manager = service_locator.get_event_manager()

    with patch.object(crawler.statistics, 'persist_state', persist_state):
        event_manager.emit(event=event, event_data=event_data)
        await asyncio.sleep(0)
        persist_state.assert_not_called()

        release.set()
        await event_manager.wait_for_all_listeners_to_complete()

    assert succeeded_when_persisted == [1]
    assert visited == urls[:1]

    crawler.resume()
    await asyncio.wait_for(run_task, timeout=30)


async def test_migration_timeout_logs_error(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """A migration that the request in progress outlasts logs an error."""
    monkeypatch.setattr(BasicCrawler, '_SAFE_MIGRATION_WAIT', timedelta(milliseconds=50))
    crawler = BasicCrawler(concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1))
    started = asyncio.Event()
    release = asyncio.Event()

    @crawler.router.default_handler
    async def handler(_: BasicCrawlingContext) -> None:
        started.set()
        await release.wait()

    run_task = asyncio.create_task(crawler.run(['https://a.placeholder.com']))
    await asyncio.wait_for(started.wait(), timeout=30)

    event_manager = service_locator.get_event_manager()
    with caplog.at_level(logging.ERROR, logger='crawlee'):
        event_manager.emit(event=Event.MIGRATING, event_data=EventMigratingData())
        await event_manager.wait_for_all_listeners_to_complete()

    assert 'some requests did not finish in time' in caplog.text

    release.set()
    crawler.resume()
    await asyncio.wait_for(run_task, timeout=30)


@pytest.mark.parametrize(
    ('event', 'event_data'),
    [
        pytest.param(Event.MIGRATING, EventMigratingData(), id='migrating'),
        pytest.param(Event.ABORTING, EventAbortingData(), id='aborting'),
    ],
)
async def test_run_stops_listening_for_migration(
    event: Event, event_data: EventMigratingData | EventAbortingData
) -> None:
    """Once `run()` returns, a migration or an abort no longer reaches the crawler."""
    event_manager = service_locator.get_event_manager()
    crawler = BasicCrawler(request_handler=AsyncMock())

    await crawler.run(['https://a.placeholder.com'])

    with patch.object(crawler.statistics, 'persist_state') as persist_state:
        event_manager.emit(event=event, event_data=event_data)
        await event_manager.wait_for_all_listeners_to_complete()

    persist_state.assert_not_called()


async def test_services_no_side_effect_on_crawler_init() -> None:
    custom_configuration = Configuration()
    custom_storage_backend = MemoryStorageBackend()

    _ = BasicCrawler(
        configuration=custom_configuration,
        storage_backend=custom_storage_backend,
    )

    assert service_locator.get_configuration() is not custom_configuration
    assert service_locator.get_storage_backend() is not custom_storage_backend


async def test_crawler_uses_default_services() -> None:
    custom_configuration = Configuration()
    service_locator.set_configuration(custom_configuration)

    custom_event_manager = LocalEventManager.from_config(custom_configuration)
    service_locator.set_event_manager(custom_event_manager)

    custom_storage_backend = MemoryStorageBackend()
    service_locator.set_storage_backend(custom_storage_backend)

    basic_crawler = BasicCrawler()

    assert basic_crawler._service_locator.get_configuration() is custom_configuration
    assert basic_crawler._service_locator.get_event_manager() is custom_event_manager
    assert basic_crawler._service_locator.get_storage_backend() is custom_storage_backend


async def test_crawlers_share_event_manager() -> None:
    """Every crawler uses the event manager of the global service locator, whatever services it gets."""
    crawler = BasicCrawler(configuration=Configuration(), storage_backend=MemoryStorageBackend())

    assert crawler._service_locator.get_event_manager() is service_locator.get_event_manager()


async def test_event_manager_set_after_crawler_init() -> None:
    """Creating a crawler doesn't retrieve the event manager, so a custom one can still be registered afterwards."""
    crawler = BasicCrawler(request_handler=AsyncMock())
    custom_event_manager = LocalEventManager()

    service_locator.set_event_manager(custom_event_manager)

    assert crawler._service_locator.get_event_manager() is custom_event_manager


async def test_crawler_uses_default_storages(tmp_path: Path) -> None:
    configuration = Configuration(
        storage_dir=str(tmp_path),
        purge_on_start=True,
    )
    service_locator.set_configuration(configuration)

    dataset = await Dataset.open()
    kvs = await KeyValueStore.open()
    rq = await RequestQueue.open()

    crawler = BasicCrawler()

    assert dataset is await crawler.get_dataset()
    assert kvs is await crawler.get_key_value_store()
    assert rq is await crawler.get_request_manager()


async def test_crawler_can_use_other_storages(tmp_path: Path) -> None:
    configuration = Configuration(
        storage_dir=str(tmp_path),
        purge_on_start=True,
    )
    service_locator.set_configuration(configuration)

    dataset = await Dataset.open()
    kvs = await KeyValueStore.open()
    rq = await RequestQueue.open()

    crawler = BasicCrawler(storage_backend=MemoryStorageBackend())

    assert dataset is not await crawler.get_dataset()
    assert kvs is not await crawler.get_key_value_store()
    assert rq is not await crawler.get_request_manager()


async def test_crawler_can_use_other_storages_of_same_type(tmp_path: Path) -> None:
    """Test that crawler can use non-global storage of the same type as global storage without conflicts"""
    a_path = tmp_path / 'a'
    b_path = tmp_path / 'b'
    a_path.mkdir()
    b_path.mkdir()
    expected_paths = {
        path / storage
        for path, storage in product({a_path, b_path}, {'datasets', 'key_value_stores', 'request_queues'})
    }

    configuration_a = Configuration(
        storage_dir=str(a_path),
        purge_on_start=True,
    )
    configuration_b = Configuration(
        storage_dir=str(b_path),
        purge_on_start=True,
    )

    # Set global configuration
    service_locator.set_configuration(configuration_a)
    service_locator.set_storage_backend(FileSystemStorageBackend())
    # Create storages based on the global services
    dataset = await Dataset.open()
    kvs = await KeyValueStore.open()
    rq = await RequestQueue.open()

    # Set the crawler to use different storage backend
    crawler = BasicCrawler(storage_backend=FileSystemStorageBackend(), configuration=configuration_b)

    # Assert that the storages are different
    assert dataset is not await crawler.get_dataset()
    assert kvs is not await crawler.get_key_value_store()
    assert rq is not await crawler.get_request_manager()

    # Assert that all storages exists on the filesystem
    for path in expected_paths:
        assert path.is_dir()


async def test_run_leaves_global_services_unset() -> None:
    """A run of a crawler with its own services leaves the global ones unset, so they can still be set."""
    crawler = BasicCrawler(configuration=Configuration(), storage_backend=MemoryStorageBackend())

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.push_data({'foo': 'bar'})

    await crawler.run(['https://does-not-matter.com'])

    service_locator.set_configuration(Configuration())
    service_locator.set_storage_backend(MemoryStorageBackend())


async def test_context_use_state_race_condition_in_handlers(key_value_store: KeyValueStore) -> None:
    """Two parallel handlers increment global variable obtained by `use_state` method.

    Result should be incremented by 2.
    Method `use_state` must be implemented in a way that prevents race conditions in such scenario."""
    # An overloaded system still runs `min_concurrency` tasks, so both handlers run in parallel on a busy machine too.
    crawler = BasicCrawler(
        concurrency_settings=ConcurrencySettings(min_concurrency=2, desired_concurrency=2, max_concurrency=2)
    )
    store = await crawler.get_key_value_store()
    await store.set_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_0', {'counter': 0})
    handler_barrier = asyncio.Barrier(2)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        state = cast('dict[str, int]', await context.use_state())
        await handler_barrier.wait()  # Block until both handlers get the state.
        state['counter'] += 1
        await handler_barrier.wait()  # Block until both handlers increment the state.

    await crawler.run(['https://crawlee.dev/', 'https://crawlee.dev/docs/quick-start'])

    store = await crawler.get_key_value_store()
    # Ensure that local state is pushed back to kvs.
    await store.persist_autosaved_values()
    assert (await store.get_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_0'))['counter'] == 2


@pytest.mark.run_alone
@pytest.mark.flaky(
    reruns=3, reason='Test is flaky on Windows and MacOS, see https://github.com/apify/crawlee-python/issues/1652.'
)
@pytest.mark.parametrize(
    'sleep_type',
    [
        pytest.param('async_sleep', id='async-sleep'),
        pytest.param(
            'sync_sleep',
            marks=pytest.mark.skip(reason='https://github.com/apify/crawlee-python/issues/908'),
            id='sync-sleep',
        ),
    ],
)
async def test_timeout_in_handler(sleep_type: str) -> None:
    """Test that timeout from request handler is treated the same way as exception thrown in request handler.

    Handler should be able to time out even if the code causing the timeout is blocking sync code.
    Crawler should attempt to retry it.
    This test creates situation where the request handler times out twice, on third retry it does not time out."""
    non_realtime_system_coefficient = 10
    handler_timeout = timedelta(seconds=1)
    max_request_retries = 3
    double_handler_timeout_s = handler_timeout.total_seconds() * 2
    handler_sleep = iter([double_handler_timeout_s, double_handler_timeout_s, 0])

    crawler = BasicCrawler(
        request_handler_timeout=handler_timeout,
        max_request_retries=max_request_retries,
        storage_backend=MemoryStorageBackend(),
    )

    mocked_handler_before_sleep = Mock()
    mocked_handler_after_sleep = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        mocked_handler_before_sleep()

        if sleep_type == 'async_sleep':
            await asyncio.sleep(next(handler_sleep))
        else:
            time.sleep(next(handler_sleep))  # noqa:ASYNC251  # Using blocking sleep in async function is the test.

        # This will not execute if timeout happens.
        mocked_handler_after_sleep()

    # Timeout in pytest, because previous implementation would run crawler until following:
    # "The request queue seems to be stuck for 300.0s, resetting internal state."
    async with asyncio.timeout(max_request_retries * double_handler_timeout_s * non_realtime_system_coefficient):
        await crawler.run(['https://a.placeholder.com'])

    assert crawler.statistics.state.requests_succeeded == 1
    assert mocked_handler_before_sleep.call_count == max_request_retries
    assert mocked_handler_after_sleep.call_count == 1


async def test_route_overrides_timeout() -> None:
    """Test that the timeout of a router handler replaces the one of the crawler for the requests it handles."""
    crawler = BasicCrawler(request_handler_timeout=timedelta(seconds=1), max_request_retries=0)
    failed_request_handler = Mock()

    @crawler.router.handler('LONG', request_handler_timeout=timedelta(seconds=10))
    async def long_handler(_context: BasicCrawlingContext) -> None:
        await asyncio.sleep(1.5)

    @crawler.router.handler('SHORT', request_handler_timeout=timedelta(seconds=0.2))
    async def short_handler(_context: BasicCrawlingContext) -> None:
        await asyncio.sleep(0.5)

    @crawler.failed_request_handler
    async def failed_handler(context: BasicCrawlingContext, error: Exception) -> None:
        failed_request_handler(context.request.label, str(error))

    stats = await crawler.run(
        [
            Request.from_url('https://a.placeholder.com', label='LONG'),
            Request.from_url('https://b.placeholder.com', label='SHORT'),
        ]
    )

    assert stats.requests_succeeded == 1
    failed_request_handler.assert_called_once_with('SHORT', 'Request handler timed out after 0.2 seconds')


async def test_extend_timeout_from_handler() -> None:
    """Test that `extend_timeout` lets the request handler run past its timeout."""
    crawler = BasicCrawler(request_handler_timeout=timedelta(seconds=0.5), max_request_retries=0)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.extend_timeout(timedelta(seconds=10))
        await asyncio.sleep(1)

    stats = await crawler.run(['https://a.placeholder.com'])

    assert stats.requests_succeeded == 1


async def test_message_counts_extension() -> None:
    """Test that the timeout message of an extended request handler states the extended timeout."""
    crawler = BasicCrawler(request_handler_timeout=timedelta(seconds=0.2), max_request_retries=0)
    failed_request_handler = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.extend_timeout(timedelta(seconds=0.2))
        await asyncio.sleep(1)

    @crawler.failed_request_handler
    async def failed_handler(_context: BasicCrawlingContext, error: Exception) -> None:
        failed_request_handler(str(error))

    await crawler.run(['https://a.placeholder.com'])

    failed_request_handler.assert_called_once_with('Request handler timed out after 0.4 seconds')


async def test_extend_timeout_from_middleware() -> None:
    """Test that `extend_timeout` from a router middleware extends the timeout of the request handler."""
    crawler = BasicCrawler(request_handler_timeout=timedelta(seconds=0.5), max_request_retries=0)

    @crawler.router.use
    async def middleware(context: BasicCrawlingContext) -> None:
        await context.extend_timeout(timedelta(seconds=10))

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        await asyncio.sleep(1)

    stats = await crawler.run(['https://a.placeholder.com'])

    assert stats.requests_succeeded == 1


async def test_extend_timeout_from_child_task() -> None:
    """Test that a task spawned by the request handler can extend the timeout of the handler."""
    crawler = BasicCrawler(request_handler_timeout=timedelta(seconds=0.5), max_request_retries=0)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        async def extend() -> None:
            await context.extend_timeout(timedelta(seconds=10))

        await asyncio.create_task(extend())
        await asyncio.sleep(1)

    stats = await crawler.run(['https://a.placeholder.com'])

    assert stats.requests_succeeded == 1


async def test_error_handler_extends_timeout() -> None:
    """Test that `extend_timeout` lets the error handler run past the timeout for handling a failure."""
    crawler = BasicCrawler(
        configuration=Configuration(internal_timeout=timedelta(seconds=1)),
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        max_request_retries=1,
    )
    error_handler_finished = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        if context.request.retry_count == 0:
            raise RuntimeError('First attempt fails')

    @crawler.error_handler
    async def error_handler(context: BasicCrawlingContext, _error: Exception) -> None:
        await context.extend_timeout(timedelta(seconds=10))
        await asyncio.sleep(1.5)
        error_handler_finished()

    stats = await crawler.run(['https://a.placeholder.com'])

    assert stats.requests_succeeded == 1
    error_handler_finished.assert_called_once()


async def test_extend_timeout_extends_lock() -> None:
    """Test that `extend_timeout` also extends the lock of the request in the request manager."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.extend_timeout(timedelta(seconds=10))

    with patch.object(queue, 'extend_request_processing_time', AsyncMock(return_value=True)) as extend_mock:
        await crawler.run(['https://a.placeholder.com'])

    extend_mock.assert_awaited_once_with(ANY, timedelta(seconds=10))
    [extend_call] = extend_mock.await_args_list
    assert extend_call.args[0].url == 'https://a.placeholder.com'


@pytest.mark.parametrize(
    'copy_context',
    [
        pytest.param(True, id='thread-with-context'),
        pytest.param(False, id='thread-without-context'),
    ],
)
async def test_extend_timeout_off_loop_raises(*, copy_context: bool) -> None:
    """Test that awaiting `extend_timeout` on another event loop raises, with or without the context of the request."""
    crawler = BasicCrawler(max_request_retries=0)
    extend_error = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        def extend_in_thread() -> None:
            try:
                asyncio.run(context.extend_timeout(timedelta(seconds=10)))
            except RuntimeError as error:
                extend_error(error)

        if copy_context:
            await asyncio.to_thread(extend_in_thread)
        else:
            # Unlike `asyncio.to_thread`, `run_in_executor` doesn't copy the context to the thread.
            await asyncio.get_running_loop().run_in_executor(None, extend_in_thread)

    await crawler.run(['https://a.placeholder.com'])

    extend_error.assert_called_once()


@pytest.mark.parametrize(
    'delta',
    [
        pytest.param(timedelta(0), id='zero'),
        pytest.param(timedelta(seconds=-1), id='negative'),
    ],
)
async def test_extend_rejects_non_positive(delta: timedelta) -> None:
    """Test that `extend_timeout` raises for a delta that isn't positive and leaves the request lock as it is."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue, max_request_retries=0)
    extend_error = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        try:
            await context.extend_timeout(delta)
        except ValueError as error:
            extend_error(error)

    with patch.object(queue, 'extend_request_processing_time', AsyncMock()) as extend_lock:
        await crawler.run(['https://a.placeholder.com'])

    extend_error.assert_called_once()
    extend_lock.assert_not_awaited()


async def test_lock_extension_failure_ignored() -> None:
    """Test that a failure to extend the lock of the request doesn't fail the request."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue, max_request_retries=0)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.extend_timeout(timedelta(seconds=10))

    with patch.object(queue, 'extend_request_processing_time', AsyncMock(side_effect=RuntimeError('Lock lost'))):
        stats = await crawler.run(['https://a.placeholder.com'])

    assert stats.requests_succeeded == 1


@pytest.mark.parametrize(
    ('crawler_timeout', 'route_timeout', 'expected_processing_time'),
    [
        pytest.param(timedelta(seconds=10), None, timedelta(minutes=1, seconds=10), id='crawler-timeout'),
        pytest.param(timedelta(minutes=2), timedelta(minutes=1), timedelta(minutes=3), id='shorter-route'),
        pytest.param(timedelta(seconds=10), timedelta(minutes=3), timedelta(minutes=4), id='longer-route'),
    ],
)
async def test_expected_processing_time(
    crawler_timeout: timedelta, route_timeout: timedelta | None, expected_processing_time: timedelta
) -> None:
    """Test that the lock time is the longest request handler timeout plus a minute for the error handling."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue, request_handler_timeout=crawler_timeout)

    @crawler.router.handler('SLOW', request_handler_timeout=route_timeout)
    async def slow_handler(_context: BasicCrawlingContext) -> None:
        pass

    @crawler.router.default_handler
    async def default_handler(_context: BasicCrawlingContext) -> None:
        pass

    with patch.object(queue, 'set_expected_request_processing_time', AsyncMock()) as set_mock:
        await crawler.run(['https://a.placeholder.com'])

    set_mock.assert_awaited_once_with(expected_processing_time)


@pytest.mark.parametrize(
    'route_timeout',
    [
        pytest.param(timedelta(days=2), id='over-a-day'),
        pytest.param(timedelta.max, id='timedelta-max'),
    ],
)
async def test_lock_time_capped_at_a_day(route_timeout: timedelta, caplog: pytest.LogCaptureFixture) -> None:
    """Test that the expected processing time is capped at a day, with one warning per crawler, for a longer route."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue)

    @crawler.router.handler('SLOW', request_handler_timeout=route_timeout)
    async def slow_handler(_context: BasicCrawlingContext) -> None:
        pass

    @crawler.router.default_handler
    async def default_handler(_context: BasicCrawlingContext) -> None:
        pass

    with (
        patch.object(queue, 'set_expected_request_processing_time', AsyncMock()) as set_mock,
        caplog.at_level(logging.WARNING),
    ):
        await crawler.run(['https://a.placeholder.com'])
        await crawler.run(['https://b.placeholder.com'])

    assert set_mock.await_args_list == [call(timedelta(days=1)), call(timedelta(days=1))]
    cap_warnings = [record for record in caplog.records if 'the longest time the crawler asks' in record.message]
    assert len(cap_warnings) == 1


async def test_router_set_after_empty_run() -> None:
    """Test that a router can still be set after a run without requests, which reads the router timeouts."""
    crawler = BasicCrawler()
    await crawler.run()

    router = Router[BasicCrawlingContext]()
    handler_call = Mock()

    @router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        handler_call(context.request.url)

    crawler.router = router
    await crawler.run(['https://a.placeholder.com'])

    handler_call.assert_called_once_with('https://a.placeholder.com')


async def test_late_route_extends_lock_time() -> None:
    """Test that a route registered after the request manager was opened counts towards the expected processing time."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue)
    await crawler.add_requests(['https://a.placeholder.com'])

    @crawler.router.handler('SLOW', request_handler_timeout=timedelta(minutes=10))
    async def slow_handler(_context: BasicCrawlingContext) -> None:
        pass

    @crawler.router.default_handler
    async def default_handler(_context: BasicCrawlingContext) -> None:
        pass

    with patch.object(queue, 'set_expected_request_processing_time', AsyncMock()) as set_mock:
        await crawler.run()

    set_mock.assert_awaited_once_with(timedelta(minutes=11))


async def test_nested_run_cannot_extend_outer() -> None:
    """Test that a crawler run from a request handler doesn't extend the timeout of that handler."""
    outer_crawler = BasicCrawler()
    inner_crawler = BasicCrawler()

    @inner_crawler.router.default_handler
    async def inner_handler(context: BasicCrawlingContext) -> None:
        await context.extend_timeout(timedelta(seconds=60))

    @outer_crawler.router.default_handler
    async def outer_handler(_context: BasicCrawlingContext) -> None:
        await inner_crawler.run(['https://b.placeholder.com'])

    with patch.object(SharedTimeout, '_extend', autospec=True, side_effect=SharedTimeout._extend) as extend:
        await outer_crawler.run(['https://a.placeholder.com'])

    # Only the timeout of the inner handler is extended, the outer one would be the second call.
    extend.assert_called_once()


async def test_nested_run_keeps_its_writes() -> None:
    """A crawler run from a request handler crawls its requests, and its writes stay when the outer request fails."""
    outer_crawler = BasicCrawler(max_request_retries=0)
    inner_crawler = BasicCrawler()

    @inner_crawler.router.default_handler
    async def inner_handler(context: BasicCrawlingContext) -> None:
        await context.push_data({'url': context.request.url}, dataset_name='inner')

    @outer_crawler.router.default_handler
    async def outer_handler(_context: BasicCrawlingContext) -> None:
        await inner_crawler.run(['https://b.placeholder.com'])
        raise RuntimeError('Outer handler failed')

    await outer_crawler.run(['https://a.placeholder.com'])

    dataset = await Dataset.open(name='inner')
    assert (await dataset.get_data()).items == [{'url': 'https://b.placeholder.com'}]


@pytest.mark.parametrize(
    ('keep_alive', 'max_requests_per_crawl', 'expected_handled_requests_count'),
    [
        pytest.param(True, 2, 2, id='keep-alive-2-requests'),
        pytest.param(True, 1, 1, id='keep-alive-max-requests-reached'),
        pytest.param(False, 2, 0, id='no-keep-alive-finished-early'),
    ],
)
async def test_keep_alive(
    *, keep_alive: bool, max_requests_per_crawl: int, expected_handled_requests_count: int
) -> None:
    """Test that crawler can be kept alive without any requests and stopped with `crawler.stop()`.

    Crawler should stop if `max_requests_per_crawl` is reached regardless of the `keep_alive` flag."""
    additional_urls = ['https://a.placeholder.com', 'https://b.placeholder.com']
    expected_handler_calls = [call(url) for url in additional_urls[:expected_handled_requests_count]]

    crawler = BasicCrawler(
        keep_alive=keep_alive,
        max_requests_per_crawl=max_requests_per_crawl,
        # If more request can run in parallel, then max_requests_per_crawl is not deterministic.
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        storage_backend=MemoryStorageBackend(),
    )
    mocked_handler = Mock()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        mocked_handler(context.request.url)
        if context.request == additional_urls[-1]:
            crawler.stop()

    # Deterministically wait until the crawler has drained the initial queue.
    idle_signal = asyncio.Event()
    # The pool is built per run, so the hook goes on the crawler's own predicate, which the pool then picks up.
    original_is_finished = cast('Any', crawler)._BasicCrawler__is_finished_function

    async def signal_idle_reached(*args: object, **kwargs: object) -> bool:
        try:
            return await original_is_finished(*args, **kwargs)
        finally:
            idle_signal.set()

    with patch.object(
        crawler,
        '_BasicCrawler__is_finished_function',
        side_effect=signal_idle_reached,
    ):
        crawler_run_task = asyncio.create_task(crawler.run())
        try:
            await asyncio.wait_for(idle_signal.wait(), timeout=30)

            if not keep_alive:
                # Without keep_alive the crawler finishes on its own once the queue is drained.
                await asyncio.wait_for(crawler_run_task, timeout=30)

            assert crawler_run_task.done() != keep_alive
            add_request_task = asyncio.create_task(crawler.add_requests(additional_urls))

            await asyncio.gather(crawler_run_task, add_request_task)
        finally:
            # Never leave the crawler running in the background if an assertion above fails.
            if not crawler_run_task.done():
                crawler.stop()
                await asyncio.gather(crawler_run_task, return_exceptions=True)

    mocked_handler.assert_has_calls(expected_handler_calls)


@pytest.mark.parametrize(
    ('retire'),
    [
        pytest.param(False, id='without-retire'),
        pytest.param(True, id='with-retire'),
    ],
)
async def test_session_retire_in_user_handler(*, retire: bool) -> None:
    session_pool = SessionPool(max_pool_size=1)
    crawler = BasicCrawler(session_pool=session_pool)
    sessions = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        sessions.append(context.session.id)

        if retire:
            context.session.retire()

        await context.add_requests(['https://b.placeholder.com'])

    async with session_pool:
        await crawler.run(['https://a.placeholder.com'])

    # The session should differ if `retire` was called and match otherwise since pool size == 1
    if retire:
        assert sessions[1] != sessions[0]
    else:
        assert sessions[1] == sessions[0]


async def test_bound_session_to_request() -> None:
    async with SessionPool() as session_pool:
        check_session: Session = await session_pool.get_session()
        used_sessions = list[str]()
        crawler = BasicCrawler(session_pool=session_pool)

        @crawler.router.default_handler
        async def handler(context: BasicCrawlingContext) -> None:
            used_sessions.append(context.session.id)

        requests = [
            Request.from_url('https://a.placeholder.com', session_id=check_session.id, always_enqueue=True)
            for _ in range(10)
        ]

        await crawler.run(requests)

        assert len(used_sessions) == 10
        assert set(used_sessions) == {check_session.id}


async def test_bound_sessions_to_same_request() -> None:
    check_sessions = [str(session_id) for session_id in range(10)]
    used_sessions = list[str]()
    session_pool = SessionPool()
    crawler = BasicCrawler(session_pool=session_pool)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        used_sessions.append(context.session.id)

    requests = [
        Request.from_url('https://a.placeholder.com', session_id=str(session_id), use_extended_unique_key=True)
        for session_id in range(10)
    ]

    async with session_pool:
        # The pool creates sessions on demand, so the bound ones are added up front.
        for session_id in check_sessions:
            await session_pool.add_session(Session(id=session_id))
        await crawler.run(requests)

    assert len(used_sessions) == 10
    assert set(used_sessions) == set(check_sessions)


async def test_error_bound_session_to_request() -> None:
    crawler = BasicCrawler(request_handler=AsyncMock())

    requests = [Request.from_url('https://a.placeholder.com', session_id='1', always_enqueue=True) for _ in range(10)]

    stats = await crawler.run(requests)

    assert stats.requests_total == 10
    assert stats.requests_failed == 10
    assert stats.retry_histogram == [10]


async def test_handle_error_bound_session_to_request() -> None:
    error_handler_mock = AsyncMock()
    crawler = BasicCrawler(request_handler=AsyncMock())

    @crawler.failed_request_handler
    async def error_req_hook(context: BasicCrawlingContext, error: Exception) -> None:
        if isinstance(error, RequestCollisionError):
            await error_handler_mock(context, error)

    requests = [Request.from_url('https://a.placeholder.com', session_id='1')]

    await crawler.run(requests)

    assert error_handler_mock.call_count == 1


@pytest.mark.parametrize(
    'create_crawler_kwargs',
    [
        pytest.param(
            lambda: {'proxy_configuration': ProxyConfiguration(proxy_urls=['http://proxy.placeholder.com:8000'])},
            id='default-pool',
        ),
        pytest.param(
            lambda: {
                'session_pool': Mock(
                    spec=ISessionPool,
                    active=True,
                    max_pool_size=1,
                    get_session=AsyncMock(return_value=None),
                )
            },
            id='custom-pool',
        ),
    ],
)
async def test_missing_bound_session_gives_retired_stand_in(
    create_crawler_kwargs: Callable[[], dict[str, Any]],
) -> None:
    """Test that the failed request handler gets a retired session without a proxy for a missing bound session."""
    failed_request_handler = AsyncMock()
    crawler = BasicCrawler(request_handler=AsyncMock(), **create_crawler_kwargs())
    crawler.failed_request_handler(failed_request_handler)

    await crawler.run([Request.from_url('https://a.placeholder.com', session_id='missing')])

    failed_request_handler.assert_awaited_once()
    context, error = failed_request_handler.call_args.args
    assert isinstance(error, RequestCollisionError)
    assert context.session.id == 'missing'
    assert context.session.retired
    assert context.proxy_info is None


@pytest.mark.parametrize(
    'create_proxy_configuration',
    [
        pytest.param(
            lambda: ProxyConfiguration(proxy_urls=['http://proxy.placeholder.com:8000']),
            id='proxy-configuration',
        ),
        pytest.param(
            lambda: Mock(
                spec=IProxyConfiguration,
                new_proxy_info=AsyncMock(
                    return_value=ProxyInfo(
                        url='http://proxy.placeholder.com:8000',
                        scheme='http',
                        hostname='proxy.placeholder.com',
                        port=8000,
                    )
                ),
            ),
            id='other-implementation',
        ),
    ],
)
async def test_proxy_info_comes_from_session(
    create_proxy_configuration: Callable[[], IProxyConfiguration],
) -> None:
    """Test that the context gets the proxy that the default pool of the crawler gave the session."""
    contexts = list[BasicCrawlingContext]()
    crawler = BasicCrawler(proxy_configuration=create_proxy_configuration())

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        contexts.append(context)

    await crawler.run(['https://a.placeholder.com'])

    assert len(contexts) == 1
    assert contexts[0].proxy_info is not None
    assert contexts[0].proxy_info.url == 'http://proxy.placeholder.com:8000'
    assert contexts[0].proxy_info is contexts[0].session.proxy_info


def test_rejects_pool_and_proxy_configuration() -> None:
    """Test that the crawler refuses a `proxy_configuration` together with a passed session pool."""
    with pytest.raises(ValueError, match=r'Pass `proxy_configuration` to the `SessionPool` instead'):
        BasicCrawler(
            session_pool=SessionPool(),
            proxy_configuration=ProxyConfiguration(proxy_urls=['http://proxy.placeholder.com:8000']),
        )


async def test_unusable_bound_session_reaches_failed_request_handler() -> None:
    """Test that a request bound to an unusable session in the pool reaches the failed request handler with it."""
    failed_request_handler = AsyncMock()

    async with SessionPool() as session_pool:
        session = await session_pool.get_session()
        session.retire()
        crawler = BasicCrawler(session_pool=session_pool, request_handler=AsyncMock())
        crawler.failed_request_handler(failed_request_handler)

        await crawler.run([Request.from_url('https://a.placeholder.com', session_id=session.id)])

    failed_request_handler.assert_awaited_once()
    context, error = failed_request_handler.call_args.args
    assert isinstance(error, RequestCollisionError)
    assert context.session is session


async def test_custom_session_pool_serves_sessions() -> None:
    """Test that the crawler handles a request with a session from a passed session pool implementation."""
    session = Mock(spec=ISession, id='custom', cookies=SessionCookies(), proxy_info=None, is_usable=True)
    session_pool = Mock(spec=ISessionPool, active=True, max_pool_size=1, get_session=AsyncMock(return_value=session))
    request_handler = AsyncMock()
    crawler = BasicCrawler(session_pool=session_pool, request_handler=request_handler)

    await crawler.run(['https://a.placeholder.com'])

    request_handler.assert_awaited_once()
    assert request_handler.call_args.args[0].session is session
    session.mark_good.assert_called_once()


async def test_reduced_logs_from_timed_out_request_handler(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)
    crawler = BasicCrawler(
        configure_logging=False,
        max_request_retries=1,
        request_handler_timeout=timedelta(seconds=1),
    )

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        # Intentionally add a delay longer than the timeout to trigger the timeout mechanism
        await asyncio.sleep(10)  # INJECTED DELAY

    # Capture all logs from the 'crawlee' logger at INFO level or higher
    with caplog.at_level(logging.INFO, logger='crawlee'):
        await crawler.run([Request.from_url('https://a.placeholder.com')])

    # Check for the timeout message in any of the logs
    found_timeout_message = False
    for record in caplog.records:
        if record.message and 'timed out after 1.0 seconds' in record.message:
            full_message = (record.message or '') + (record.exc_text or '')
            assert '\n' not in full_message
            assert '# INJECTED DELAY' in full_message
            found_timeout_message = True
            break

    assert found_timeout_message, 'Expected log message about request handler error was not found.'


async def test_timeout_log_hides_wrapper(caplog: pytest.LogCaptureFixture) -> None:
    """Test that the error log of a timed out request handler leaves out the frame of the timeout wrapper."""
    crawler = BasicCrawler(
        configure_logging=False,
        max_request_retries=0,
        request_handler_timeout=timedelta(seconds=0.5),
    )

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        await asyncio.sleep(10)

    with caplog.at_level(logging.ERROR, logger='crawlee'):
        await crawler.run(['https://a.placeholder.com'])

    failed_messages = [record.message for record in caplog.records if 'reached maximum retries' in record.message]

    assert len(failed_messages) == 1
    assert 'Request handler timed out after 0.5 seconds' in failed_messages[0]
    assert 'wait.py' not in failed_messages[0]


async def test_reduced_logs_from_time_out_in_request_handler(caplog: pytest.LogCaptureFixture) -> None:
    crawler = BasicCrawler(configure_logging=False, max_request_retries=1)

    @crawler.router.default_handler
    async def default_handler(_: BasicCrawlingContext) -> None:
        await asyncio.wait_for(Future(), timeout=1)

    # Capture all logs from the 'crawlee' logger at INFO level or higher
    with caplog.at_level(logging.INFO, logger='crawlee'):
        await crawler.run([Request.from_url('https://a.placeholder.com')])

    # Check for 1 line summary message
    found_timeout_message = False
    for record in caplog.records:
        if re.match(
            r'Retrying request to .* due to: Timeout raised by user defined handler\. File .*, line .*,'
            r' in default_handler,     await asyncio.wait_for\(Future\(\), timeout=1\)',
            record.message,
        ):
            found_timeout_message = True
            break

    assert found_timeout_message, 'Expected log message about request handler error was not found.'


async def test_status_message_callback() -> None:
    """Test that status message callback is called with the correct message."""
    status_message_callback = AsyncMock()
    states: list[dict[str, StatisticsState | None]] = []

    async def status_callback(
        state: StatisticsState, previous_state: StatisticsState | None, message: str
    ) -> str | None:
        await status_message_callback(message)
        states.append({'state': state.model_copy(deep=True), 'previous_state': previous_state})
        return message

    crawler = BasicCrawler(
        status_message_callback=status_callback, status_message_logging_interval=timedelta(seconds=0.01)
    )

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await asyncio.sleep(0.1)  # Simulate some processing time

    await crawler.run(['https://a.placeholder.com'])

    assert status_message_callback.called

    assert len(states) > 1

    first_call = states[0]
    second_call = states[1]

    # For the first call, `previous_state` is None
    assert first_call['state'] is not None
    assert first_call['previous_state'] is None

    # For second call, `previous_state` is the first state
    assert second_call['state'] is not None
    assert second_call['previous_state'] is not None
    assert second_call['previous_state'] == first_call['state']


async def test_status_message_emit() -> None:
    """Periodic status messages are emitted as non-terminal `STATUS_MESSAGE` events with the logged level."""
    event_manager = service_locator.get_event_manager()

    status_message_listener = Mock()

    # A sync listener runs in a thread, which doesn't keep the order of the events.
    async def listener(event_data: EventStatusMessageData) -> None:
        status_message_listener(event_data)

    event_manager.on(event=Event.STATUS_MESSAGE, listener=listener)

    crawler = BasicCrawler(request_handler=AsyncMock(), id='my-crawler')

    await crawler.run(['https://a.placeholder.com'])

    event_manager.off(event=Event.STATUS_MESSAGE, listener=listener)

    first_event = status_message_listener.call_args_list[0].args[0]
    assert first_event.crawler_id == 'my-crawler'
    assert first_event.message.startswith('Crawled ')
    assert first_event.is_status_message_terminal is False
    assert first_event.level == 'INFO'


async def test_status_message_terminal_on_finish() -> None:
    """The last `STATUS_MESSAGE` event of a run is a terminal summary of the finished requests."""
    event_manager = service_locator.get_event_manager()

    status_message_listener = Mock()

    # A sync listener runs in a thread, which doesn't keep the order of the events.
    async def listener(event_data: EventStatusMessageData) -> None:
        status_message_listener(event_data)

    event_manager.on(event=Event.STATUS_MESSAGE, listener=listener)

    async def handler(context: BasicCrawlingContext) -> None:
        if 'fail' in context.request.url:
            raise RuntimeError('Arbitrary crash for testing purposes')

    crawler = BasicCrawler(request_handler=handler, max_request_retries=0, id='my-crawler')

    await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com', 'https://fail.placeholder.com'])

    event_manager.off(event=Event.STATUS_MESSAGE, listener=listener)

    events = [call.args[0] for call in status_message_listener.call_args_list]
    terminal_events = [event for event in events if event.is_status_message_terminal]
    assert terminal_events == [events[-1]]
    assert events[-1] == EventStatusMessageData(
        crawler_id='my-crawler',
        message='Finished! Total 3 requests: 2 succeeded, 1 failed.',
        is_status_message_terminal=True,
        level='INFO',
    )


async def test_finished_message_is_the_last_log_line_of_a_run(caplog: pytest.LogCaptureFixture) -> None:
    """The terminal `Finished!` message comes after the final statistics, as the last line that a run logs."""

    async def handler(context: BasicCrawlingContext) -> None:
        pass

    crawler = BasicCrawler(request_handler=handler)

    with caplog.at_level(logging.INFO, logger=crawler.log.name):
        await crawler.run(['https://a.placeholder.com'])

    messages = [record.getMessage() for record in caplog.records if record.name == crawler.log.name]
    assert messages[-1] == 'Finished! Total 1 requests: 1 succeeded, 0 failed.'
    assert any(message.startswith('Final request statistics') for message in messages[:-1])


@pytest.mark.parametrize(
    ('failing_target', 'expected_messages'),
    [
        pytest.param(
            (AutoscaledPool, 'run'),
            ['Finished! Total 0 requests: 0 succeeded, 0 failed.'],
            id='crawl-fails',
        ),
        pytest.param((Statistics, '__aenter__'), [], id='start-fails'),
    ],
)
async def test_status_message_terminal_on_failure(
    monkeypatch: pytest.MonkeyPatch, failing_target: tuple[type, str], expected_messages: list[str]
) -> None:
    """A crawl that fails ends with the terminal `STATUS_MESSAGE` event, and a run that fails to start doesn't."""
    monkeypatch.setattr(*failing_target, AsyncMock(side_effect=RuntimeError('Arbitrary crash for testing purposes')))
    event_manager = service_locator.get_event_manager()
    status_message_listener = Mock()

    async def listener(event_data: EventStatusMessageData) -> None:
        status_message_listener(event_data)

    event_manager.on(event=Event.STATUS_MESSAGE, listener=listener)
    crawler = BasicCrawler(request_handler=AsyncMock())

    with pytest.raises(RuntimeError, match=r'Arbitrary crash for testing purposes'):
        await crawler.run(['https://a.placeholder.com'])

    event_manager.off(event=Event.STATUS_MESSAGE, listener=listener)

    events = [call.args[0] for call in status_message_listener.call_args_list]
    assert [event.message for event in events if event.is_status_message_terminal] == expected_messages


async def test_status_message_terminal_wait_uses_close_timeout() -> None:
    """The wait for the listeners of the terminal status message stops after the `close_timeout` of the manager."""
    service_locator.set_event_manager(LocalEventManager(close_timeout=timedelta(milliseconds=100)))
    on_cancel = Mock()

    async def never_ending_listener(event_data: EventStatusMessageData) -> None:
        if not event_data.is_status_message_terminal:
            return
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            on_cancel()
            raise

    service_locator.get_event_manager().on(event=Event.STATUS_MESSAGE, listener=never_ending_listener)
    crawler = BasicCrawler(request_handler=AsyncMock())
    loop = asyncio.get_running_loop()
    started_at = loop.time()

    # The cap only keeps a regression from hanging the test, so the elapsed time is what shows the limit.
    await asyncio.wait_for(crawler.run(['https://a.placeholder.com']), timeout=10)

    assert loop.time() - started_at < 5
    on_cancel.assert_called_once()


@pytest.mark.parametrize(
    ('callback_result', 'expected_events'),
    [
        pytest.param('Custom status.', [('Custom status.', 'INFO')], id='message'),
        pytest.param(None, [], id='none'),
    ],
)
async def test_status_message_emit_with_callback(
    callback_result: str | None, expected_events: list[tuple[str, str]]
) -> None:
    """A status update emits the message that the callback returns, and nothing when it returns `None`."""
    event_manager = service_locator.get_event_manager()

    status_message_listener = Mock()

    async def listener(event_data: EventStatusMessageData) -> None:
        status_message_listener(event_data)

    crawler = BasicCrawler(status_message_callback=AsyncMock(return_value=callback_result))
    crawler._last_run = Mock(previous_state=None)
    crawler._statistics = Mock(state=StatisticsState())

    async with event_manager:
        event_manager.on(event=Event.STATUS_MESSAGE, listener=listener)
        await crawler._crawler_state_task()
        await event_manager.wait_for_all_listeners_to_complete()
        event_manager.off(event=Event.STATUS_MESSAGE, listener=listener)

    events = [call.args[0] for call in status_message_listener.call_args_list]
    assert [(event.message, event.level) for event in events] == expected_events


async def test_status_message_reports_failed_request_count() -> None:
    """The 'Experiencing problems' status message reports the count of new failures since the last update."""
    captured_messages: list[str] = []

    async def status_callback(
        state: StatisticsState, previous_state: StatisticsState | None, message: str
    ) -> str | None:
        captured_messages.append(message)
        return None

    crawler = BasicCrawler(status_message_callback=status_callback)
    crawler._last_run = Mock(previous_state=StatisticsState(requests_failed=2))
    crawler._statistics = Mock(state=StatisticsState(requests_failed=5))

    await crawler._crawler_state_task()

    problem_messages = [m for m in captured_messages if m.startswith('Experiencing problems')]
    assert problem_messages == ['Experiencing problems, 3 failed requests since last status update.']


async def test_status_message_new_failures() -> None:
    """Test that the status message reports requests that failed after the previous status update."""
    captured_messages: list[str] = []

    async def status_callback(
        state: StatisticsState, previous_state: StatisticsState | None, message: str
    ) -> str | None:
        captured_messages.append(message)
        return None

    state = StatisticsState()
    crawler = BasicCrawler(status_message_callback=status_callback)
    crawler._last_run = Mock(previous_state=None)
    crawler._statistics = Mock(state=state)

    async with service_locator.get_event_manager():
        await crawler._crawler_state_task()
        state.requests_failed += 2
        await crawler._crawler_state_task()

    assert captured_messages[-1] == 'Experiencing problems, 2 failed requests since last status update.'


async def test_status_callback_previous_state_per_run() -> None:
    """The first status update of a repeated run has no previous state."""
    status_updated = asyncio.Event()
    status_callback = AsyncMock(side_effect=lambda *_: status_updated.set())

    async def handler(context: BasicCrawlingContext) -> None:
        await status_updated.wait()
        status_updated.clear()

    crawler = BasicCrawler(
        request_handler=handler,
        status_message_callback=status_callback,
        status_message_logging_interval=timedelta(hours=1),
    )

    await crawler.run(['https://a.placeholder.com'])
    await crawler.run(['https://b.placeholder.com'])

    previous_states = [call.args[1] for call in status_callback.call_args_list]
    assert previous_states == [None, None]


@pytest.mark.parametrize(
    ('queue_name', 'queue_alias', 'by_id'),
    [
        pytest.param('named-queue', None, False, id='with-rq-name'),
        pytest.param(None, 'alias-queue', False, id='with-rq-alias'),
        pytest.param('id-queue', None, True, id='with-rq-id'),
    ],
)
async def test_add_requests_with_rq_param(queue_name: str | None, queue_alias: str | None, *, by_id: bool) -> None:
    crawler = BasicCrawler()
    rq = await RequestQueue.open(name=queue_name, alias=queue_alias)
    if by_id:
        queue_id = rq.id
        queue_name = None
    else:
        queue_id = None
    visit_urls = set()

    check_requests = [
        Request.from_url('https://a.placeholder.com'),
        Request.from_url('https://b.placeholder.com'),
        Request.from_url('https://c.placeholder.com'),
    ]

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visit_urls.add(context.request.url)
        await context.add_requests(check_requests, rq_id=queue_id, rq_name=queue_name, rq_alias=queue_alias)

    await crawler.run(['https://start.placeholder.com'])

    requests_from_queue = []
    while request := await rq.fetch_next_request():
        requests_from_queue.append(request)

    assert [request.unique_key for request in requests_from_queue] == [request.unique_key for request in check_requests]
    assert visit_urls == {'https://start.placeholder.com'}

    await rq.drop()


async def test_add_requests_copies_caller_requests() -> None:
    """`context.add_requests` sets the crawl depth and enqueue strategy on copies of the `Request` objects it gets."""
    requests = [Request.from_url('https://a.placeholder.com'), Request.from_url('https://b.placeholder.com')]
    original_dumps = [request.model_dump() for request in requests]
    added_requests = dict[str, tuple[int, str | None]]()

    async def handler(context: BasicCrawlingContext) -> None:
        if context.request.crawl_depth == 0:
            await context.add_requests(requests, strategy='all')
        else:
            added_requests[context.request.url] = (context.request.crawl_depth, context.request.enqueue_strategy)

    crawler = BasicCrawler(request_handler=handler)
    await crawler.run(['https://start.placeholder.com'])

    assert added_requests == {'https://a.placeholder.com': (1, 'all'), 'https://b.placeholder.com': (1, 'all')}
    assert [request.model_dump() for request in requests] == original_dumps


async def test_add_requests_updates_crawling_request() -> None:
    """`context.add_requests` sets the crawl depth and enqueue strategy on a `CrawlingRequest` it gets."""
    request = CrawlingRequest.from_url('https://a.placeholder.com')

    async def handler(context: BasicCrawlingContext) -> None:
        if context.request.crawl_depth == 0:
            await context.add_requests([request], strategy='all')

    crawler = BasicCrawler(request_handler=handler)
    await crawler.run(['https://start.placeholder.com'])

    assert request.crawl_depth == 1
    assert request.enqueue_strategy == 'all'


@pytest.mark.parametrize(
    ('queue_name', 'queue_alias', 'queue_id'),
    [
        pytest.param('named-queue', 'alias-queue', None, id='rq-name-and-rq-alias'),
        pytest.param('named-queue', None, 'id-queue', id='rq-name-and-rq-id'),
        pytest.param(None, 'alias-queue', 'id-queue', id='rq-alias-and-rq-id'),
        pytest.param('named-queue', 'alias-queue', 'id-queue', id='rq-name-and-rq-alias-and-rq-id'),
    ],
)
async def test_add_requests_error_with_multi_params(
    queue_id: str | None, queue_name: str | None, queue_alias: str | None
) -> None:
    crawler = BasicCrawler()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        with pytest.raises(ValueError, match='Only one of `rq_id`, `rq_name` or `rq_alias` can be set'):
            await context.add_requests(
                [Request.from_url('https://a.placeholder.com')],
                rq_id=queue_id,
                rq_name=queue_name,
                rq_alias=queue_alias,
            )

    await crawler.run(['https://start.placeholder.com'])


async def _run_crawler(crawler_id: str | None, requests: list[str], storage_dir: str) -> StatisticsState:
    """Run crawler and return its statistics state.

    Must be defined like this to be pickable for ProcessPoolExecutor."""

    async def request_handler(context: BasicCrawlingContext) -> None:
        context.log.info('Processing %s ...', context.request.url)
        # Add visited url to crawler state and use it to verify state persistence.
        state = await context.use_state({'urls': []})
        state['urls'] = state.get('urls')
        assert isinstance(state['urls'], list)
        state['urls'].append(context.request.url)
        context.log.info('State %s', state)

    crawler = BasicCrawler(
        id=crawler_id,
        request_handler=request_handler,
        concurrency_settings=ConcurrencySettings(max_concurrency=1, desired_concurrency=1),
        configuration=Configuration(
            storage_dir=storage_dir,
            purge_on_start=False,
        ),
    )

    await crawler.run(requests)
    return crawler.statistics.state


@dataclass
class _CrawlerInput:
    requests: list[str]
    id: str | None = None


def _process_run_crawlers(crawler_inputs: list[_CrawlerInput], storage_dir: str) -> list[StatisticsState]:
    states = list[StatisticsState]()
    for crawler_input in crawler_inputs:
        states.append(
            asyncio.run(
                _run_crawler(crawler_id=crawler_input.id, requests=crawler_input.requests, storage_dir=storage_dir)
            )
        )
        # Each crawler runs in its own event loop. Drop the cached storage instances between runs.
        service_locator.storage_instance_manager.clear_cache()
    return states


async def test_crawler_state_persistence(tmp_path: Path) -> None:
    """Test that crawler statistics and state persist and are loaded correctly.

    This test simulates starting the crawler process twice, and checks that the statistics include first run."""

    state_kvs = await KeyValueStore.open(
        storage_backend=FileSystemStorageBackend(), configuration=Configuration(storage_dir=str(tmp_path))
    )

    with ProcessPoolExecutor(mp_context=get_context('spawn')) as executor:
        # Crawl 2 requests in the first run and automatically persist the state.
        first_run_state = executor.submit(
            _process_run_crawlers,
            crawler_inputs=[_CrawlerInput(requests=['https://a.placeholder.com', 'https://b.placeholder.com'])],
            storage_dir=str(tmp_path),
        ).result()[0]
        # Expected state after first crawler run
        assert first_run_state.requests_succeeded == 2
        state = await state_kvs.get_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_0')
        assert state.get('urls') == ['https://a.placeholder.com', 'https://b.placeholder.com']

    # Do not reuse the executor to simulate a fresh process to avoid modified class attributes.
    with ProcessPoolExecutor(mp_context=get_context('spawn')) as executor:
        # Crawl 1 additional requests in the second run, but use previously automatically persisted state.
        second_run_state = executor.submit(
            _process_run_crawlers,
            crawler_inputs=[_CrawlerInput(requests=['https://c.placeholder.com'])],
            storage_dir=str(tmp_path),
        ).result()[0]

        # Expected state after second crawler run
        # 2 requests from first run and 1 request from second run.
        assert second_run_state.requests_succeeded == 3

        state = await state_kvs.get_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_0')
        assert state.get('urls') == [
            'https://a.placeholder.com',
            'https://b.placeholder.com',
            'https://c.placeholder.com',
        ]

    assert first_run_state.crawler_started_at == second_run_state.crawler_started_at
    assert first_run_state.crawler_finished_at
    assert second_run_state.crawler_finished_at

    assert first_run_state.crawler_finished_at < second_run_state.crawler_finished_at
    assert first_run_state.crawler_runtime < second_run_state.crawler_runtime


async def test_crawler_state_persistence_2_crawlers_with_migration(tmp_path: Path) -> None:
    """Test that crawler statistics and state persist and are loaded correctly.

    This test simulates starting the crawler process twice, and checks that the statistics include first run.
    Each time two distinct crawlers are running, and they should keep using their own statistics and state."""
    state_kvs = await KeyValueStore.open(
        storage_backend=FileSystemStorageBackend(), configuration=Configuration(storage_dir=str(tmp_path))
    )

    with ProcessPoolExecutor(mp_context=get_context('spawn')) as executor:
        # Run 2 crawler, each crawl 1 request in and automatically persist the state.
        first_run_states = executor.submit(
            _process_run_crawlers,
            crawler_inputs=[
                _CrawlerInput(requests=['https://a.placeholder.com']),
                _CrawlerInput(requests=['https://c.placeholder.com']),
            ],
            storage_dir=str(tmp_path),
        ).result()
        # Expected state after first crawler run
        assert first_run_states[0].requests_succeeded == 1
        assert first_run_states[1].requests_succeeded == 1
        state_0 = await state_kvs.get_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_0')
        assert state_0.get('urls') == ['https://a.placeholder.com']
        state_1 = await state_kvs.get_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_1')
        assert state_1.get('urls') == ['https://c.placeholder.com']

    with ProcessPoolExecutor(mp_context=get_context('spawn')) as executor:
        # Run 2 crawler, each crawl 1 request in and automatically persist the state.
        second_run_states = executor.submit(
            _process_run_crawlers,
            crawler_inputs=[
                _CrawlerInput(requests=['https://b.placeholder.com']),
                _CrawlerInput(requests=['https://d.placeholder.com']),
            ],
            storage_dir=str(tmp_path),
        ).result()
        # Expected state after first crawler run
        assert second_run_states[0].requests_succeeded == 2
        assert second_run_states[1].requests_succeeded == 2
        state_0 = await state_kvs.get_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_0')
        assert state_0.get('urls') == ['https://a.placeholder.com', 'https://b.placeholder.com']
        state_1 = await state_kvs.get_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_1')
        assert state_1.get('urls') == ['https://c.placeholder.com', 'https://d.placeholder.com']


async def test_crawler_intermediate_statistics() -> None:
    """Test that crawler statistics are correctly updating total runtime on every calculate call."""
    crawler = BasicCrawler()
    check_time = timedelta(seconds=0.1)

    handler_started = asyncio.Event()

    @crawler.router.default_handler
    async def handler(_: BasicCrawlingContext) -> None:
        handler_started.set()
        await asyncio.sleep(check_time.total_seconds() * 5)

    # The handler starts only once the statistics are entered and measure the run. Use a generous timeout so that
    # crawler startup has enough time on slow CI runners under xdist load.
    crawler_task = asyncio.create_task(crawler.run(['https://a.placeholder.com']))
    await asyncio.wait_for(handler_started.wait(), timeout=30)
    started_seen_at = datetime.now(UTC)

    # Wait some time and check that runtime is updated. The runtime is measured on the wall clock, which on Windows
    # ticks at ~15.6 ms independently of the `asyncio.sleep` clock, so bound it by a wall-clock interval inside the run.
    await asyncio.sleep(check_time.total_seconds())
    min_runtime = datetime.now(UTC) - started_seen_at
    crawler.statistics.calculate()
    assert min_runtime > timedelta(0)
    assert crawler.statistics.state.crawler_runtime >= min_runtime

    # Wait for crawler to finish
    await crawler_task


async def test_request_and_session_mutations_persist() -> None:
    """Test that request and session mutated in the request handler and error handler, and mutations are persisted."""
    request_queue = await RequestQueue.open(name='state-test')

    async with SessionPool(max_pool_size=1) as session_pool:
        session = await session_pool.get_session()
        session.user_data['session_state'] = ['initial']
        session.cookies['initial'] = 'yes'
        request = Request.from_url('https://test.url/', user_data={'request_state': ['initial']}, session_id=session.id)

        crawler = BasicCrawler(
            request_manager=request_queue,
            max_request_retries=1,
            concurrency_settings=ConcurrencySettings(max_concurrency=1, desired_concurrency=1),
            session_pool=session_pool,
        )

        @crawler.error_handler
        async def error_handler(context: BasicCrawlingContext, error: Exception) -> None:
            if isinstance(context.request.user_data['request_state'], list):
                context.request.user_data['request_state'].append('error')

            session = cast('Session', context.session)
            if isinstance(session.user_data['session_state'], list):
                session.user_data['session_state'].append('error')
                context.session.cookies['error'] = 'yes'

        @crawler.router.default_handler
        async def handler(context: BasicCrawlingContext) -> None:
            if isinstance(context.request.user_data['request_state'], list):
                context.request.user_data['request_state'].append(f'modified_{context.request.retry_count}')
            session = cast('Session', context.session)
            if isinstance(session.user_data['session_state'], list):
                session.user_data['session_state'].append(f'modified_{context.request.retry_count}')
                context.session.cookies[f'modified_{context.request.retry_count}'] = 'yes'

            if context.request.retry_count == 0:
                raise ValueError('Simulated error after modifying request')

        await crawler.run([request])

        check_request = await request_queue.get_request(request.unique_key)
        assert check_request is not None
        assert check_request.user_data['request_state'] == ['initial', 'modified_0', 'error', 'modified_1']
        session = await session_pool.get_session(session.id)
        assert session is not None
        assert session.user_data['session_state'] == ['initial', 'modified_0', 'error', 'modified_1']
        assert session.cookies['initial'] == 'yes'
        assert session.cookies['error'] == 'yes'
        assert session.cookies['modified_0'] == 'yes'
        assert session.cookies['modified_1'] == 'yes'

        await request_queue.drop()


async def test_multiple_crawlers_with_global_event_manager() -> None:
    """Test that multiple crawlers work correctly when using the global event manager."""

    rq1 = await RequestQueue.open(alias='rq1')
    rq2 = await RequestQueue.open(alias='rq2')

    crawler_1 = BasicCrawler(request_manager=rq1)
    crawler_2 = BasicCrawler(request_manager=rq2)

    started_event = asyncio.Event()
    finished_event = asyncio.Event()

    async def launch_crawler_1() -> None:
        await crawler_1.run(['https://a.placeholder.com'])
        finished_event.set()

    async def launch_crawler_2() -> None:
        # Ensure that crawler_1 is already running and has activated event_manager
        await started_event.wait()
        await crawler_2.run(['https://b.placeholder.com'])

    handler_barrier = asyncio.Barrier(2)

    handler_call = AsyncMock()

    @crawler_1.router.default_handler
    async def handler_1(context: BasicCrawlingContext) -> None:
        started_event.set()
        # Ensure that both handlers are running at the same time.
        await handler_barrier.wait()
        event_manager = service_locator.get_event_manager()

        await handler_call(event_manager.active)

    @crawler_2.router.default_handler
    async def handler_2(context: BasicCrawlingContext) -> None:
        # Ensure that both handlers are running at the same time.
        await handler_barrier.wait()
        # Ensure that crawler_1 is finished and closed all active contexts.
        await finished_event.wait()
        # Check that event manager is active and can be used in the second crawler.
        event_manager = service_locator.get_event_manager()

        await handler_call(event_manager.active)

    await asyncio.gather(
        launch_crawler_1(),
        launch_crawler_2(),
    )

    assert handler_call.call_count == 2

    first_call = handler_call.call_args_list[0]
    second_call = handler_call.call_args_list[1]

    assert first_call[0][0] is True
    assert second_call[0][0] is True

    event_manager = service_locator.get_event_manager()

    # The event manager keeps running after the crawlers finish, until the event loop shuts down.
    assert event_manager.active is True

    await rq1.drop()
    await rq2.drop()


async def test_run_ends_with_persist_state() -> None:
    """At the end of a run, the crawler emits `PersistState` and waits for the listeners it invokes."""
    event_manager = service_locator.get_event_manager()
    persisted = AsyncMock()

    async def slow_listener() -> None:
        await asyncio.sleep(0.1)
        await persisted()

    event_manager.on(event=Event.PERSIST_STATE, listener=slow_listener)
    crawler = BasicCrawler(request_handler=AsyncMock())

    await crawler.run(['https://a.placeholder.com'])

    assert persisted.call_count == 1


async def test_run_end_waits_own_listeners() -> None:
    """The end of a run doesn't wait for listeners of other emissions that are still running."""
    event_manager = service_locator.get_event_manager()
    release = asyncio.Event()

    async def blocked_listener() -> None:
        await release.wait()

    # The crawler emits no `EXIT` event, while it waits for the listeners of the `STATUS_MESSAGE` that ends a run.
    event_manager.on(event=Event.EXIT, listener=blocked_listener)
    [blocked_task] = event_manager.emit(event=Event.EXIT, event_data=None)
    crawler = BasicCrawler(request_handler=AsyncMock())

    await asyncio.wait_for(crawler.run(['https://a.placeholder.com']), timeout=10)

    assert blocked_task.done() is False

    release.set()
    await blocked_task


async def test_run_end_wait_uses_close_timeout() -> None:
    """The wait for the listeners at the end of a run stops after the `close_timeout` of the event manager."""
    service_locator.set_event_manager(LocalEventManager(close_timeout=timedelta(milliseconds=100)))
    on_cancel = Mock()

    async def never_ending_listener() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            on_cancel()
            raise

    service_locator.get_event_manager().on(event=Event.PERSIST_STATE, listener=never_ending_listener)
    crawler = BasicCrawler(request_handler=AsyncMock())
    loop = asyncio.get_running_loop()
    started_at = loop.time()

    # The cap only keeps a regression from hanging the test, so the elapsed time is what shows the limit.
    await asyncio.wait_for(crawler.run(['https://a.placeholder.com']), timeout=10)

    assert loop.time() - started_at < 5
    on_cancel.assert_called_once()


async def test_failed_start_skips_persist_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """A run whose components fail to start doesn't emit `PersistState` at its end."""
    monkeypatch.setattr(Statistics, '__aenter__', AsyncMock(side_effect=RuntimeError('Statistics failed to start.')))
    event_manager = service_locator.get_event_manager()
    persisted = AsyncMock()

    event_manager.on(event=Event.PERSIST_STATE, listener=persisted)
    crawler = BasicCrawler(request_handler=AsyncMock())

    with pytest.raises(RuntimeError, match=r'Statistics failed to start'):
        await crawler.run(['https://a.placeholder.com'])

    await event_manager.wait_for_all_listeners_to_complete()

    persisted.assert_not_called()


@pytest.mark.parametrize(
    'supports_lazy_start',
    [
        pytest.param(True, id='lazy'),
        pytest.param(False, id='strict'),
    ],
)
async def test_owner_exit_mid_run_persists_at_end(
    monkeypatch: pytest.MonkeyPatch, *, supports_lazy_start: bool
) -> None:
    """A run ends with a `PERSIST_STATE` event also when the owner stopped the event manager during the run."""
    event_manager = service_locator.get_event_manager()
    monkeypatch.setattr(event_manager, 'supports_lazy_start', supports_lazy_start)
    persisted = AsyncMock()
    await event_manager.__aenter__()
    event_manager.on(event=Event.PERSIST_STATE, listener=persisted)

    async def handler(_context: BasicCrawlingContext) -> None:
        await event_manager.__aexit__(None, None, None)

    crawler = BasicCrawler(request_handler=handler)
    final_statistics = await crawler.run(['https://a.placeholder.com'])

    assert final_statistics.requests_succeeded == 1
    # One event comes from the owner's exit and one from the end of the run.
    assert persisted.call_count == 2


@pytest.mark.parametrize(
    'use_throttler',
    [
        pytest.param(False, id='no-manager'),
        pytest.param(True, id='unconfigured-domain'),
    ],
)
async def test_unpaced_429_warns_once(caplog: pytest.LogCaptureFixture, *, use_throttler: bool) -> None:
    """A 429 the request manager doesn't pace logs a warning once per domain."""
    request_manager: ThrottlingRequestManager[RequestQueue] | None = None
    if use_throttler:
        inner = await RequestQueue.open(name='test-inner-warn', storage_backend=MemoryStorageBackend())
        request_manager = ThrottlingRequestManager(
            inner, domains=['only-this.test'], request_manager_opener=RequestQueue.open
        )
    crawler = BasicCrawler(configure_logging=False, request_manager=request_manager)

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        crawler._record_rate_limit_status_code(429, request_url='https://A.example.com/page1')
        crawler._record_rate_limit_status_code(429, request_url='https://a.example.com/page2')
        crawler._record_rate_limit_status_code(429, request_url='https://other.example.com/page1')

    matching = [r for r in caplog.records if 'does not pace that domain' in r.getMessage()]
    assert len(matching) == 2
    assert any('a.example.com' in r.getMessage() for r in matching)
    assert any('other.example.com' in r.getMessage() for r in matching)


async def test_429_reports_requested_wait() -> None:
    """A 429 is reported to the request manager with the wait from its `Retry-After` header."""
    request_manager = create_autospec(RequestManager, instance=True, spec_set=True)
    request_manager.record_pacing_signal.return_value = True
    crawler = BasicCrawler(configure_logging=False, request_manager=request_manager)
    url = 'https://a.example.com/page1'

    assert crawler._record_rate_limit_status_code(429, request_url=url, retry_after_header='30') is True
    request_manager.record_pacing_signal.assert_called_once_with(RateLimitedSignal(url, wait=timedelta(seconds=30)))


async def test_unpaced_crawl_delay_warns_once(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A robots.txt crawl-delay the request manager doesn't pace logs a warning once per domain."""
    crawler = BasicCrawler(configure_logging=False, respect_robots_txt_file=True)
    robots_txt_file = Mock(spec=RobotsTxtFile)
    robots_txt_file.get_crawl_delay.return_value = 5
    robots_txt_file.is_allowed.return_value = True
    monkeypatch.setattr(crawler, '_get_robots_txt_file_for_url', AsyncMock(return_value=robots_txt_file))

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        for url in ['https://a.example.com/page1', 'https://a.example.com/page2', 'https://b.example.com/page1']:
            await crawler._is_allowed_based_on_robots_txt_file(url)

    matching = [r for r in caplog.records if 'defines a crawl-delay' in r.getMessage()]
    assert len(matching) == 2


async def test_crawl_delay_failure_logged_once(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A request manager rejecting a robots.txt crawl-delay is logged once per domain and doesn't fail the check."""
    request_manager = create_autospec(RequestManager, instance=True, spec_set=True)
    request_manager.record_pacing_signal.side_effect = ValueError('Unsupported scope')
    crawler = BasicCrawler(configure_logging=False, request_manager=request_manager, respect_robots_txt_file=True)
    robots_txt_file = Mock(spec=RobotsTxtFile)
    robots_txt_file.get_crawl_delay.return_value = 5
    robots_txt_file.is_allowed.return_value = True
    monkeypatch.setattr(crawler, '_get_robots_txt_file_for_url', AsyncMock(return_value=robots_txt_file))

    with caplog.at_level(logging.ERROR, logger='crawlee'):
        for url in ['https://a.example.com/page1', 'https://a.example.com/page2', 'https://b.example.com/page1']:
            assert await crawler._is_allowed_based_on_robots_txt_file(url)

    matching = [r for r in caplog.records if 'failed to record the robots.txt crawl-delay' in r.getMessage()]
    assert len(matching) == 2


async def test_crawl_waits_out_backoff() -> None:
    """Test that a domain in a cooldown reads as waiting, yet its queued requests are still crawled."""
    storage_backend = MemoryStorageBackend()
    # The throttler opens its sub-managers through the global service locator, so point that at the same backend.
    service_locator.set_storage_backend(storage_backend)
    inner = await RequestQueue.open(name='test-inner-backoff', storage_backend=storage_backend)
    throttler = ThrottlingRequestManager(
        inner,
        domains=['throttled.placeholder.com'],
        request_manager_opener=RequestQueue.open,
    )
    # A single worker slot makes the ordering deterministic: the second dispatch cannot start before the first
    # handler has armed the backoff.
    crawler = BasicCrawler(
        request_manager=throttler,
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
    )
    # Read the clock the throttler checks the cooldown against and compare exact `timedelta` values, so the measured gap
    # is never shorter than the cooldown.
    dispatched_at = list[datetime]()
    statuses_during_cooldown = list[RequestSourceStatus]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        dispatched_at.append(datetime.now(UTC))
        if len(dispatched_at) == 1:
            throttler.record_pacing_signal(RateLimitedSignal(context.request.url, wait=timedelta(milliseconds=500)))
            statuses_during_cooldown.append(await throttler.check_readiness())

    await crawler.run(['https://throttled.placeholder.com/a', 'https://throttled.placeholder.com/b'])

    assert len(statuses_during_cooldown) == 1
    assert statuses_during_cooldown[0].status == 'waiting'
    assert statuses_during_cooldown[0].ready_at is not None
    assert len(dispatched_at) == 2
    assert dispatched_at[1] - dispatched_at[0] >= timedelta(milliseconds=500)


async def test_paced_crawl_wakes_at_ready_at(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each time a domain's cooldown holds a crawl back, it resumes at the request manager's `ready_at`."""
    # Longer than the test's timeout, so only the wake-up at `ready_at` can resume the crawl in time.
    monkeypatch.setattr(AutoscaledPool, '_POLL_INTERVAL', timedelta(hours=1))
    throttler = ThrottlingRequestManager(
        await RequestQueue.open(),
        domains=['throttled.placeholder.com'],
        request_manager_opener=RequestQueue.open,
    )
    crawler = BasicCrawler(
        request_manager=throttler,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
    )
    visited = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        if len(visited) < 2:
            throttler.record_pacing_signal(RateLimitedSignal(context.request.url, wait=timedelta(milliseconds=200)))
        visited.append(context.request.url)

    urls = [
        'https://throttled.placeholder.com/a',
        'https://throttled.placeholder.com/b',
        'https://throttled.placeholder.com/c',
    ]
    await asyncio.wait_for(crawler.run(urls), timeout=10)

    assert visited == urls


async def test_throttler_over_limit_stops_crawl() -> None:
    """A link to a domain beyond `max_throttled_domains` ends `run()` with the error and leaves its page unhandled."""
    throttler = ThrottlingRequestManager(
        await RequestQueue.open(),
        domains='all',
        request_manager_opener=RequestQueue.open,
        max_throttled_domains=1,
    )
    crawler = BasicCrawler(request_manager=throttler)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        await context.add_requests(['https://second.placeholder.com/'])

    with pytest.raises(RuntimeError, match=r'second\.placeholder\.com'):
        await crawler.run(['https://first.placeholder.com/'])

    assert await throttler.get_total_count() == 1
    assert await throttler.get_handled_count() == 0


async def test_run_cancels_pending_wake() -> None:
    """A wake-up still pending when the run ends is dropped, so it never fires."""
    queue = await RequestQueue.open()
    crawler = BasicCrawler(request_manager=queue)
    waiting = WaitingStatus(ready_at=datetime.now(UTC) + timedelta(hours=1))

    with patch.object(queue, 'check_readiness', side_effect=chain([waiting], repeat(FinishedStatus()))):
        await crawler.run()

    wake_timer = crawler._run._wake_timer
    assert wake_timer is not None
    assert wake_timer.cancelled()


THROTTLED_URL = 'https://throttled.placeholder.com/page'


# Well above the autoscaled pool's idle tick of 0.5 s, so a stall is detected even on a slow runner and lasts for
# more than one tick.
MAX_DOMAIN_STALL = timedelta(milliseconds=1200)


# Guards the tests against an endless crawl if deferral or stall detection breaks.
MAX_HANDLER_CALLS = 50


def is_stalled(readiness: RequestSourceStatus) -> bool:
    """Tell whether a request manager reported a stall."""
    return readiness.status == 'stalled'


async def open_throttler() -> ThrottlingRequestManager[RequestQueue]:
    """Open a throttler for `THROTTLED_URL` with short delays and a short stall window."""
    return ThrottlingRequestManager(
        await RequestQueue.open(),
        domains=['throttled.placeholder.com'],
        request_manager_opener=RequestQueue.open,
        base_delay=timedelta(milliseconds=50),
        max_delay=timedelta(milliseconds=100),
        max_domain_stall=MAX_DOMAIN_STALL,
    )


async def test_handler_raised_throttled_error_is_deferred(monkeypatch: pytest.MonkeyPatch) -> None:
    """A `RequestThrottledError` from the handler starts a backoff without costing a retry or session reputation."""
    throttler = await open_throttler_held_until_reclaim(monkeypatch)
    failed_request_handler = AsyncMock()
    session_pool = SessionPool(max_pool_size=1)
    crawler = BasicCrawler(
        request_manager=throttler,
        session_pool=session_pool,
        max_request_retries=0,
    )
    crawler.failed_request_handler(failed_request_handler)
    handler = AsyncMock(side_effect=[RequestThrottledError, None])
    crawler.router.default_handler(handler)

    async with session_pool:
        stats = await crawler.run([THROTTLED_URL])

    assert handler.await_count == 2
    failed_request_handler.assert_not_called()
    context = handler.call_args.args[0]
    assert context.request.retry_count == 0
    assert stats.requests_succeeded == 1
    assert stats.requests_failed == 0
    assert context.session.error_score == 0
    assert throttler._domain_states['throttled.placeholder.com'].consecutive_429_count == 1


async def test_reraised_throttled_error_is_reported_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """A `RequestThrottledError` instance raised again is reported to the request manager again."""
    throttler = await open_throttler_held_until_reclaim(monkeypatch)
    record_pacing_signal = Mock(wraps=throttler.record_pacing_signal)
    monkeypatch.setattr(throttler, 'record_pacing_signal', record_pacing_signal)
    crawler = BasicCrawler(request_manager=throttler, max_request_retries=0)
    error = RequestThrottledError()
    handler = AsyncMock(side_effect=[error, error, None])
    crawler.router.default_handler(handler)

    await crawler.run([THROTTLED_URL])

    assert handler.await_count == 3
    assert record_pacing_signal.call_count == 2


async def test_deferred_request_is_reclaimed_to_the_front(monkeypatch: pytest.MonkeyPatch) -> None:
    """A request deferred by a `RequestThrottledError` is reclaimed at the front of the queue."""
    throttler = await open_throttler_held_until_reclaim(monkeypatch)
    reclaim_mock = AsyncMock(wraps=throttler.reclaim_request)
    monkeypatch.setattr(throttler, 'reclaim_request', reclaim_mock)
    crawler = BasicCrawler(request_manager=throttler, max_request_retries=0)
    handled = list[Request]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        handled.append(context.request)
        if len(handled) == 1:
            raise RequestThrottledError

    await crawler.run([THROTTLED_URL])

    assert len(handled) == 2
    reclaim_mock.assert_awaited_once_with(ANY, forefront=True)


async def test_deferred_reclaim_times_out(monkeypatch: pytest.MonkeyPatch) -> None:
    """A reclaim of a deferred request that hangs times out after the internal timeout."""
    throttler = await open_throttler()

    async def hanging_reclaim(*_args: Any, **_kwargs: Any) -> None:
        await asyncio.Event().wait()

    monkeypatch.setattr(throttler, 'reclaim_request', hanging_reclaim)
    crawler = BasicCrawler(
        configuration=Configuration(internal_timeout=timedelta(seconds=1)),
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        request_manager=throttler,
        request_handler=AsyncMock(side_effect=RequestThrottledError),
    )

    with pytest.raises(TimeoutError, match='Reclaiming request timed out'):
        await crawler.run([THROTTLED_URL])


@pytest.mark.parametrize(
    'use_throttler',
    [
        pytest.param(True, id='unconfigured-domain'),
        pytest.param(False, id='no-throttler'),
    ],
)
async def test_throttled_error_without_backoff_is_ordinary_error(
    caplog: pytest.LogCaptureFixture,
    *,
    use_throttler: bool,
) -> None:
    """A `RequestThrottledError` whose domain nothing paces is retried and failed like any other error."""
    request_manager: ThrottlingRequestManager[RequestQueue] | None = None
    if use_throttler:
        inner = await RequestQueue.open()
        request_manager = ThrottlingRequestManager(
            inner, domains=['other.placeholder.com'], request_manager_opener=RequestQueue.open
        )
    failed_request_handler = AsyncMock()
    crawler = BasicCrawler(request_manager=request_manager, max_request_retries=1)
    crawler.failed_request_handler(failed_request_handler)
    handler = AsyncMock(side_effect=RequestThrottledError)
    crawler.router.default_handler(handler)

    with caplog.at_level(logging.WARNING):
        stats = await crawler.run([THROTTLED_URL])

    assert handler.await_count == 2
    failed_request_handler.assert_called_once()
    assert stats.requests_failed == 1
    assert any('does not pace its domain' in record.message for record in caplog.records)


async def test_pacing_failure_is_ordinary_error(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A request manager that fails to record a rate limit doesn't end the crawl, and the error is retried as usual."""
    queue = await RequestQueue.open()
    monkeypatch.setattr(queue, 'record_pacing_signal', Mock(side_effect=RuntimeError('pacing failed')))
    failed_request_handler = AsyncMock()
    crawler = BasicCrawler(request_manager=queue, max_request_retries=1)
    crawler.failed_request_handler(failed_request_handler)
    handler = AsyncMock(side_effect=RequestThrottledError)
    crawler.router.default_handler(handler)

    stats = await crawler.run([THROTTLED_URL])

    assert handler.await_count == 2
    failed_request_handler.assert_called_once()
    assert stats.requests_failed == 1
    assert any(
        record.levelno == logging.ERROR and 'failed to record a rate limit' in record.message
        for record in caplog.records
    )


@pytest.mark.parametrize(
    'wrap_in_tandem',
    [
        pytest.param(False, id='direct'),
        pytest.param(True, id='tandem'),
    ],
)
async def test_robots_crawl_delay_reaches_throttler(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    *,
    wrap_in_tandem: bool,
) -> None:
    """A robots.txt crawl-delay reaches the throttler, also inside a `RequestManagerTandem`, without a warning."""
    throttler = await open_throttler()
    request_manager = RequestManagerTandem(RequestList(), throttler) if wrap_in_tandem else throttler
    crawler = BasicCrawler(request_manager=request_manager, respect_robots_txt_file=True)
    robots_txt_file = Mock(spec=RobotsTxtFile)
    robots_txt_file.get_crawl_delay.return_value = 5
    robots_txt_file.is_allowed.return_value = True
    monkeypatch.setattr(crawler, '_get_robots_txt_file_for_url', AsyncMock(return_value=robots_txt_file))

    assert await crawler._is_allowed_based_on_robots_txt_file(THROTTLED_URL)
    assert throttler._domain_states['throttled.placeholder.com'].crawl_delay == timedelta(seconds=5)
    assert not any('defines a crawl-delay' in record.message for record in caplog.records)


@pytest.mark.parametrize(
    ('delay_seconds', 'expected_warnings'),
    [
        pytest.param(86_400, 0, id='at-the-maximum'),
        pytest.param(1e12, 2, id='over-the-maximum'),
        pytest.param(1e18, 2, id='past-the-timedelta-range'),
    ],
)
async def test_robots_crawl_delay_capped_at_one_day(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    delay_seconds: float,
    expected_warnings: int,
) -> None:
    """A robots.txt crawl-delay over one day reaches the request manager as one day, with one warning per domain."""
    request_manager = create_autospec(RequestManager, instance=True, spec_set=True)
    request_manager.record_pacing_signal.return_value = True
    crawler = BasicCrawler(configure_logging=False, request_manager=request_manager, respect_robots_txt_file=True)
    robots_txt_file = Mock(spec=RobotsTxtFile)
    robots_txt_file.get_crawl_delay.return_value = delay_seconds
    robots_txt_file.is_allowed.return_value = True
    monkeypatch.setattr(crawler, '_get_robots_txt_file_for_url', AsyncMock(return_value=robots_txt_file))

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        for url in ['https://a.example.com/page1', 'https://a.example.com/page2', 'https://b.example.com/page1']:
            assert await crawler._is_allowed_based_on_robots_txt_file(url)

    recorded = request_manager.record_pacing_signal.call_args_list
    assert {pacing_call.args[0].interval for pacing_call in recorded} == {timedelta(days=1)}
    matching = [r for r in caplog.records if 'exceeds the maximum' in r.getMessage()]
    assert len(matching) == expected_warnings


async def test_capped_crawl_delay_paces_real_throttler(monkeypatch: pytest.MonkeyPatch) -> None:
    """A capped robots.txt crawl-delay holds back the second request of a real throttler instead of overflowing."""
    throttler = await open_throttler()
    crawler = BasicCrawler(configure_logging=False, request_manager=throttler, respect_robots_txt_file=True)
    robots_txt_file = Mock(spec=RobotsTxtFile)
    robots_txt_file.get_crawl_delay.return_value = 1e12
    robots_txt_file.is_allowed.return_value = True
    monkeypatch.setattr(crawler, '_get_robots_txt_file_for_url', AsyncMock(return_value=robots_txt_file))

    assert await crawler._is_allowed_based_on_robots_txt_file(THROTTLED_URL)
    await throttler.add_requests([THROTTLED_URL, f'{THROTTLED_URL}/2'])

    assert await throttler.fetch_next_request() is not None
    assert await throttler.fetch_next_request() is None


async def test_unpaced_crawl_delay_not_reported_as_capped(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A crawl-delay over one day that the request manager doesn't pace logs only the unpaced warning."""
    request_manager = create_autospec(RequestManager, instance=True, spec_set=True)
    request_manager.record_pacing_signal.return_value = False
    crawler = BasicCrawler(configure_logging=False, request_manager=request_manager, respect_robots_txt_file=True)
    robots_txt_file = Mock(spec=RobotsTxtFile)
    robots_txt_file.get_crawl_delay.return_value = 1e12
    robots_txt_file.is_allowed.return_value = True
    monkeypatch.setattr(crawler, '_get_robots_txt_file_for_url', AsyncMock(return_value=robots_txt_file))

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        assert await crawler._is_allowed_based_on_robots_txt_file('https://a.example.com/page1')

    messages = [record.getMessage() for record in caplog.records]
    assert not any('exceeds the maximum' in message for message in messages)
    assert sum('defines a crawl-delay' in message for message in messages) == 1


async def test_keep_alive_ignores_stall() -> None:
    """A crawler running with `keep_alive` keeps waiting on a stalled domain instead of raising."""
    throttler = await open_throttler()
    crawler = BasicCrawler(request_manager=throttler, keep_alive=True)
    stall_statuses = list[RequestSourceStatus]()

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        raise RequestThrottledError

    async def stop_after_stall() -> None:
        stall_statuses.append(await poll_until_condition(throttler.check_readiness, is_stalled, timeout=10))
        # Past the pool's next check, where a crawler without `keep_alive` raises.
        await asyncio.sleep(0.6)
        crawler.stop()

    stopper = asyncio.create_task(stop_after_stall())
    try:
        await crawler.run([THROTTLED_URL])
        await stopper
    finally:
        stopper.cancel()

    assert stall_statuses[0].status == 'stalled'


async def test_stall_waits_for_in_flight_work() -> None:
    """A stall isn't raised while a request is in flight, so the work it enqueues is still crawled."""
    throttler = await open_throttler()
    # An overloaded system still runs `min_concurrency` tasks, so the throttled request keeps being dispatched while the
    # slow one is in flight.
    crawler = BasicCrawler(
        request_manager=throttler,
        concurrency_settings=ConcurrencySettings(min_concurrency=2, desired_concurrency=2),
    )
    visited = list[str]()
    stall_statuses = list[RequestSourceStatus]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)
        if len(visited) > MAX_HANDLER_CALLS:
            crawler.stop()
        if context.request.url == THROTTLED_URL:
            raise RequestThrottledError
        # The slow request belongs to the stalled domain, since a request in progress elsewhere would keep the stall
        # from being reported.
        if context.request.url == 'https://throttled.placeholder.com/slow':
            stall_statuses.append(await poll_until_condition(throttler.check_readiness, is_stalled, timeout=10))
            # Two more pool checks, so at least one ran entirely while the stall was live and this request in flight.
            checks = check_readiness.await_count
            await poll_until_condition(lambda: check_readiness.await_count >= checks + 2, timeout=10)
            await context.add_requests(['https://free.placeholder.com/next'])

    with (
        patch.object(throttler, 'check_readiness', wraps=throttler.check_readiness) as check_readiness,
        pytest.raises(PersistentRateLimitError),
    ):
        # The slow request goes first, since a deferred `THROTTLED_URL` returns to the front of the domain's queue.
        await crawler.run(['https://throttled.placeholder.com/slow', THROTTLED_URL])

    assert stall_statuses[0].status == 'stalled'
    assert 'https://free.placeholder.com/next' in visited


async def test_max_requests_per_crawl_precedes_stall() -> None:
    """Reaching `max_requests_per_crawl` ends the crawl normally even when a domain has stalled."""
    throttler = await open_throttler()
    crawler = BasicCrawler(
        request_manager=throttler,
        max_requests_per_crawl=1,
        # An overloaded system still runs `min_concurrency` tasks, so the throttled request keeps being dispatched
        # while the slow one is in flight.
        concurrency_settings=ConcurrencySettings(min_concurrency=2, desired_concurrency=2),
    )
    calls = 0
    stall_live = list[bool]()
    state = throttler._domain_states['throttled.placeholder.com']

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        nonlocal calls
        calls += 1
        if calls > MAX_HANDLER_CALLS:
            crawler.stop()
        if context.request.url == THROTTLED_URL:
            raise RequestThrottledError
        # This request keeps the stall from being reported while in flight, so watch the stall clock. It's of another
        # domain, so handling it doesn't reset that clock and the stall is live once the limit is reached.
        stall_live.append(
            await poll_until_condition(
                lambda: state.is_stall_candidate(datetime.now(UTC), MAX_DOMAIN_STALL), timeout=10
            )
        )

    # Added past the crawler, which would leave out the request over `max_requests_per_crawl`.
    await throttler.add_requests([THROTTLED_URL, 'https://free.placeholder.com/slow'])
    stats = await crawler.run()

    assert stall_live == [True]
    assert stats.requests_succeeded == 1


async def test_stall_waits_for_paced_domain() -> None:
    """A stalled domain doesn't end the crawl while a domain paced by its crawl-delay still has work."""
    paced_urls = [f'https://paced.placeholder.com/{i}' for i in range(3)]
    throttler = ThrottlingRequestManager(
        await RequestQueue.open(),
        domains=['throttled.placeholder.com', 'paced.placeholder.com'],
        request_manager_opener=RequestQueue.open,
        base_delay=timedelta(milliseconds=50),
        max_delay=timedelta(milliseconds=100),
        max_domain_stall=MAX_DOMAIN_STALL,
    )
    throttler.record_pacing_signal(MinIntervalSignal(paced_urls[0], interval=timedelta(seconds=1), scope='hostname'))
    crawler = BasicCrawler(request_manager=throttler)
    visited = list[str]()

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        visited.append(context.request.url)
        # A deferral every ~100 ms over a few seconds stays well below this.
        if len(visited) > 200:
            crawler.stop()
        if context.request.url == THROTTLED_URL:
            raise RequestThrottledError

    with pytest.raises(PersistentRateLimitError):
        await crawler.run([THROTTLED_URL, *paced_urls])

    assert set(paced_urls) <= set(visited)


async def test_stall_behind_tandem_raises(caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a stall reported through a `RequestManagerTandem` ends the crawl after the final statistics."""
    caplog.set_level(logging.INFO)
    queue = await RequestQueue.open()
    crawler = BasicCrawler(configure_logging=False, request_manager=RequestManagerTandem(RequestList([]), queue))
    monkeypatch.setattr(queue, 'check_readiness', AsyncMock(return_value=StalledStatus('stuck')))

    with pytest.raises(PersistentRateLimitError, match='Giving up: stuck'):
        await crawler.run()

    assert 'Final request statistics' in caplog.text


async def test_inner_held_429_is_deferred_and_stalls() -> None:
    """A rate-limited request held by `inner` moves into its domain's sub-manager and can stall the crawl."""
    throttler = await open_throttler()
    inner = throttler.inner
    assert inner is not None
    await inner.add_request(THROTTLED_URL)
    crawler = BasicCrawler(request_manager=throttler)
    calls = 0

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        nonlocal calls
        calls += 1
        if calls > MAX_HANDLER_CALLS:
            crawler.stop()
        raise RequestThrottledError

    with pytest.raises(PersistentRateLimitError):
        await crawler.run()

    assert (await inner.check_readiness()).status == 'finished'
    assert (await throttler.check_readiness()).status != 'finished'


@pytest.mark.parametrize(
    ('outcomes', 'expected_histogram'),
    [
        pytest.param(['429', 'ok'], [1], id='deferral-only'),
        pytest.param(['error', 'error', '429', 'ok'], [0, 0, 1], id='after-retries'),
    ],
)
async def test_deferral_not_counted_as_retry(
    outcomes: list[str], expected_histogram: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deferral doesn't show up in the retry histogram, while earlier retries still do."""
    throttler = await open_throttler_held_until_reclaim(monkeypatch)
    crawler = BasicCrawler(request_manager=throttler, max_request_retries=3)

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        outcome = outcomes.pop(0)
        if outcome == 'error':
            raise RuntimeError('Handler failed')
        if outcome == '429':
            raise RequestThrottledError

    stats = await crawler.run([THROTTLED_URL])

    assert outcomes == []
    assert stats.retry_histogram == expected_histogram


async def test_sigint_without_loop_signal_handlers(caplog: pytest.LogCaptureFixture) -> None:
    """SIGINT pauses the crawl on event loops without `add_signal_handler`, as on Windows."""
    crawler = BasicCrawler(
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
    )
    sigint_handler_before_run = signal.getsignal(signal.SIGINT)

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        signal.raise_signal(signal.SIGINT)
        # The pause lets the running request finish, so keep it running until the pause takes effect.
        await asyncio.sleep(0.5)

    with (
        patch.object(asyncio.get_running_loop(), 'add_signal_handler', side_effect=NotImplementedError),
        caplog.at_level(logging.INFO, logger='crawlee'),
    ):
        stats = await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com'])

    assert stats.requests_succeeded == 1
    assert 'Pausing...' in caplog.text
    assert 'The crawl was interrupted' in caplog.text
    assert signal.getsignal(signal.SIGINT) is sigint_handler_before_run


def _create_robots_txt_http_client(content: bytes = b'User-agent: *\nDisallow: /private') -> Mock:
    """Create an HTTP client double that serves a robots.txt file with `content`, by default disallowing `/private`."""
    http_client = Mock(spec=IHttpClient)
    response = MagicMock(status_code=200, read=AsyncMock(return_value=content))
    http_client.send_request = AsyncMock(return_value=response)
    return http_client


@pytest.mark.parametrize(
    'create_proxy_kwargs',
    [
        pytest.param(
            lambda: {'proxy_configuration': ProxyConfiguration(proxy_urls=['http://proxy.placeholder.com:8000'])},
            id='crawler-option',
        ),
        pytest.param(
            lambda: {
                'session_pool': SessionPool(
                    proxy_configuration=ProxyConfiguration(proxy_urls=['http://proxy.placeholder.com:8000'])
                )
            },
            id='passed-session-pool',
        ),
        pytest.param(
            lambda: {
                'session_pool': SessionPool(
                    create_session_settings={
                        'proxy_info': ProxyInfo(
                            url='http://proxy.placeholder.com:8000',
                            scheme='http',
                            hostname='proxy.placeholder.com',
                            port=8000,
                        )
                    }
                )
            },
            id='session-settings',
        ),
    ],
)
async def test_robots_txt_fetched_through_proxy(create_proxy_kwargs: Callable[[], dict[str, Any]]) -> None:
    """The robots.txt file is fetched through the proxy of a session from the crawler's own or a passed session pool."""
    http_client = _create_robots_txt_http_client()
    proxy_kwargs = create_proxy_kwargs()
    crawler = BasicCrawler(http_client=http_client, respect_robots_txt_file=True, **proxy_kwargs)

    async with proxy_kwargs.get('session_pool') or nullcontext():
        assert await crawler._is_allowed_based_on_robots_txt_file('https://site.placeholder.com/private') is False

    http_client.send_request.assert_awaited_once()
    assert http_client.send_request.call_args.args == ('https://site.placeholder.com/robots.txt',)
    assert http_client.send_request.call_args.kwargs['proxy_info'].url == 'http://proxy.placeholder.com:8000'


async def test_robots_txt_fetched_without_proxy_when_not_configured() -> None:
    """Without a proxy configuration, the robots.txt file is fetched directly."""
    http_client = _create_robots_txt_http_client()
    crawler = BasicCrawler(http_client=http_client, respect_robots_txt_file=True)

    assert await crawler._is_allowed_based_on_robots_txt_file('https://site.placeholder.com/private') is False

    http_client.send_request.assert_awaited_once()
    assert http_client.send_request.call_args.kwargs['proxy_info'] is None


async def test_robots_txt_fetch_timeout_allows_all_urls(monkeypatch: pytest.MonkeyPatch) -> None:
    """A robots.txt fetch that exceeds the timeout allows all URLs of the origin, and the fetch is not repeated."""
    monkeypatch.setattr(BasicCrawler, '_ROBOTS_TXT_TIMEOUT', timedelta(milliseconds=50))

    async def never_respond(*_: Any, **__: Any) -> None:
        await asyncio.Event().wait()

    http_client = Mock(spec=IHttpClient)
    http_client.send_request = AsyncMock(side_effect=never_respond)
    crawler = BasicCrawler(http_client=http_client, respect_robots_txt_file=True)

    assert await crawler._is_allowed_based_on_robots_txt_file('https://site.placeholder.com/private') is True
    assert await crawler._is_allowed_based_on_robots_txt_file('https://site.placeholder.com/other') is True

    assert http_client.send_request.call_count == 1


async def test_robots_txt_retry_takes_new_session() -> None:
    """A failed robots.txt fetch is repeated with a new session, which the pool creates while it has room."""
    proxy_urls: list[str | None] = ['http://proxy-1.placeholder.com:8000', 'http://proxy-2.placeholder.com:8000']
    http_client = _create_robots_txt_http_client()
    http_client.send_request.side_effect = [RuntimeError('The proxy failed.'), http_client.send_request.return_value]
    crawler = BasicCrawler(
        http_client=http_client,
        proxy_configuration=ProxyConfiguration(proxy_urls=proxy_urls),
        respect_robots_txt_file=True,
    )

    assert await crawler._is_allowed_based_on_robots_txt_file('https://site.placeholder.com/private') is False

    assert [call.kwargs['proxy_info'].url for call in http_client.send_request.call_args_list] == proxy_urls


async def test_robots_txt_failed_fetch_allows_all_urls() -> None:
    """When every robots.txt fetch attempt fails, all URLs of the origin are allowed, and the fetch is not repeated."""
    http_client = Mock(spec=IHttpClient)
    http_client.send_request = AsyncMock(side_effect=RuntimeError('No network in this test.'))
    crawler = BasicCrawler(http_client=http_client, respect_robots_txt_file=True)

    assert await crawler._is_allowed_based_on_robots_txt_file('https://site.placeholder.com/private') is True
    assert await crawler._is_allowed_based_on_robots_txt_file('https://site.placeholder.com/other') is True

    assert http_client.send_request.await_count == BasicCrawler._ROBOTS_TXT_MAX_ATTEMPTS


async def test_robots_txt_check_enters_own_pool() -> None:
    """`run()` checks its requests against robots.txt with its own session pool, and exits the pool."""
    http_client = _create_robots_txt_http_client()
    request_handler = AsyncMock()
    crawler = BasicCrawler(http_client=http_client, request_handler=request_handler, respect_robots_txt_file=True)

    await crawler.run(['https://site.placeholder.com/private', 'https://site.placeholder.com/public'])

    handled_urls = [handler_call.args[0].request.url for handler_call in request_handler.call_args_list]
    assert handled_urls == ['https://site.placeholder.com/public']
    assert not crawler._session_pool.active


async def test_robots_txt_needs_entered_session_pool() -> None:
    """`add_requests()` raises when it fetches robots.txt with a passed session pool that isn't entered."""
    http_client = _create_robots_txt_http_client()
    crawler = BasicCrawler(http_client=http_client, session_pool=SessionPool(), respect_robots_txt_file=True)

    with pytest.raises(RuntimeError, match='SessionPool passed to the crawler is not active'):
        await crawler.add_requests(['https://site.placeholder.com/private'])


async def test_robots_txt_proxy_lookup_error_allows_all_urls() -> None:
    """An error from `new_url_function` stays inside the robots.txt check, and nothing is fetched without a proxy."""
    http_client = _create_robots_txt_http_client()
    new_url_function = Mock(side_effect=RuntimeError('No proxy for this request.'))
    crawler = BasicCrawler(
        http_client=http_client,
        proxy_configuration=ProxyConfiguration(new_url_function=new_url_function),
        respect_robots_txt_file=True,
    )

    assert await crawler._is_allowed_based_on_robots_txt_file('https://site.placeholder.com/private') is True

    assert new_url_function.call_count == BasicCrawler._ROBOTS_TXT_MAX_ATTEMPTS
    http_client.send_request.assert_not_awaited()


@pytest.mark.parametrize(
    ('robots_txt', 'expected_signals'),
    [
        pytest.param(
            b'User-agent: *\nCrawl-delay: 5\nDisallow: /private',
            [MinIntervalSignal('https://site.placeholder.com/page', interval=timedelta(seconds=5), scope='hostname')],
            id='crawl-delay',
        ),
        pytest.param(b'User-agent: *\nDisallow: /private', [], id='no-crawl-delay'),
    ],
)
async def test_robots_txt_crawl_delay_reaches_throttling_request_manager(
    monkeypatch: pytest.MonkeyPatch, robots_txt: bytes, expected_signals: list[MinIntervalSignal]
) -> None:
    """A robots.txt `Crawl-delay` is passed to the `ThrottlingRequestManager`, and nothing is passed without one."""
    throttler = ThrottlingRequestManager(
        await RequestQueue.open(),
        domains=['site.placeholder.com'],
        request_manager_opener=RequestQueue.open,
    )
    record_pacing_signal = Mock(wraps=throttler.record_pacing_signal)
    monkeypatch.setattr(throttler, 'record_pacing_signal', record_pacing_signal)
    crawler = BasicCrawler(
        http_client=_create_robots_txt_http_client(robots_txt),
        request_manager=throttler,
        respect_robots_txt_file=True,
    )

    await crawler.add_requests(['https://site.placeholder.com/page'])

    assert record_pacing_signal.call_args_list == [call(signal) for signal in expected_signals]


async def test_add_requests_skips_urls_disallowed_by_robots_txt(caplog: pytest.LogCaptureFixture) -> None:
    """`add_requests` passes each URL disallowed by robots.txt to `on_skipped_request` and logs one warning."""
    crawler = BasicCrawler(
        http_client=_create_robots_txt_http_client(),
        respect_robots_txt_file=True,
        configure_logging=False,
    )
    on_skipped_request = AsyncMock()
    crawler.on_skipped_request(on_skipped_request)

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        await crawler.add_requests(
            [
                'https://site.placeholder.com/public',
                'https://site.placeholder.com/private/a',
                Request.from_url('https://site.placeholder.com/private/b'),
            ]
        )

    skipped = [(request.url, reason) for request, reason in (args.args for args in on_skipped_request.await_args_list)]
    assert sorted(skipped) == [
        ('https://site.placeholder.com/private/a', 'robots_txt'),
        ('https://site.placeholder.com/private/b', 'robots_txt'),
    ]
    warnings = [record for record in caplog.records if 'disallowed based on the robots.txt file' in record.getMessage()]
    assert len(warnings) == 1
    request_manager = await crawler.get_request_manager()
    assert await request_manager.get_total_count() == 1


async def test_run_raises_when_cancelled(caplog: pytest.LogCaptureFixture) -> None:
    """Cancelling the task that awaits `run()` raises `CancelledError` once the requests in progress finish."""
    caplog.set_level(logging.INFO, logger='crawlee')
    crawler = BasicCrawler(configure_logging=False)
    handler_started = asyncio.Event()
    release_handler = asyncio.Event()
    handler_finished = Mock()

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        handler_started.set()
        await release_handler.wait()
        handler_finished()

    run_task = asyncio.create_task(crawler.run(['https://a.placeholder.com']))
    await handler_started.wait()
    # The message shows that the caller's own cancellation propagates, not a new one.
    run_task.cancel('caller cancelled')
    # The crawl lets the running request finish before it ends.
    release_handler.set()

    with pytest.raises(asyncio.CancelledError, match='caller cancelled'):
        await run_task

    handler_finished.assert_called_once()
    assert 'Final request statistics' not in caplog.text


async def test_run_raises_timeout_error_on_timeout() -> None:
    """A timeout around `run()` raises `TimeoutError` once the requests in progress finish."""
    crawler = BasicCrawler(configure_logging=False)
    handler_finished = Mock()

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        # Expire the timeout while the request is in progress, and finish only once it has cancelled the run.
        run_timeout.reschedule(asyncio.get_running_loop().time())
        await poll_until_condition(run_timeout.expired)
        handler_finished()

    with pytest.raises(TimeoutError):
        async with asyncio.timeout(None) as run_timeout:
            await crawler.run(['https://a.placeholder.com'])

    handler_finished.assert_called_once()


async def test_run_raises_when_crawl_swallows_cancellation() -> None:
    """Cancelling the task that awaits `run()` raises `CancelledError` even when the crawl swallows the cancellation."""
    crawler = BasicCrawler(configure_logging=False)
    handler_started = asyncio.Event()
    release_handler = asyncio.Event()
    run_crawler = crawler._run_crawler

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        handler_started.set()
        await release_handler.wait()

    async def swallow_cancellation() -> None:
        with suppress(asyncio.CancelledError):
            await run_crawler()

    with patch.object(crawler, '_run_crawler', swallow_cancellation):
        run_task = asyncio.create_task(crawler.run(['https://a.placeholder.com']))
        await handler_started.wait()
        run_task.cancel()
        release_handler.set()

        with pytest.raises(asyncio.CancelledError):
            await run_task


async def test_repeated_cancellation_reclaims_request() -> None:
    """A request that a repeated cancellation of `run()` cuts short is reclaimed before `run()` raises."""
    crawler = BasicCrawler(configure_logging=False)
    handler_started = asyncio.Event()

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        handler_started.set()
        await asyncio.Event().wait()

    request_manager = await crawler.get_request_manager()
    reclaim_request = request_manager.reclaim_request

    async def slow_reclaim(request: Request, *, forefront: bool = False) -> ProcessedRequest | None:
        # Further cancellations land while the reclaim is still in progress.
        await asyncio.sleep(0.1)
        return await reclaim_request(request, forefront=forefront)

    with patch.object(request_manager, 'reclaim_request', side_effect=slow_reclaim):
        run_task = asyncio.create_task(crawler.run(['https://a.placeholder.com']))
        await handler_started.wait()

        # Like an anyio cancel scope, cancel at every await until `run()` gives up.
        while not run_task.done():
            run_task.cancel()
            await asyncio.sleep(0)

        with pytest.raises(asyncio.CancelledError):
            await run_task

    request = await request_manager.fetch_next_request()
    assert request is not None


async def test_sigint_after_caught_cancellation() -> None:
    """SIGINT ends the crawl gracefully even when the task that awaits `run()` caught an earlier cancellation."""
    crawler = BasicCrawler(
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
    )

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        signal.raise_signal(signal.SIGINT)
        # The pause lets the running request finish, so keep it running until the pause takes effect.
        await asyncio.sleep(0.5)

    async def run_after_caught_cancellation() -> FinalStatistics:
        with suppress(asyncio.CancelledError):
            await asyncio.Event().wait()

        return await crawler.run(['https://a.placeholder.com', 'https://b.placeholder.com'])

    run_task = asyncio.create_task(run_after_caught_cancellation())
    await asyncio.sleep(0)
    run_task.cancel()

    stats = await run_task

    assert stats.requests_succeeded == 1


@pytest.mark.parametrize(
    'loop_signal_handlers',
    [
        pytest.param(
            True,
            id='loop-signal-handler',
            marks=pytest.mark.skipif(sys.platform == 'win32', reason='Windows event loops have no signal handlers.'),
        ),
        pytest.param(False, id='signal-module-fallback'),
    ],
)
@pytest.mark.parametrize(
    'presses_apart',
    [
        pytest.param(True, id='presses-apart'),
        pytest.param(False, id='presses-in-one-loop-iteration'),
    ],
)
async def test_sigint_twice_cancels_requests(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    *,
    loop_signal_handlers: bool,
    presses_apart: bool,
) -> None:
    """A second SIGINT cancels every request in progress and stops the crawler from handling SIGINT."""
    crawler = BasicCrawler(
        configure_logging=False,
        concurrency_settings=ConcurrencySettings(desired_concurrency=3, max_concurrency=3),
    )

    if loop_signal_handlers:
        # `loop.remove_signal_handler` sets Python's default SIGINT handler.
        sigint_handler_after_removal = signal.default_int_handler
    else:
        # Without loop signal handlers, as on Windows, the crawler sets its SIGINT handler with `signal.signal` and
        # puts back the previous one.
        monkeypatch.setattr(asyncio.get_running_loop(), 'add_signal_handler', Mock(side_effect=NotImplementedError))
        sigint_handler_after_removal = signal.getsignal(signal.SIGINT)

    handler_started = Mock()
    handler_cancelled = Mock()

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        handler_started()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            handler_cancelled(signal.getsignal(signal.SIGINT))
            raise

    with caplog.at_level(logging.INFO, logger='crawlee'):
        urls = ['https://a.placeholder.com', 'https://b.placeholder.com', 'https://c.placeholder.com']
        run_task = asyncio.create_task(crawler.run(urls))
        await poll_until_condition(lambda: handler_started.call_count == 3)
        signal.raise_signal(signal.SIGINT)
        if presses_apart:
            await poll_until_condition(lambda: 'Pausing...' in caplog.text)
        signal.raise_signal(signal.SIGINT)
        done, _ = await asyncio.wait([run_task], timeout=5)

    assert run_task in done
    assert isinstance(run_task.result(), FinalStatistics)
    assert handler_cancelled.call_args_list == [call(sigint_handler_after_removal)] * 3


async def test_sigint_cancels_after_timeout(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """SIGINT cancels the requests that don't finish in time, and then returns the final statistics."""
    monkeypatch.setattr(BasicCrawler, '_SAFE_MIGRATION_WAIT', timedelta(milliseconds=50))
    crawler = BasicCrawler(configure_logging=False)

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        signal.raise_signal(signal.SIGINT)
        await asyncio.Event().wait()

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        run_task = asyncio.create_task(crawler.run(['https://a.placeholder.com']))
        done, _ = await asyncio.wait([run_task], timeout=5)

    assert run_task in done
    assert isinstance(run_task.result(), FinalStatistics)
    assert 'Cancelling the requests that did not finish within 0.05 seconds' in caplog.text


@pytest.mark.parametrize(
    'sigint_during',
    [
        pytest.param('request', id='timeout-during-teardown'),
        pytest.param('teardown', id='sigint-during-teardown'),
    ],
)
async def test_sigint_spares_teardown(monkeypatch: pytest.MonkeyPatch, sigint_during: str) -> None:
    """Neither SIGINT nor its timeout cuts short the teardown that starts after the requests in progress finished."""
    monkeypatch.setattr(BasicCrawler, '_SAFE_MIGRATION_WAIT', timedelta(milliseconds=50))
    persisted = AsyncMock()

    async def slow_listener() -> None:
        if sigint_during == 'teardown':
            signal.raise_signal(signal.SIGINT)

        await asyncio.sleep(0.2)
        await persisted()

    event_manager = service_locator.get_event_manager()
    event_manager.on(event=Event.PERSIST_STATE, listener=slow_listener)
    crawler = BasicCrawler(configure_logging=False)

    @crawler.router.default_handler
    async def handler(_context: BasicCrawlingContext) -> None:
        if sigint_during == 'request':
            signal.raise_signal(signal.SIGINT)

    try:
        await crawler.run(['https://a.placeholder.com'])
    finally:
        # The event manager emits the event again when it closes, with no crawler left to handle the SIGINT.
        event_manager.off(event=Event.PERSIST_STATE, listener=slow_listener)

    assert persisted.call_count == 1


async def test_sigint_before_dispatch_ends_crawl() -> None:
    """SIGINT before the dispatch starts ends the crawl without processing any request."""
    crawler = BasicCrawler(configure_logging=False)
    handler = AsyncMock()
    crawler.router.default_handler(handler)
    dispatch_requests = CrawlerRun.dispatch_requests

    async def delayed_dispatch(run: CrawlerRun) -> None:
        signal.raise_signal(signal.SIGINT)
        await asyncio.sleep(1)
        await dispatch_requests(run)

    with patch.object(CrawlerRun, 'dispatch_requests', delayed_dispatch):
        await crawler.run(['https://a.placeholder.com'])

    handler.assert_not_called()


async def test_concurrency_system_excludes_settings() -> None:
    """The settings configure the default concurrency system, so a supplied one leaves them nowhere to go."""
    with pytest.raises(ValueError, match='cannot be combined'):
        BasicCrawler(concurrency_settings=ConcurrencySettings(), concurrency_system=ConcurrencySystem())


async def test_inactive_concurrency_system_refused() -> None:
    """The crawler does not own a supplied system, so it refuses to run against one that was never entered."""
    crawler = BasicCrawler(concurrency_system=ConcurrencySystem(), request_handler=AsyncMock())

    with pytest.raises(RuntimeError, match='not active'):
        await crawler.run(['https://a.placeholder.com'])


async def test_shared_concurrency_system_caps_total() -> None:
    """Two crawlers sharing one system stay within its budget together, instead of each getting it in full."""
    running_count = 0
    max_running_count = 0

    async def handler(context: BasicCrawlingContext) -> None:
        nonlocal running_count, max_running_count
        running_count += 1
        max_running_count = max(max_running_count, running_count)
        await asyncio.sleep(0.05)
        running_count -= 1

    first_queue = await RequestQueue.open(name='first')
    second_queue = await RequestQueue.open(name='second')

    settings = ConcurrencySettings(min_concurrency=2, max_concurrency=2, desired_concurrency=2)

    async with ConcurrencySystem(settings) as concurrency_system:
        first = BasicCrawler(
            concurrency_system=concurrency_system,
            request_manager=first_queue,
            request_handler=handler,
        )
        second = BasicCrawler(
            concurrency_system=concurrency_system,
            request_manager=second_queue,
            request_handler=handler,
        )

        first_statistics, second_statistics = await asyncio.gather(
            first.run([f'https://a.placeholder.com/{i}' for i in range(5)]),
            second.run([f'https://b.placeholder.com/{i}' for i in range(5)]),
        )

    assert first_statistics.requests_succeeded == 5
    assert second_statistics.requests_succeeded == 5
    assert max_running_count == 2


async def test_concurrency_system_fresh_per_run() -> None:
    """A run never inherits the concurrency the previous one scaled to, nor its load snapshots."""
    crawler = BasicCrawler(request_handler=AsyncMock())

    assert crawler.concurrency_system is None

    await crawler.run(['https://a.placeholder.com'])
    first_system = crawler.concurrency_system

    await crawler.run(['https://b.placeholder.com'])

    assert first_system is not None
    assert crawler.concurrency_system is not first_system


async def test_borrowed_concurrency_system_reused() -> None:
    """A supplied system is exposed from the start and never replaced by a run."""
    async with ConcurrencySystem() as concurrency_system:
        crawler = BasicCrawler(concurrency_system=concurrency_system, request_handler=AsyncMock())

        assert crawler.concurrency_system is concurrency_system

        await crawler.run(['https://a.placeholder.com'])
        await crawler.run(['https://b.placeholder.com'])

        assert crawler.concurrency_system is concurrency_system


async def test_consumer_carries_crawler_id() -> None:
    """A crawler reaches the system as a consumer named by its `id`, on every run."""
    async with ConcurrencySystem() as concurrency_system:
        crawler = BasicCrawler(id='my-crawler', concurrency_system=concurrency_system, request_handler=AsyncMock())

        with patch.object(
            concurrency_system, 'try_register_task_start', wraps=concurrency_system.try_register_task_start
        ) as try_register_task_start:
            await crawler.run(['https://a.placeholder.com'])
            await crawler.run(['https://b.placeholder.com'])

    consumers = {booking.args[0] for booking in try_register_task_start.call_args_list}
    assert consumers == {ConcurrencyConsumer(id='my-crawler')}
