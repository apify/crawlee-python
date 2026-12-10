from __future__ import annotations

import asyncio
import inspect
import time
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Self, TypeVar, cast, overload
from unittest.mock import AsyncMock, MagicMock, Mock

from crawlee.http_clients._base import HttpResponse
from crawlee.http_clients._types import HttpClientInterface
from crawlee.request_loaders import ThrottlingRequestManager, _throttling_request_manager
from crawlee.storages import RequestQueue

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable
    from types import TracebackType

    import pytest
    from yarl import URL

    from crawlee import Request
    from crawlee.storage_backends.models import ProcessedRequest

T = TypeVar('T')


class PlainHttpClient:
    """An HTTP client that matches `HttpClientInterface` without inheriting from `BaseHttpClient`.

    It passes every request to the `send` mock.
    """

    def __init__(self) -> None:
        self.send = AsyncMock()
        self._active = False

    @property
    def active(self) -> bool:
        return self._active

    async def __aenter__(self) -> Self:
        self._active = True
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        self._active = False

    async def send_request(self, url: str, **kwargs: Any) -> HttpResponse:
        return await self.send(url, **kwargs)


def make_status_stream_client(
    responses: dict[str, list[tuple[int, bytes] | Exception]],
) -> tuple[AsyncMock, list[int]]:
    """Create a mock client that answers each URL with its next `(status, body)` response or raised exception.

    The last entry of a URL's sequence repeats for any further requests. The returned list records the status of
    every response served (exception entries are not recorded).
    """
    attempts: list[int] = []
    indexes: dict[str, int] = {}

    async def send_request(url: str, **_kwargs: Any) -> HttpResponse:
        sequence = responses[url]
        index = indexes.get(url, 0)
        indexes[url] = index + 1
        spec = sequence[min(index, len(sequence) - 1)]
        if isinstance(spec, Exception):
            raise spec

        status, body = spec
        attempts.append(status)

        async def read_stream() -> AsyncIterator[bytes]:
            if body:
                yield body

        response = MagicMock(spec=HttpResponse)
        response.status_code = status
        response.headers = {'content-type': 'application/xml; charset=utf-8'}
        response.read_stream = read_stream
        return cast('HttpResponse', response)

    client = AsyncMock(spec=HttpClientInterface)
    client.send_request.side_effect = send_request
    return client, attempts


async def open_throttler_held_until_reclaim(
    monkeypatch: pytest.MonkeyPatch,
    *,
    max_domain_stall: timedelta = timedelta(minutes=15),
) -> ThrottlingRequestManager[RequestQueue]:
    """Open a throttler for `throttled.placeholder.com` whose backoff lasts until the crawler gives a request back.

    The throttler runs on a stopped clock, and each reclaimed request moves it past the backoff, so a deferred request
    is dispatched right away.
    Once the domain has rate-limited for longer than `max_domain_stall`, reclaims stop moving the clock, so a deferred
    request sits out its cooldown in a stalled domain.
    """
    backoff = timedelta(minutes=1)
    clock = Mock()
    clock.now.return_value = datetime.now(UTC)
    monkeypatch.setattr(_throttling_request_manager, 'datetime', clock)
    throttler = ThrottlingRequestManager(
        await RequestQueue.open(),
        domains=['throttled.placeholder.com'],
        request_manager_opener=RequestQueue.open,
        base_delay=backoff,
        max_delay=backoff,
        max_domain_stall=max_domain_stall,
    )
    started_at = clock.now.return_value
    reclaim_request = throttler.reclaim_request

    async def reclaim_after_backoff(request: Request, *, forefront: bool = False) -> ProcessedRequest | None:
        if clock.now.return_value - started_at <= max_domain_stall:
            clock.now.return_value += backoff
        return await reclaim_request(request, forefront=forefront)

    monkeypatch.setattr(throttler, 'reclaim_request', reclaim_after_backoff)
    return throttler


async def maybe_await(value: Awaitable[T] | T) -> T:
    """Await `value` if it is awaitable, otherwise return it unchanged.

    Lets `poll_until_condition` accept both sync and async callables.
    """
    if inspect.isawaitable(value):
        return await cast('Awaitable[T]', value)
    return cast('T', value)


@overload
async def poll_until_condition(
    fn: Callable[[], Awaitable[T]],
    condition: Callable[[T], bool] = ...,
    *,
    timeout: float = ...,
    poll_interval: float = ...,
    backoff_factor: float = ...,
) -> T: ...
@overload
async def poll_until_condition(
    fn: Callable[[], T],
    condition: Callable[[T], bool] = ...,
    *,
    timeout: float = ...,
    poll_interval: float = ...,
    backoff_factor: float = ...,
) -> T: ...
async def poll_until_condition(
    fn: Callable[[], Awaitable[T] | T],
    condition: Callable[[T], bool] = bool,
    *,
    timeout: float = 5,
    poll_interval: float = 0.05,
    backoff_factor: float = 1,
) -> T:
    """Poll `fn` until `condition(result)` is True or the timeout expires.

    Polls `fn` at `poll_interval`-second intervals until `condition` is satisfied or `timeout` seconds have elapsed.
    Returns the last polled result regardless of whether the condition was met, so the caller can run its own
    assertion. The default condition checks for a truthy result.

    Use this instead of a fixed `asyncio.sleep` when waiting for some state to settle (e.g. autoscaling
    concurrency) that may take a variable amount of time. For highly variable waits, pass `backoff_factor` > 1
    to multiply the interval after each poll, covering a long timeout with few calls.
    """
    deadline = time.monotonic() + timeout
    delay = poll_interval
    result = await maybe_await(fn())
    while not condition(result):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        await asyncio.sleep(min(delay, remaining))
        delay *= backoff_factor
        result = await maybe_await(fn())
    return result


DEFAULT_URL = 'http://not-exists.com/'


def get_basic_sitemap(url: str | URL = DEFAULT_URL) -> str:
    return """
    <?xml version="1.0" encoding="UTF-8"?>
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
    <url>
    <loc>{url}</loc>
    <lastmod>2005-02-03</lastmod>
    <changefreq>monthly</changefreq>
    <priority>0.8</priority>
    </url>
    <url>
    <loc>{url}catalog?item=12&amp;desc=vacation_hawaii</loc>
    <changefreq>weekly</changefreq>
    </url>
    <url>
    <loc>{url}catalog?item=73&amp;desc=vacation_new_zealand</loc>
    <lastmod>2004-12-23</lastmod>
    <changefreq>weekly</changefreq>
    </url>
    <url>
    <loc>{url}catalog?item=74&amp;desc=vacation_newfoundland</loc>
    <lastmod>2004-12-23T18:00:15+00:00</lastmod>
    <priority>0.3</priority>
    </url>
    <url>
    <loc>{url}catalog?item=83&amp;desc=vacation_usa</loc>
    <lastmod>2004-11-23</lastmod>
    </url>
    </urlset>
    """.strip().format(url=url)


def get_basic_results(server_url: str | URL = DEFAULT_URL) -> set[str]:
    return {
        str(server_url),
        f'{server_url}catalog?item=12&desc=vacation_hawaii',
        f'{server_url}catalog?item=73&desc=vacation_new_zealand',
        f'{server_url}catalog?item=74&desc=vacation_newfoundland',
        f'{server_url}catalog?item=83&desc=vacation_usa',
    }
