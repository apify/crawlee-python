"""Tests for ThrottlingRequestManager - per-domain delay scheduling."""

from __future__ import annotations

import asyncio
import logging
from contextlib import contextmanager
from contextvars import copy_context
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from unittest.mock import AsyncMock, MagicMock, Mock, call, patch

import pytest

from crawlee._request import CrawlingRequest, Request, RequestState
from crawlee._service_locator import ServiceLocator, active_service_locator
from crawlee._service_locator import service_locator as public_service_locator
from crawlee._utils.http import parse_retry_after_header
from crawlee.configuration import Configuration
from crawlee.request_loaders import MinIntervalSignal, PacingSignal, RateLimitedSignal, WaitingStatus
from crawlee.request_loaders._throttling_request_manager import _EXHAUSTED_DOMAIN_TTL, ThrottlingRequestManager
from crawlee.storage_backends import FileSystemStorageBackend, MemoryStorageBackend
from crawlee.storages import KeyValueStore, RequestQueue
from crawlee.storages._transaction import StorageTransaction

if TYPE_CHECKING:
    from collections.abc import Generator, Sequence

    from crawlee.request_loaders import RequestLoaderStatus

THROTTLED_DOMAIN = 'throttled.com'
SECOND_THROTTLED_DOMAIN = 'slow.com'
NON_THROTTLED_DOMAIN = 'free.com'
TEST_DOMAINS = [THROTTLED_DOMAIN]

MANAGER_MODULE = 'crawlee.request_loaders._throttling_request_manager'
CLOCK_START = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture
def memory_storage_backend() -> MemoryStorageBackend:
    """Create a MemoryStorageBackend for testing."""
    return MemoryStorageBackend()


@pytest.fixture
def service_locator(memory_storage_backend: MemoryStorageBackend) -> ServiceLocator:
    """Create a ServiceLocator with MemoryStorageBackend for testing."""
    return ServiceLocator(storage_backend=memory_storage_backend)


@pytest.fixture
async def inner_queue(memory_storage_backend: MemoryStorageBackend) -> RequestQueue:
    """Create a real RequestQueue with MemoryStorageBackend."""
    return await RequestQueue.open(name='test-inner', storage_backend=memory_storage_backend)


@pytest.fixture
async def manager(inner_queue: RequestQueue, service_locator: ServiceLocator) -> ThrottlingRequestManager[RequestQueue]:
    """Create a ThrottlingRequestManager wrapping a real queue with test domains."""
    return ThrottlingRequestManager(
        inner_queue,
        domains=TEST_DOMAINS,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )


@pytest.fixture
def fs_service_locator() -> ServiceLocator:
    """Create a ServiceLocator backed by the file system, so storages survive a simulated restart."""
    return ServiceLocator(configuration=Configuration(purge_on_start=False), storage_backend=FileSystemStorageBackend())


@pytest.fixture
async def two_domain_manager(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> ThrottlingRequestManager[RequestQueue]:
    """Create a ThrottlingRequestManager with two throttled domains."""
    return ThrottlingRequestManager(
        inner_queue,
        domains=[THROTTLED_DOMAIN, SECOND_THROTTLED_DOMAIN],
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )


@pytest.fixture
async def site_manager(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> ThrottlingRequestManager[RequestQueue]:
    """Create a ThrottlingRequestManager that throttles `www.example.com` together with its whole site."""
    return ThrottlingRequestManager(
        inner_queue,
        domains=['www.example.com'],
        throttle_by='registrable_domain',
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )


@pytest.fixture
async def all_domains_manager(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> ThrottlingRequestManager[RequestQueue]:
    """Create a ThrottlingRequestManager that throttles every domain, at most two of them."""
    return ThrottlingRequestManager(
        inner_queue,
        domains='all',
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
        id='all',
        max_throttled_domains=2,
    )


@pytest.fixture
async def all_sites_manager(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> ThrottlingRequestManager[RequestQueue]:
    """Create a ThrottlingRequestManager that paces every site it meets, one request a minute."""
    return ThrottlingRequestManager(
        inner_queue,
        domains='all',
        throttle_by='registrable_domain',
        min_crawl_delay=timedelta(seconds=60),
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )


def _make_request(url: str) -> Request:
    """Helper to create a Request object."""
    return Request.from_url(url)


async def _add_and_handle(manager: ThrottlingRequestManager[RequestQueue], url: str) -> None:
    """Add a request through the manager, then fetch it and mark it as handled, so its RQ has nothing left."""
    await manager.add_request(url)
    request = await manager.fetch_next_request()
    assert request is not None
    await manager.mark_request_as_handled(request)


async def _dispatch(manager: ThrottlingRequestManager[RequestQueue], count: int) -> list[Request]:
    """Add `count` requests to the throttled domain and fetch them all."""
    await manager.add_requests([f'https://{THROTTLED_DOMAIN}/page{i}' for i in range(count)])
    requests = await _fetch_all(manager)
    assert len(requests) == count
    return requests


async def _fetch_all(manager: ThrottlingRequestManager[RequestQueue]) -> list[Request]:
    """Fetch requests until none can be dispatched."""
    requests = list[Request]()
    while (request := await manager.fetch_next_request()) is not None:
        requests.append(request)
    return requests


async def _cap_at_one(manager: ThrottlingRequestManager[RequestQueue], domain: str = THROTTLED_DOMAIN) -> None:
    """Let `domain` refuse one of two requests in flight, so it gets one request at a time from now on, unpaused."""
    await manager.add_requests([f'https://{domain}/before{i}' for i in range(2)])
    requests = await _fetch_all(manager)
    assert len(requests) == 2
    manager.record_pacing_signal(RateLimitedSignal(requests[0].url))
    for request in requests:
        await manager.mark_request_as_handled(request)


def _suspend_fetches(monkeypatch: pytest.MonkeyPatch, sub_manager: RequestQueue) -> None:
    """Suspend each fetch from `sub_manager`, as a backend that does I/O can. The memory one never does."""
    fetch = sub_manager.fetch_next_request

    async def suspending_fetch() -> Request | None:
        await asyncio.sleep(0)
        return await fetch()

    monkeypatch.setattr(sub_manager, 'fetch_next_request', AsyncMock(side_effect=suspending_fetch))


@contextmanager
def _frozen_clock() -> Generator[MagicMock]:
    """Freeze the manager's clock at `CLOCK_START`. Move it by reassigning `clock.now.return_value`."""
    with patch(f'{MANAGER_MODULE}.datetime') as clock:
        clock.now.return_value = CLOCK_START
        yield clock


async def _open_fs_manager(
    service_locator: ServiceLocator, domains: Sequence[str] | Literal['all'] = TEST_DOMAINS
) -> ThrottlingRequestManager[RequestQueue]:
    """Open a throttling manager over the persistent storage directory, as a fresh process would."""
    inner_queue = await RequestQueue.open(
        name='persistent-inner',
        storage_backend=service_locator.get_storage_backend(),
        configuration=service_locator.get_configuration(),
    )
    return ThrottlingRequestManager(
        inner_queue,
        domains=domains,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
        id='persistent',
    )


async def _restart_fs_manager(
    service_locator: ServiceLocator, domains: Sequence[str] | Literal['all'] = TEST_DOMAINS
) -> ThrottlingRequestManager[RequestQueue]:
    """Simulate a process restart by dropping cached storage instances and reopening the manager."""
    service_locator.storage_instance_manager.clear_cache()
    return await _open_fs_manager(service_locator, domains)


async def _persisted_domains(service_locator: ServiceLocator, key: str) -> list[str] | None:
    """Read the domain list that a manager with `domains='all'` persisted under `key`."""
    kvs = await KeyValueStore.open(
        storage_backend=service_locator.get_storage_backend(),
        configuration=service_locator.get_configuration(),
    )
    return await kvs.get_value(key)


# ── Request Routing Tests ─────────────────────────────────


async def test_add_request_routes_listed_domain_to_sub_manager(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """Requests for listed domains should be routed to their sub-manager, not inner."""
    request = _make_request(f'https://{THROTTLED_DOMAIN}/page1')
    await manager.add_request(request)

    # Inner manager should be empty — the request went to a sub-manager.
    assert (await inner_queue.check_readiness()).status == 'finished'
    assert THROTTLED_DOMAIN in manager._sub_managers

    # The sub-manager should have the request.
    assert await manager._sub_managers[THROTTLED_DOMAIN].get_total_count() == 1


async def test_add_request_routes_non_listed_domain_to_inner(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """Requests for non-listed domains should go to the inner manager."""
    request = _make_request(f'https://{NON_THROTTLED_DOMAIN}/page1')
    await manager.add_request(request)

    assert (await inner_queue.check_readiness()).status == 'ready'
    assert NON_THROTTLED_DOMAIN not in manager._sub_managers


async def test_add_request_with_string_url(
    manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """add_request should also work when given a plain URL string."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    assert THROTTLED_DOMAIN in manager._sub_managers
    assert await manager._sub_managers[THROTTLED_DOMAIN].get_total_count() == 1


async def test_domain_matching_is_case_insensitive(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> None:
    """Domains with mixed casing should match URLs whose hostnames yarl lowercases."""
    manager = ThrottlingRequestManager(
        inner_queue,
        domains=['Example.COM'],
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )

    await manager.add_request('https://EXAMPLE.com/page1')

    assert (await inner_queue.check_readiness()).status == 'finished'
    assert 'example.com' in manager._sub_managers
    assert await manager._sub_managers['example.com'].get_total_count() == 1

    # 429 bookkeeping must also flow through the lowercased state.
    manager.record_pacing_signal(RateLimitedSignal('https://Example.Com/page2'))
    assert manager._domain_states['example.com'].throttled_until > datetime.now(UTC)


@pytest.mark.parametrize(
    ('configured', 'url'),
    [
        pytest.param('xn--hky-ela4t.cz', 'https://háčky.cz/page', id='punycode-entry'),
        pytest.param('háčky.cz', 'https://xn--hky-ela4t.cz/page', id='punycode-url'),
        pytest.param('example.com', 'http://example.com./page', id='root-dot-in-url'),
        pytest.param('example.com.', 'http://example.com/page', id='root-dot-in-entry'),
        pytest.param('[::1]', 'http://[::1]:8080/page', id='bracketed-ipv6'),
        pytest.param('::1', 'http://[::1]:8080/page', id='bare-ipv6'),
        pytest.param('https://example.com/products', 'https://example.com/page', id='full-url'),
        pytest.param('example.com:8080/path:1', 'https://example.com:8080/page', id='scheme-less-url-with-colons'),
        pytest.param(' example.com ', 'https://example.com/page', id='padded-entry'),
    ],
)
async def test_domain_matching_normalizes_spelling(
    configured: str,
    url: str,
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> None:
    """A configured domain and a crawled URL must land on the same key however each of them is spelled."""
    manager = ThrottlingRequestManager(
        inner_queue,
        domains=[configured],
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )

    assert manager.record_pacing_signal(RateLimitedSignal(url)) is True


@pytest.mark.parametrize(
    'configured',
    [
        pytest.param('.', id='bare-root-dot'),
        pytest.param('[::1', id='unclosed-ipv6-bracket'),
        pytest.param('*.example.com', id='subdomain-wildcard'),
        pytest.param('example.com:8080:9090', id='stray-colons'),
        pytest.param('http://[]@', id='empty-host-after-bracketed-userinfo'),
    ],
)
async def test_unmatchable_domain_is_rejected(
    configured: str,
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> None:
    """An entry that cannot yield a matchable hostname is rejected at construction, not silently kept."""
    with pytest.raises(ValueError, match='not a valid hostname'):
        ThrottlingRequestManager(
            inner_queue,
            domains=[configured],
            request_manager_opener=RequestQueue.open,
            service_locator=service_locator,
        )


async def test_blank_domain_entries_are_ignored(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> None:
    """Blank entries are dropped rather than rejected, so a list built by splitting a string needs no pruning."""
    manager = ThrottlingRequestManager(
        inner_queue,
        domains=['', '   ', 'example.com'],
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )

    assert set(manager._domain_states) == {'example.com'}


async def test_add_requests_routes_mixed_domains(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """add_requests should split requests by domain and route them correctly."""
    throttled_req = _make_request(f'https://{THROTTLED_DOMAIN}/page1')
    free_req = _make_request(f'https://{NON_THROTTLED_DOMAIN}/page1')

    await manager.add_requests([throttled_req, free_req])

    # Inner gets the non-listed domain request.
    assert (await inner_queue.check_readiness()).status == 'ready'

    # Sub-manager gets the listed domain request.
    assert THROTTLED_DOMAIN in manager._sub_managers
    assert await manager._sub_managers[THROTTLED_DOMAIN].get_total_count() == 1


async def test_subdomains_apart_by_default(inner_queue: RequestQueue, service_locator: ServiceLocator) -> None:
    """By default, a listed subdomain doesn't throttle the other hosts of its site."""
    manager = ThrottlingRequestManager(
        inner_queue,
        domains=['www.example.com'],
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )
    await manager.add_request('https://api.example.com/page1')

    assert await inner_queue.get_total_count() == 1


async def test_listed_subdomain_covers_site(site_manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """With `registrable_domain`, every host of a listed subdomain's site shares one sub-manager."""
    await site_manager.add_requests(['https://api.example.com/page1', 'https://example.com/page2'])

    assert list(site_manager._sub_managers) == ['example.com']
    assert await site_manager._sub_managers['example.com'].get_total_count() == 2


async def test_rate_limit_paces_whole_site(site_manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """With `registrable_domain`, a 429 from one subdomain holds back the rest of its site."""
    await site_manager.add_request('https://api.example.com/page1')
    site_manager.record_pacing_signal(RateLimitedSignal('https://www.example.com/page2'))

    assert await site_manager.fetch_next_request() is None
    assert (await site_manager.check_readiness()).status == 'waiting'


@pytest.mark.parametrize(
    ('url', 'key'),
    [
        pytest.param('https://a.example.co.uk/', 'example.co.uk', id='multi-label-suffix'),
        pytest.param('http://[::1]/', '::1', id='ipv6'),
    ],
)
async def test_site_grouping_key(
    site_manager: ThrottlingRequestManager[RequestQueue],
    url: str,
    key: str,
) -> None:
    """With `registrable_domain`, a URL is keyed by its registrable domain, or by its hostname if it has none."""
    assert site_manager._extract_domain(url) == key


# ── Core Throttling Tests ─────────────────────────────────


async def test_429_of_lone_request_pauses_domain(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A 429 pauses a domain with one request in flight even if its cap allows more."""
    refused, *others = await _dispatch(manager, 10)
    manager.record_pacing_signal(RateLimitedSignal(refused.url))
    for request in [refused, *others]:
        await manager.mark_request_as_handled(request)
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/lone')
    [lone] = await _fetch_all(manager)

    with _frozen_clock() as clock:
        manager.record_pacing_signal(RateLimitedSignal(lone.url))
        await manager.reclaim_request(lone)
        assert await manager.check_readiness() == WaitingStatus(ready_at=CLOCK_START + manager._base_delay)

        # The cap went down too, so the domain gets one request after the pause.
        clock.now.return_value += manager._base_delay
        await manager.add_request(f'https://{THROTTLED_DOMAIN}/more')
        assert len(await _fetch_all(manager)) == 1


async def test_429_caps_domain_without_pause(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A 429 caps the domain at 70% of its requests in flight, and the next 429 lowers the cap from there."""
    requests = await _dispatch(manager, 10)
    for expected_count in (7, 4, 2, 1):
        assert manager.record_pacing_signal(RateLimitedSignal(requests[0].url)) is True
        for request in requests:
            await manager.reclaim_request(request)

        requests = await _fetch_all(manager)
        assert len(requests) == expected_count


async def test_rate_limit_refused_unconfigured(
    manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """A rate-limited signal should return False (no-op) when the URL's domain is not in the configured list."""
    assert manager.record_pacing_signal(RateLimitedSignal(f'https://{NON_THROTTLED_DOMAIN}/page1')) is False
    assert manager._domain_states[THROTTLED_DOMAIN].consecutive_429_count == 0


async def test_different_domains_independent(two_domain_manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Throttling one domain should NOT affect other domains."""
    two_domain_manager.record_pacing_signal(RateLimitedSignal(f'https://{THROTTLED_DOMAIN}/page1'))
    now = datetime.now(UTC)
    assert two_domain_manager._domain_states[THROTTLED_DOMAIN].throttled_until > now
    assert two_domain_manager._domain_states[SECOND_THROTTLED_DOMAIN].throttled_until <= now


@pytest.mark.parametrize(
    'path',
    [
        pytest.param('page{}', id='own-urls'),
        pytest.param('graphql', id='shared-url'),
    ],
)
async def test_burst_of_429s_counts_once(manager: ThrottlingRequestManager[RequestQueue], path: str) -> None:
    """Requests in flight when the limit was hit all return 429, but they are a single rate-limit event."""
    urls = [f'https://{THROTTLED_DOMAIN}/{path.format(i)}' for i in range(20)]
    await manager.add_requests([Request.from_url(url, unique_key=str(i)) for i, url in enumerate(urls)])
    burst = [await manager.fetch_next_request() for _ in range(10)]

    # Each refused request makes room for the next one as soon as the lowered cap allows it.
    dispatched = list[Request]()
    for request in burst:
        assert request is not None
        assert manager.record_pacing_signal(RateLimitedSignal(request.url)) is True
        await manager.reclaim_request(request)
        dispatched.extend(await _fetch_all(manager))

    assert len(dispatched) == 7


@pytest.mark.parametrize(
    ('path', 'next_cap'),
    [
        pytest.param('page{}', 4, id='own-urls'),
        # The first 429 of the next burst is taken for the slow request's, so the second one lowers the cap.
        pytest.param('graphql', 3, id='shared-url'),
    ],
)
async def test_slow_request_hides_no_later_429(
    manager: ThrottlingRequestManager[RequestQueue], path: str, next_cap: int
) -> None:
    """The next burst lowers the cap even while a request sent before the previous decrease is still in flight."""
    urls = [f'https://{THROTTLED_DOMAIN}/{path.format(i)}' for i in range(9)]
    await manager.add_requests([Request.from_url(url, unique_key=str(i)) for i, url in enumerate(urls)])
    _slow, *burst = await _fetch_all(manager)

    # The slow request keeps one slot of each cap.
    for expected_count in (6 - 1, next_cap - 1):
        for request in burst:
            manager.record_pacing_signal(RateLimitedSignal(request.url))
            await manager.reclaim_request(request)
        burst = await _fetch_all(manager)
        assert len(burst) == expected_count


async def test_only_first_cap_and_pauses_log_info(
    manager: ThrottlingRequestManager[RequestQueue], caplog: pytest.LogCaptureFixture
) -> None:
    """A 429 logs the cap and the delay, at INFO for the domain's first cap and for pauses, and at DEBUG otherwise."""
    requests = await _dispatch(manager, 3)

    with caplog.at_level(logging.DEBUG, logger=MANAGER_MODULE):
        # Only the last 429 comes with a single request in flight.
        for _ in range(3):
            manager.record_pacing_signal(RateLimitedSignal(requests[0].url))
            for request in requests:
                await manager.reclaim_request(request)
            requests = await _fetch_all(manager)

    prefix = f'Rate limit (429) detected for domain "{THROTTLED_DOMAIN}"'
    logged = [(record.levelno, record.message) for record in caplog.records if record.message.startswith(prefix)]
    assert logged == [
        (logging.INFO, f'{prefix} (concurrency cap: 2, delay: 0.0s)'),
        (logging.DEBUG, f'{prefix} (concurrency cap: 1, delay: 0.0s)'),
        (logging.INFO, f'{prefix} (concurrency cap: 1, delay: 2.0s)'),
    ]


@pytest.mark.parametrize(
    'waits',
    [
        pytest.param([timedelta(seconds=30), None], id='first-429'),
        pytest.param([None, timedelta(seconds=30)], id='late-429'),
    ],
)
async def test_requested_wait_pauses_domain(
    manager: ThrottlingRequestManager[RequestQueue], waits: list[timedelta | None]
) -> None:
    """A wait that any 429 of a burst asks for pauses the domain, and the cap holds once the wait ends."""
    requests = await _dispatch(manager, 10)
    burst_waits = [*waits, *[None] * 8]

    with _frozen_clock() as clock:
        for request, wait in zip(requests, burst_waits, strict=True):
            manager.record_pacing_signal(RateLimitedSignal(request.url, wait=wait))
            await manager.reclaim_request(request)
        clock.now.return_value += timedelta(seconds=29)
        assert await manager.fetch_next_request() is None

        clock.now.return_value += timedelta(seconds=1)
        assert len(await _fetch_all(manager)) == 7


async def test_requested_wait_keeps_backoff_step(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A pause the domain asked for doesn't count as a step of the exponential backoff."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    state = manager._domain_states[THROTTLED_DOMAIN]

    with _frozen_clock() as clock:
        manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(seconds=5)))
        clock.now.return_value = state.backoff_until
        manager.record_pacing_signal(RateLimitedSignal(url))

        assert state.backoff_until == clock.now.return_value + manager._base_delay


async def test_handled_requests_raise_cap(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """While the domain stays at its cap, about as many handled requests as the cap raise it by one."""
    requests = await _dispatch(manager, 6)
    manager.record_pacing_signal(RateLimitedSignal(requests[0].url))
    for request in requests:
        await manager.reclaim_request(request)

    await manager.add_requests([f'https://{THROTTLED_DOMAIN}/more{i}' for i in range(10)])
    requests = await _fetch_all(manager)
    assert len(requests) == 4

    # Each handled request adds `1 / cap`, so the fifth one takes the cap from 4.92 to 5.12.
    dispatched_counts = list[int]()
    for _ in range(5):
        await manager.mark_request_as_handled(requests.pop())
        dispatched = await _fetch_all(manager)
        requests.extend(dispatched)
        dispatched_counts.append(len(dispatched))
    assert dispatched_counts == [1, 1, 1, 1, 2]


async def test_cap_recovers_fast_after_block(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """After a run of refusals, each handled request raises the cap by one, up to where the first 429 lowered it."""
    requests = await _dispatch(manager, 10)
    await manager.add_requests([f'https://{THROTTLED_DOMAIN}/more{i}' for i in range(20)])
    for expected_count in (7, 4, 2, 1):
        # A request sent before the 429 can still be handled, which doesn't end the run of refusals.
        refused, accepted, *others = requests
        manager.record_pacing_signal(RateLimitedSignal(refused.url))
        await manager.mark_request_as_handled(accepted)
        for request in [refused, *others]:
            await manager.reclaim_request(request)

        requests = await _fetch_all(manager)
        assert len(requests) == expected_count

    in_flight_counts = list[int]()
    for _ in range(7):
        await manager.mark_request_as_handled(requests.pop())
        requests.extend(await _fetch_all(manager))
        in_flight_counts.append(len(requests))
    assert in_flight_counts == [2, 3, 4, 5, 6, 7, 7]


async def test_429_during_recovery_ends_it(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A 429 after a request was handled under the lowered cap starts a new run, so the cap grows slowly from there."""
    requests = await _dispatch(manager, 10)
    await manager.add_requests([f'https://{THROTTLED_DOMAIN}/more{i}' for i in range(10)])
    for _ in range(2):
        manager.record_pacing_signal(RateLimitedSignal(requests[0].url))
        for request in requests:
            await manager.reclaim_request(request)
        requests = await _fetch_all(manager)
    assert len(requests) == 4

    await manager.mark_request_as_handled(requests.pop())
    requests.extend(await _fetch_all(manager))
    assert len(requests) == 5

    manager.record_pacing_signal(RateLimitedSignal(requests[0].url))
    for request in requests:
        await manager.reclaim_request(request)
    requests = await _fetch_all(manager)
    assert len(requests) == 3

    await manager.mark_request_as_handled(requests.pop())
    requests.extend(await _fetch_all(manager))
    assert len(requests) == 3


async def test_handled_below_cap_ends_refusals(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A request handled far below the cap doesn't raise it, but the next 429 still starts a new run of refusals."""
    requests = await _dispatch(manager, 10)
    manager.record_pacing_signal(RateLimitedSignal(requests[0].url))
    for request in requests:
        await manager.reclaim_request(request)
    lone = await manager.fetch_next_request()
    assert lone is not None
    await manager.mark_request_as_handled(lone)

    requests = await _fetch_all(manager)
    assert len(requests) == 7
    manager.record_pacing_signal(RateLimitedSignal(requests[0].url))
    for request in requests:
        await manager.reclaim_request(request)
    requests = await _fetch_all(manager)
    assert len(requests) == 4

    # The second 429 lowered the cap to where it now grows slowly from.
    await manager.mark_request_as_handled(requests.pop())
    requests.extend(await _fetch_all(manager))
    assert len(requests) == 4


async def test_requests_before_429_keep_cap(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A request that filled the cap before a 429 lowered it doesn't raise it when it's handled."""
    for request in await _dispatch(manager, 3):
        manager.record_pacing_signal(RateLimitedSignal(request.url))
        await manager.reclaim_request(request)
    refused, other = await _fetch_all(manager)

    manager.record_pacing_signal(RateLimitedSignal(refused.url))
    await manager.mark_request_as_handled(other)
    await manager.reclaim_request(refused)

    await manager.add_requests([f'https://{THROTTLED_DOMAIN}/more{i}' for i in range(3)])
    assert len(await _fetch_all(manager)) == 1


@pytest.mark.parametrize(
    ('held_count', 'expected_cap'),
    [
        pytest.param(4, 7, id='two-below-cap'),
        pytest.param(5, 8, id='one-below-cap'),
    ],
)
async def test_unfilled_cap_is_not_raised(
    manager: ThrottlingRequestManager[RequestQueue], held_count: int, expected_cap: int
) -> None:
    """Handled requests raise the cap of 7 only if they brought the domain to it or one request below it."""
    for request in await _dispatch(manager, 10):
        manager.record_pacing_signal(RateLimitedSignal(request.url))
        await manager.reclaim_request(request)
    await manager.add_requests([f'https://{THROTTLED_DOMAIN}/more{i}' for i in range(20)])

    held = [await manager.fetch_next_request() for _ in range(held_count)]
    for _ in range(8):
        handled = await manager.fetch_next_request()
        assert handled is not None
        await manager.mark_request_as_handled(handled)

    assert len(held) + len(await _fetch_all(manager)) == expected_cap


async def test_skipped_request_keeps_cap(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A request skipped before it was sent frees its slot, but doesn't raise the cap or end the 429 run."""
    state = manager._domain_states[THROTTLED_DOMAIN]
    await _cap_at_one(manager)

    with _frozen_clock() as clock:
        [refused] = await _dispatch(manager, 1)
        manager.record_pacing_signal(RateLimitedSignal(refused.url))
        await manager.reclaim_request(refused)
        clock.now.return_value = state.backoff_until

        [request] = await _fetch_all(manager)
        skipped = CrawlingRequest.from_request(request)
        skipped.state = RequestState.SKIPPED
        await manager.mark_request_as_handled(skipped)

        assert state.consecutive_429_count == 1
        assert state.rate_limited_since == CLOCK_START
        await manager.add_requests([f'https://{THROTTLED_DOMAIN}/more{i}' for i in range(3)])
        assert len(await _fetch_all(manager)) == 1


async def test_repeated_reclaim_frees_one_slot(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Reclaiming a request again, as the crawler does after a timeout, frees no slot of another request."""
    refused, _, _ = await _dispatch(manager, 3)
    manager.record_pacing_signal(RateLimitedSignal(refused.url))
    await manager.reclaim_request(refused)
    await manager.reclaim_request(refused)

    # The other two requests still fill the cap.
    assert await manager.fetch_next_request() is None


@pytest.mark.parametrize(
    ('in_flight', 'goes_first'),
    [
        pytest.param(2, False, id='one-slot'),
        pytest.param(3, True, id='two-slots'),
    ],
)
async def test_refused_request_yields_last_slot(
    manager: ThrottlingRequestManager[RequestQueue], in_flight: int, *, goes_first: bool
) -> None:
    """A refused request goes to the front again, unless the domain gets one request at a time and others wait."""
    refused, *others = await _dispatch(manager, in_flight)
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/waiting')
    manager.record_pacing_signal(RateLimitedSignal(refused.url))
    for request in others:
        await manager.mark_request_as_handled(request)
    await manager.reclaim_request(refused, forefront=True)

    next_request = await manager.fetch_next_request()

    assert next_request is not None
    assert (next_request.url == refused.url) is goes_first


async def test_capped_domain_reads_as_waiting(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A domain at its cap waits without a known end, and is ready once a request is given back."""
    await _cap_at_one(manager)
    [request] = await _dispatch(manager, 1)
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/more')
    assert await manager.check_readiness() == WaitingStatus()

    await manager.mark_request_as_handled(request)

    assert (await manager.check_readiness()).status == 'ready'


@pytest.mark.parametrize(
    'cooling_domain',
    [
        pytest.param(THROTTLED_DOMAIN, id='same-domain'),
        pytest.param(SECOND_THROTTLED_DOMAIN, id='other-domain'),
    ],
)
async def test_capped_domain_keeps_wake_up(
    two_domain_manager: ThrottlingRequestManager[RequestQueue], cooling_domain: str
) -> None:
    """A domain at its cap doesn't hide when a cooldown ends, its own or another domain's."""
    await _cap_at_one(two_domain_manager)
    await _dispatch(two_domain_manager, 1)
    cooling_url = f'https://{cooling_domain}/cooling'
    await two_domain_manager.add_requests([f'https://{THROTTLED_DOMAIN}/more', cooling_url])

    with _frozen_clock():
        two_domain_manager.record_pacing_signal(RateLimitedSignal(cooling_url, wait=timedelta(seconds=10)))
        status = await two_domain_manager.check_readiness()

    assert status == WaitingStatus(ready_at=CLOCK_START + timedelta(seconds=10))


async def test_shared_unique_key_takes_two_slots(
    manager: ThrottlingRequestManager[RequestQueue], inner_queue: RequestQueue
) -> None:
    """Requests of a domain that share a unique key, one held by `inner`, each count as in flight."""
    urls = [f'https://{THROTTLED_DOMAIN}/page{i}' for i in range(3)]
    await inner_queue.add_request(Request.from_url(urls[0], unique_key='shared'))
    await manager.add_requests([Request.from_url(urls[1], unique_key='shared'), urls[2]])
    requests = await _fetch_all(manager)
    assert {request.url for request in requests} == set(urls)

    manager.record_pacing_signal(RateLimitedSignal(requests[0].url))
    for request in requests:
        await manager.mark_request_as_handled(request)

    # The cap is 70% of three requests in flight.
    await manager.add_requests([f'https://{THROTTLED_DOMAIN}/more{i}' for i in range(3)])
    assert len(await _fetch_all(manager)) == 2


async def test_purge_frees_abandoned_slots(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Requests that were never given back before a purge don't count against the domain's next cap."""
    await _dispatch(manager, 3)
    await manager.purge()

    await _cap_at_one(manager)
    await manager.add_requests([f'https://{THROTTLED_DOMAIN}/more{i}' for i in range(3)])
    assert len(await _fetch_all(manager)) == 1


async def test_purge_during_fetch_keeps_cap(
    manager: ThrottlingRequestManager[RequestQueue], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A purge while a fetch is suspended doesn't let the domain exceed its next cap."""
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    sub_manager = manager._sub_managers[THROTTLED_DOMAIN]
    entered = asyncio.Event()
    release = asyncio.Event()

    async def suspended_fetch() -> None:
        entered.set()
        await release.wait()

    with monkeypatch.context() as m:
        m.setattr(sub_manager, 'fetch_next_request', AsyncMock(side_effect=suspended_fetch))
        fetch = asyncio.create_task(manager.fetch_next_request())
        await entered.wait()
        await manager.purge()
        release.set()
        assert await fetch is None

    await _cap_at_one(manager)
    await manager.add_requests([f'https://{THROTTLED_DOMAIN}/more{i}' for i in range(3)])
    assert len(await _fetch_all(manager)) == 1


async def test_capped_domain_moves_inner_requests(
    manager: ThrottlingRequestManager[RequestQueue], inner_queue: RequestQueue
) -> None:
    """An inner request counts against its domain's cap, and the ones beyond the cap move into the sub-manager."""
    await _cap_at_one(manager)
    await inner_queue.add_requests([f'https://{THROTTLED_DOMAIN}/page{i}' for i in range(3)])

    assert len(await _fetch_all(manager)) == 1

    assert await inner_queue.get_handled_count() == 2
    assert await manager._sub_managers[THROTTLED_DOMAIN].get_pending_count() == 2


async def test_late_429s_keep_backoff_growing(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """The backoff keeps doubling when each 429 comes longer after the pause than the pause lasted."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    state = manager._domain_states[THROTTLED_DOMAIN]

    with _frozen_clock() as clock:
        for _ in range(5):
            clock.now.return_value = max(clock.now.return_value, state.backoff_until) + manager._max_delay
            manager.record_pacing_signal(RateLimitedSignal(url))

        assert state.backoff_until == clock.now.return_value + manager._base_delay * 2**4


@pytest.mark.parametrize(
    ('base_delay', 'windows'),
    [
        pytest.param(timedelta(seconds=2), 20, id='default-base-delay'),
        pytest.param(timedelta(seconds=2), 60, id='sustained-rate-limiting'),
        pytest.param(timedelta(hours=6), 40, id='base-delay-in-hours'),
    ],
)
async def test_max_delay_cap(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    base_delay: timedelta,
    windows: int,
) -> None:
    """Backoff caps at `max_delay` and keeps the doubling representable however long the domain rate-limits."""
    manager = ThrottlingRequestManager(
        inner_queue,
        domains=TEST_DOMAINS,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
        base_delay=base_delay,
    )
    url = f'https://{THROTTLED_DOMAIN}/page1'
    state = manager._domain_states[THROTTLED_DOMAIN]

    with _frozen_clock() as clock:
        for _ in range(windows):
            armed_at = clock.now.return_value
            manager.record_pacing_signal(RateLimitedSignal(url))
            # Step just past the window.
            clock.now.return_value = state.backoff_until + timedelta(milliseconds=1)

        assert state.consecutive_429_count == windows
        assert state.backoff_until - armed_at == manager._max_delay


async def test_retry_after_header_priority(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Explicit Retry-After should override exponential backoff."""
    url = f'https://{THROTTLED_DOMAIN}/page1'

    manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(seconds=30)))

    state = manager._domain_states[THROTTLED_DOMAIN]
    now = datetime.now(UTC)
    actual_delay = state.throttled_until - now

    assert actual_delay > timedelta(seconds=28)
    assert actual_delay <= timedelta(seconds=31)


async def test_retry_after_exceeding_max_delay_logs_warning(
    manager: ThrottlingRequestManager[RequestQueue],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A Retry-After value above max_delay should still be capped, but emit a warning."""
    url = f'https://{THROTTLED_DOMAIN}/page1'

    with caplog.at_level('WARNING', logger='crawlee.request_loaders._throttling_request_manager'):
        manager.record_pacing_signal(RateLimitedSignal(url, wait=manager._max_delay + timedelta(seconds=240)))

    state = manager._domain_states[THROTTLED_DOMAIN]
    actual_delay = state.throttled_until - datetime.now(UTC)
    assert actual_delay <= manager._max_delay + timedelta(seconds=1)

    warnings = [r for r in caplog.records if r.levelname == 'WARNING']
    assert len(warnings) == 1
    assert 'requested wait' in warnings[0].message
    assert THROTTLED_DOMAIN in warnings[0].message


async def test_retry_after_zero_falls_back_to_backoff(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A zero Retry-After is no delay at all, so the exponential backoff should still engage."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    state = manager._domain_states[THROTTLED_DOMAIN]

    with _frozen_clock() as clock:
        manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(0)))

        assert state.backoff_until == clock.now.return_value + manager._base_delay


async def test_capping_warning_names_the_backoff_on_zero_retry_after(
    manager: ThrottlingRequestManager[RequestQueue],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A zero Retry-After falls through to the backoff, so the capping warning must not blame the header."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    state = manager._domain_states[THROTTLED_DOMAIN]

    with caplog.at_level('WARNING', logger=MANAGER_MODULE), _frozen_clock() as clock:
        for _ in range(20):
            manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(0)))
            clock.now.return_value = state.backoff_until + timedelta(milliseconds=1)

    warnings = [r for r in caplog.records if r.levelname == 'WARNING']
    assert warnings
    assert all('exponential backoff' in r.message for r in warnings)


async def test_handled_request_resets_backoff(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """After a handled request of the domain, the backoff starts over at `base_delay`."""
    state = manager._domain_states[THROTTLED_DOMAIN]
    delays = list[timedelta]()
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    with _frozen_clock() as clock:
        for is_handled in (False, False, True, False):
            [request] = await _fetch_all(manager)
            if is_handled:
                await manager.mark_request_as_handled(request)
                await manager.add_request(f'https://{THROTTLED_DOMAIN}/page2')
                continue
            manager.record_pacing_signal(RateLimitedSignal(request.url))
            await manager.reclaim_request(request)
            delays.append(state.backoff_until - clock.now.return_value)
            clock.now.return_value = state.backoff_until

    assert delays == [manager._base_delay, manager._base_delay * 2, manager._base_delay]


# ── Crawl-Delay Integration Tests ─────────────────────────


async def test_crawl_delay_integration(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A min-interval signal should record the delay for the domain."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    manager.record_pacing_signal(MinIntervalSignal(url, interval=timedelta(seconds=5), scope='hostname'))

    state = manager._domain_states[THROTTLED_DOMAIN]
    assert state.crawl_delay == timedelta(seconds=5)


@pytest.mark.parametrize(
    ('later', 'expected'),
    [
        pytest.param(timedelta(seconds=9), timedelta(seconds=9), id='longer-raises'),
        pytest.param(timedelta(seconds=2), timedelta(seconds=5), id='shorter-ignored'),
    ],
)
async def test_min_interval_keeps_longest_value(
    manager: ThrottlingRequestManager[RequestQueue],
    later: timedelta,
    expected: timedelta,
) -> None:
    """A later min-interval signal is accepted and can raise the crawl-delay, but never lowers it."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    manager.record_pacing_signal(MinIntervalSignal(url, interval=timedelta(seconds=5), scope='hostname'))

    accepted = manager.record_pacing_signal(MinIntervalSignal(url, interval=later, scope='hostname'))

    assert accepted is True
    assert manager._domain_states[THROTTLED_DOMAIN].crawl_delay == expected


async def test_site_keeps_longest_crawl_delay(site_manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """With `registrable_domain`, the longest crawl-delay among the hosts of a site paces the whole site."""
    site_manager.record_pacing_signal(
        MinIntervalSignal('https://www.example.com/page1', interval=timedelta(seconds=5), scope='hostname')
    )

    accepted = site_manager.record_pacing_signal(
        MinIntervalSignal('https://api.example.com/page1', interval=timedelta(seconds=9), scope='hostname')
    )

    assert accepted is True
    assert site_manager._domain_states['example.com'].crawl_delay == timedelta(seconds=9)


async def test_min_interval_refused_unconfigured(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A min-interval signal for a domain not in the configured list is a no-op."""
    signal = MinIntervalSignal(f'https://{NON_THROTTLED_DOMAIN}/page1', interval=timedelta(seconds=5), scope='hostname')

    assert manager.record_pacing_signal(signal) is False
    assert manager._domain_states[THROTTLED_DOMAIN].crawl_delay is None


@pytest.mark.parametrize(
    'signal',
    [
        pytest.param(RateLimitedSignal(f'https://{THROTTLED_DOMAIN}/page1', scope='site'), id='rate-limited'),
        pytest.param(
            MinIntervalSignal(f'https://{THROTTLED_DOMAIN}/page1', interval=timedelta(seconds=5), scope='site'),
            id='min-interval',
        ),
        pytest.param(RateLimitedSignal(f'https://{NON_THROTTLED_DOMAIN}/page1', scope='site'), id='unconfigured'),
        pytest.param(
            RateLimitedSignal(f'https://{THROTTLED_DOMAIN}/page1', scope='registrable_domain'), id='registrable-domain'
        ),
    ],
)
async def test_unknown_scope_raises(manager: ThrottlingRequestManager[RequestQueue], signal: PacingSignal) -> None:
    """A signal scoped wider than a hostname, or in a vocabulary the manager doesn't know, is rejected."""
    with pytest.raises(ValueError, match='Cannot honor a pacing signal scoped to'):
        manager.record_pacing_signal(signal)


@pytest.mark.parametrize(
    'scope',
    [
        pytest.param(None, id='no-scope'),
        pytest.param('hostname', id='hostname'),
    ],
)
async def test_hostname_scope_is_honored(manager: ThrottlingRequestManager[RequestQueue], scope: str | None) -> None:
    """A signal with no scope or scoped to a hostname is applied to the URL's domain."""
    assert manager.record_pacing_signal(RateLimitedSignal(f'https://{THROTTLED_DOMAIN}/page1', scope=scope)) is True


async def test_unknown_reason_is_refused(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A signal with a reason the manager doesn't handle is refused, even with a scope it can't honor."""
    signal = Mock(reason='future', scope='site', url=f'https://{THROTTLED_DOMAIN}/page1')

    assert manager.record_pacing_signal(signal) is False


async def test_registrable_scope_hints_option(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Rejecting a `registrable_domain` scope points at `throttle_by`."""
    signal = RateLimitedSignal(f'https://{THROTTLED_DOMAIN}/page1', scope='registrable_domain')

    with pytest.raises(ValueError, match="throttle_by='registrable_domain'"):
        manager.record_pacing_signal(signal)


@pytest.mark.parametrize(
    'scope',
    [
        pytest.param(None, id='no-scope'),
        pytest.param('hostname', id='hostname'),
        pytest.param('registrable_domain', id='registrable-domain'),
    ],
)
async def test_site_scopes_are_honored(site_manager: ThrottlingRequestManager[RequestQueue], scope: str | None) -> None:
    """With `registrable_domain`, a signal scoped to the site or to one of its hostnames is applied to the site."""
    assert site_manager.record_pacing_signal(RateLimitedSignal('https://api.example.com/page1', scope=scope)) is True


async def test_site_rejects_unknown_scope(site_manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """With `registrable_domain`, a scope the manager doesn't know is still rejected."""
    signal = RateLimitedSignal('https://api.example.com/page1', scope='site')

    with pytest.raises(ValueError, match='Cannot honor a pacing signal scoped to "site"'):
        site_manager.record_pacing_signal(signal)


async def test_site_widening_logged_once(
    site_manager: ThrottlingRequestManager[RequestQueue],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """With `registrable_domain`, widening a hostname-scoped signal is logged once per paced site, naming it."""
    interval = timedelta(seconds=1)
    urls = [
        f'https://{NON_THROTTLED_DOMAIN}/page1',
        'https://api.example.com/page1',
        'https://www.example.com/page2',
    ]

    with caplog.at_level('DEBUG', logger=MANAGER_MODULE):
        for url in urls:
            site_manager.record_pacing_signal(MinIntervalSignal(url, interval=interval, scope='hostname'))

    widened = [r.message for r in caplog.records if 'whole registrable domain' in r.message]
    assert len(widened) == 1
    assert '"example.com"' in widened[0]


async def test_host_without_site_not_logged(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """With `registrable_domain`, a hostname-scoped signal for an IP or `localhost` isn't logged as widened."""
    manager = ThrottlingRequestManager(
        inner_queue,
        domains=['127.0.0.1', 'localhost'],
        throttle_by='registrable_domain',
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )
    interval = timedelta(seconds=1)

    with caplog.at_level('DEBUG', logger=MANAGER_MODULE):
        accepted = [
            manager.record_pacing_signal(MinIntervalSignal(url, interval=interval, scope='hostname'))
            for url in ('http://127.0.0.1/', 'http://localhost/')
        ]

    assert accepted == [True, True]
    assert not [r for r in caplog.records if 'whole registrable domain' in r.message]


async def test_crawl_delay_throttles_after_dispatch(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """After dispatching a request, crawl-delay should throttle the next one."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    manager.record_pacing_signal(MinIntervalSignal(url, interval=timedelta(seconds=5), scope='hostname'))

    manager._mark_domain_dispatched(THROTTLED_DOMAIN, Request.from_url(url))

    assert manager._domain_states[THROTTLED_DOMAIN].throttled_until > datetime.now(UTC)


async def test_dispatch_does_not_shorten_active_backoff(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A short crawl-delay armed on dispatch must not cut an active 429 backoff short."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    manager.record_pacing_signal(MinIntervalSignal(url, interval=timedelta(seconds=1), scope='hostname'))
    state = manager._domain_states[THROTTLED_DOMAIN]

    with _frozen_clock() as clock:
        manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(seconds=30)))
        manager._mark_domain_dispatched(THROTTLED_DOMAIN, Request.from_url(url))

        assert state.crawl_delay_until == clock.now.return_value + timedelta(seconds=1)
        assert state.throttled_until == clock.now.return_value + timedelta(seconds=30)


async def test_min_crawl_delay_paces_dispatch(inner_queue: RequestQueue, service_locator: ServiceLocator) -> None:
    """`min_crawl_delay` holds a domain back after a dispatch without a robots.txt crawl-delay."""
    manager = ThrottlingRequestManager(
        inner_queue,
        domains=TEST_DOMAINS,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
        min_crawl_delay=timedelta(seconds=5),
    )
    await manager.add_requests([f'https://{THROTTLED_DOMAIN}/page1', f'https://{THROTTLED_DOMAIN}/page2'])

    with _frozen_clock():
        assert await manager.fetch_next_request() is not None
        assert await manager.fetch_next_request() is None
        status = await manager.check_readiness()

    assert status == WaitingStatus(ready_at=CLOCK_START + timedelta(seconds=5))


@pytest.mark.parametrize(
    ('declared', 'expected'),
    [
        pytest.param(timedelta(seconds=2), timedelta(seconds=5), id='floor-longer'),
        pytest.param(timedelta(seconds=9), timedelta(seconds=9), id='declared-longer'),
    ],
)
async def test_longer_crawl_delay_applies(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    declared: timedelta,
    expected: timedelta,
) -> None:
    """A domain waits for the longer of its robots.txt crawl-delay and `min_crawl_delay`."""
    manager = ThrottlingRequestManager(
        inner_queue,
        domains=TEST_DOMAINS,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
        min_crawl_delay=timedelta(seconds=5),
    )
    manager.record_pacing_signal(MinIntervalSignal(f'https://{THROTTLED_DOMAIN}/', interval=declared, scope='hostname'))

    with _frozen_clock():
        manager._mark_domain_dispatched(THROTTLED_DOMAIN, Request.from_url(f'https://{THROTTLED_DOMAIN}/'))

    assert manager._domain_states[THROTTLED_DOMAIN].crawl_delay_until == CLOCK_START + expected


# ── Fetch Scheduling Tests ────────────────────────────


async def test_fetch_from_unthrottled_sub_manager(
    manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """fetch_next_request should return from an unthrottled sub-manager."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    result = await manager.fetch_next_request()

    assert result is not None
    assert result.url == url


async def test_fetch_falls_back_to_inner(
    manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """When sub-managers are empty, should return from inner manager."""
    url = f'https://{NON_THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    result = await manager.fetch_next_request()

    assert result is not None
    assert result.url == url


async def test_fetch_skips_throttled_sub_manager(
    manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """Should skip throttled sub-managers and fall through to inner."""
    # Add a request to the throttled domain and mark it as throttled.
    throttled_url = f'https://{THROTTLED_DOMAIN}/page1'
    free_url = f'https://{NON_THROTTLED_DOMAIN}/page1'

    await manager.add_request(throttled_url)
    await manager.add_request(free_url)

    manager.record_pacing_signal(RateLimitedSignal(throttled_url))

    result = await manager.fetch_next_request()

    assert result is not None
    assert result.url == free_url


async def test_fetch_returns_none_when_all_throttled(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A throttled domain must release the caller's concurrency slot instead of waiting out its cooldown."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)
    manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(seconds=60)))

    assert await asyncio.wait_for(manager.fetch_next_request(), timeout=1.0) is None


async def test_cooldown_reads_as_waiting(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Test that requests waiting out a cooldown make the manager wait until the cooldown ends."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)
    manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(seconds=60)))

    ready_at = manager._domain_states[THROTTLED_DOMAIN].throttled_until
    assert await manager.check_readiness() == WaitingStatus(ready_at=ready_at)


async def test_crawl_delay_reads_as_waiting(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A crawl-delay armed on dispatch makes the manager wait before the domain's next request."""
    manager.record_pacing_signal(
        MinIntervalSignal(f'https://{THROTTLED_DOMAIN}/', interval=timedelta(seconds=30), scope='hostname')
    )
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page2')

    assert await manager.fetch_next_request() is not None

    ready_at = manager._domain_states[THROTTLED_DOMAIN].throttled_until
    assert await manager.check_readiness() == WaitingStatus(ready_at=ready_at)


@pytest.mark.parametrize(
    'capped',
    [
        pytest.param(False, id='crawl-delay'),
        pytest.param(True, id='concurrency-cap'),
    ],
)
async def test_concurrent_fetches_paced(
    manager: ThrottlingRequestManager[RequestQueue], monkeypatch: pytest.MonkeyPatch, *, capped: bool
) -> None:
    """Concurrent fetches dispatch one request to a domain per crawl-delay window, or up to its concurrency cap."""
    if capped:
        await _cap_at_one(manager)
    else:
        manager.record_pacing_signal(
            MinIntervalSignal(f'https://{THROTTLED_DOMAIN}/', interval=timedelta(seconds=30), scope='hostname')
        )
    await manager.add_requests([f'https://{THROTTLED_DOMAIN}/page{i}' for i in range(3)])
    _suspend_fetches(monkeypatch, manager._sub_managers[THROTTLED_DOMAIN])

    results = await asyncio.gather(*(manager.fetch_next_request() for _ in range(3)))

    assert sum(result is not None for result in results) == 1


@pytest.mark.parametrize(
    'capped',
    [
        pytest.param(False, id='crawl-delay'),
        pytest.param(True, id='concurrency-cap'),
    ],
)
async def test_concurrent_fetches_pace_a_later_domain(
    two_domain_manager: ThrottlingRequestManager[RequestQueue], monkeypatch: pytest.MonkeyPatch, *, capped: bool
) -> None:
    """A fetch suspended on an empty domain skips a later domain that another call has armed or filled meanwhile."""
    urls = [f'https://{SECOND_THROTTLED_DOMAIN}/page{i}' for i in range(4)]

    with _frozen_clock() as clock:
        if capped:
            await _cap_at_one(two_domain_manager, SECOND_THROTTLED_DOMAIN)
            await two_domain_manager.add_requests(urls)
        else:
            for domain in (THROTTLED_DOMAIN, SECOND_THROTTLED_DOMAIN):
                two_domain_manager.record_pacing_signal(
                    MinIntervalSignal(f'https://{domain}/', interval=timedelta(seconds=30), scope='hostname')
                )
            await two_domain_manager.add_requests(urls)
            # An earlier dispatch sorts the busy domain after the empty one, which has never been dispatched to.
            assert await two_domain_manager.fetch_next_request() is not None
            clock.now.return_value += timedelta(seconds=31)

        _suspend_fetches(monkeypatch, two_domain_manager._sub_managers[THROTTLED_DOMAIN])
        results = await asyncio.gather(*(two_domain_manager.fetch_next_request() for _ in range(3)))

    assert sum(result is not None for result in results) == 1


async def test_empty_fetch_keeps_domain_turn(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A fetch that finds the domain's RQ empty doesn't arm its crawl-delay."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    manager.record_pacing_signal(MinIntervalSignal(url, interval=timedelta(seconds=30), scope='hostname'))

    assert await manager.fetch_next_request() is None
    await manager.add_request(url)
    request = await manager.fetch_next_request()

    assert request is not None
    assert request.url == url


@pytest.mark.parametrize(
    'capped',
    [
        pytest.param(False, id='crawl-delay'),
        pytest.param(True, id='concurrency-cap'),
    ],
)
async def test_failed_fetch_keeps_domain_turn(
    manager: ThrottlingRequestManager[RequestQueue], monkeypatch: pytest.MonkeyPatch, *, capped: bool
) -> None:
    """A fetch that raises in the domain's RQ neither arms its crawl-delay nor takes a slot of its concurrency cap."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    if capped:
        await _cap_at_one(manager)
    else:
        manager.record_pacing_signal(MinIntervalSignal(url, interval=timedelta(seconds=30), scope='hostname'))
    await manager.add_request(url)
    sub_manager = manager._sub_managers[THROTTLED_DOMAIN]

    with monkeypatch.context() as m:
        m.setattr(sub_manager, 'fetch_next_request', AsyncMock(side_effect=RuntimeError('storage failure')))
        with pytest.raises(RuntimeError, match='storage failure'):
            await manager.fetch_next_request()

    request = await manager.fetch_next_request()

    assert request is not None
    assert request.url == url


async def test_empty_fetch_keeps_a_later_dispatch_armed(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A slow fetch that finds nothing doesn't undo the crawl-delay armed by a dispatch made meanwhile."""
    manager.record_pacing_signal(
        MinIntervalSignal(f'https://{THROTTLED_DOMAIN}/', interval=timedelta(seconds=30), scope='hostname')
    )
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    sub_manager = manager._sub_managers[THROTTLED_DOMAIN]
    state = manager._domain_states[THROTTLED_DOMAIN]
    entered = asyncio.Event()
    release = asyncio.Event()

    async def empty_fetch() -> Request | None:
        entered.set()
        await release.wait()
        return None

    with _frozen_clock() as clock:
        with patch.object(sub_manager, 'fetch_next_request', side_effect=empty_fetch):
            slow_fetch = asyncio.create_task(manager.fetch_next_request())
            await entered.wait()

        clock.now.return_value += timedelta(seconds=31)
        assert await manager.fetch_next_request() is not None

        release.set()
        assert await slow_fetch is None
        assert state.crawl_delay_until == clock.now.return_value + timedelta(seconds=30)


async def test_crawl_delay_runs_from_dispatch(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A slow fetch doesn't shorten the crawl-delay window, which runs from the dispatch."""
    manager.record_pacing_signal(
        MinIntervalSignal(f'https://{THROTTLED_DOMAIN}/', interval=timedelta(seconds=30), scope='hostname')
    )
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    sub_manager = manager._sub_managers[THROTTLED_DOMAIN]
    state = manager._domain_states[THROTTLED_DOMAIN]
    fetch = sub_manager.fetch_next_request

    with _frozen_clock() as clock:

        async def slow_fetch() -> Request | None:
            clock.now.return_value += timedelta(seconds=10)
            return await fetch()

        with patch.object(sub_manager, 'fetch_next_request', side_effect=slow_fetch):
            assert await manager.fetch_next_request() is not None

        assert state.crawl_delay_until == clock.now.return_value + timedelta(seconds=30)


@pytest.mark.parametrize(
    'earlier',
    [
        pytest.param(timedelta(seconds=5), id='shorter-delay-before'),
        pytest.param(None, id='no-delay-before'),
    ],
)
async def test_raised_crawl_delay_runs_from_dispatch(
    site_manager: ThrottlingRequestManager[RequestQueue],
    earlier: timedelta | None,
) -> None:
    """A crawl-delay raised after a dispatch holds the domain for the new interval from that dispatch."""
    if earlier is not None:
        site_manager.record_pacing_signal(
            MinIntervalSignal('https://www.example.com/', interval=earlier, scope='hostname')
        )
    await site_manager.add_requests(['https://www.example.com/page1', 'https://api.example.com/page1'])

    with _frozen_clock() as clock:
        assert await site_manager.fetch_next_request() is not None
        clock.now.return_value += timedelta(seconds=1)
        site_manager.record_pacing_signal(
            MinIntervalSignal('https://api.example.com/', interval=timedelta(seconds=9), scope='hostname')
        )
        status = await site_manager.check_readiness()

    assert status == WaitingStatus(ready_at=CLOCK_START + timedelta(seconds=9))


async def test_empty_fetch_keeps_raised_crawl_delay(
    site_manager: ThrottlingRequestManager[RequestQueue],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An empty fetch gives back its arm, but keeps a crawl-delay raised meanwhile from the last dispatch."""
    site_manager.record_pacing_signal(
        MinIntervalSignal('https://www.example.com/', interval=timedelta(seconds=5), scope='hostname')
    )
    await site_manager.add_request('https://www.example.com/page1')
    entered = asyncio.Event()
    release = asyncio.Event()

    async def empty_fetch() -> Request | None:
        entered.set()
        await release.wait()
        return None

    with _frozen_clock() as clock:
        assert await site_manager.fetch_next_request() is not None
        clock.now.return_value += timedelta(seconds=6)

        sub_manager = site_manager._sub_managers['example.com']
        monkeypatch.setattr(sub_manager, 'fetch_next_request', AsyncMock(side_effect=empty_fetch))
        slow_fetch = asyncio.create_task(site_manager.fetch_next_request())
        await entered.wait()
        site_manager.record_pacing_signal(
            MinIntervalSignal('https://api.example.com/', interval=timedelta(seconds=9), scope='hostname')
        )
        release.set()
        assert await slow_fetch is None

        await site_manager.add_request('https://api.example.com/page1')
        status = await site_manager.check_readiness()

    assert status == WaitingStatus(ready_at=CLOCK_START + timedelta(seconds=9))


async def test_raised_crawl_delay_keeps_fetch_arm(
    site_manager: ThrottlingRequestManager[RequestQueue],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A crawl-delay raised while a fetch is in flight doesn't shorten the window that fetch armed."""
    site_manager.record_pacing_signal(
        MinIntervalSignal('https://www.example.com/', interval=timedelta(seconds=5), scope='hostname')
    )
    await site_manager.add_requests(['https://www.example.com/page1', 'https://www.example.com/page2'])
    entered = asyncio.Event()
    release = asyncio.Event()

    with _frozen_clock() as clock:
        assert await site_manager.fetch_next_request() is not None
        clock.now.return_value += timedelta(seconds=6)

        sub_manager = site_manager._sub_managers['example.com']
        fetch = sub_manager.fetch_next_request

        async def held_fetch() -> Request | None:
            entered.set()
            await release.wait()
            return await fetch()

        monkeypatch.setattr(sub_manager, 'fetch_next_request', AsyncMock(side_effect=held_fetch))
        pending_fetch = asyncio.create_task(site_manager.fetch_next_request())
        await entered.wait()
        site_manager.record_pacing_signal(
            MinIntervalSignal('https://api.example.com/', interval=timedelta(seconds=9), scope='hostname')
        )
        clock.now.return_value += timedelta(seconds=4)
        status = await site_manager.check_readiness()

        release.set()
        assert await pending_fetch is not None

    assert status == WaitingStatus(ready_at=CLOCK_START + timedelta(seconds=11))


async def test_inner_dispatch_arms_crawl_delay(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """A request of a configured domain dispatched from inner arms the domain's crawl-delay."""
    manager.record_pacing_signal(
        MinIntervalSignal(f'https://{THROTTLED_DOMAIN}/', interval=timedelta(seconds=30), scope='hostname')
    )
    # Requests stored in inner before their domain was configured.
    await inner_queue.add_requests([f'https://{THROTTLED_DOMAIN}/page1', f'https://{THROTTLED_DOMAIN}/page2'])

    assert await manager.fetch_next_request() is not None
    assert await manager.fetch_next_request() is None


async def test_raised_crawl_delay_runs_from_inner(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """A crawl-delay raised after a dispatch from inner holds the domain from that dispatch."""
    # Requests stored in inner before their domain was configured.
    await inner_queue.add_requests([f'https://{THROTTLED_DOMAIN}/page1', f'https://{THROTTLED_DOMAIN}/page2'])

    with _frozen_clock() as clock:
        assert await manager.fetch_next_request() is not None
        clock.now.return_value += timedelta(seconds=1)
        manager.record_pacing_signal(
            MinIntervalSignal(f'https://{THROTTLED_DOMAIN}/', interval=timedelta(seconds=30), scope='hostname')
        )

        assert await manager.fetch_next_request() is None
        status = await manager.check_readiness()

    assert status == WaitingStatus(ready_at=CLOCK_START + timedelta(seconds=30))


async def test_expired_throttle_makes_the_domain_fetchable_again(
    manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """Once the cooldown passes, the domain counts again for both dispatching and readiness."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    with _frozen_clock() as clock:
        manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(seconds=60)))
        assert (await manager.check_readiness()).status == 'waiting'

        clock.now.return_value += timedelta(seconds=61)
        assert (await manager.check_readiness()).status == 'ready'
        result = await manager.fetch_next_request()

    assert result is not None
    assert result.url == url


async def test_waits_for_earliest_cooldown(two_domain_manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Test that the manager waits until the earliest cooldown of a domain with work left ends."""
    late_url = f'https://{THROTTLED_DOMAIN}/page1'
    early_url = f'https://{SECOND_THROTTLED_DOMAIN}/page1'
    await two_domain_manager.add_request(late_url)
    await two_domain_manager.add_request(early_url)

    with _frozen_clock():
        two_domain_manager.record_pacing_signal(RateLimitedSignal(late_url, wait=timedelta(seconds=30)))
        two_domain_manager.record_pacing_signal(RateLimitedSignal(early_url, wait=timedelta(seconds=10)))
        status = await two_domain_manager.check_readiness()

    assert status == WaitingStatus(ready_at=CLOCK_START + timedelta(seconds=10))


async def test_empty_cooldown_not_waited(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Test that a domain in a cooldown with nothing left to do doesn't keep the manager from finishing."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    manager.record_pacing_signal(MinIntervalSignal(url, interval=timedelta(seconds=30), scope='hostname'))
    await manager.add_request(url)

    request = await manager.fetch_next_request()
    assert request is not None
    await manager.mark_request_as_handled(request)

    assert manager._domain_states[THROTTLED_DOMAIN].throttled_until > datetime.now(UTC)
    assert (await manager.check_readiness()).status == 'finished'


async def test_fetch_prefers_longest_overdue_domain(
    two_domain_manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """With several domains free, the one whose cooldown expired earliest is dispatched first."""
    recent_url = f'https://{THROTTLED_DOMAIN}/page1'
    overdue_url = f'https://{SECOND_THROTTLED_DOMAIN}/page1'
    await two_domain_manager.add_request(recent_url)
    await two_domain_manager.add_request(overdue_url)

    now = datetime.now(UTC)
    two_domain_manager._domain_states[THROTTLED_DOMAIN].backoff_until = now - timedelta(seconds=1)
    two_domain_manager._domain_states[SECOND_THROTTLED_DOMAIN].backoff_until = now - timedelta(seconds=10)

    result = await two_domain_manager.fetch_next_request()

    assert result is not None
    assert result.url == overdue_url


async def test_domains_without_cooldown_take_turns(
    two_domain_manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """Among domains without a cooldown, the next request goes to the one dispatched to the longest ago."""
    first_urls = [f'https://{THROTTLED_DOMAIN}/page{i}' for i in range(2)]
    second_urls = [f'https://{SECOND_THROTTLED_DOMAIN}/page{i}' for i in range(2)]
    await two_domain_manager.add_requests([*first_urls, *second_urls])
    dispatched = list[str]()

    with _frozen_clock() as clock:
        for _ in range(4):
            request = await two_domain_manager.fetch_next_request()
            assert request is not None
            dispatched.append(request.url)
            clock.now.return_value += timedelta(milliseconds=100)

    assert dispatched == [first_urls[0], second_urls[0], first_urls[1], second_urls[1]]


async def test_exhausted_domain_not_probed(
    two_domain_manager: ThrottlingRequestManager[RequestQueue],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A domain whose RQ reported `finished` isn't asked again while another domain has requests."""
    await _add_and_handle(two_domain_manager, f'https://{THROTTLED_DOMAIN}/page1')
    await two_domain_manager.add_request(f'https://{SECOND_THROTTLED_DOMAIN}/page1')
    assert (await two_domain_manager.check_readiness()).status == 'ready'

    sub_manager = two_domain_manager._sub_managers[THROTTLED_DOMAIN]
    check_readiness = AsyncMock(wraps=sub_manager.check_readiness)
    fetch_next_request = AsyncMock(wraps=sub_manager.fetch_next_request)
    monkeypatch.setattr(sub_manager, 'check_readiness', check_readiness)
    monkeypatch.setattr(sub_manager, 'fetch_next_request', fetch_next_request)

    await two_domain_manager.check_readiness()
    await two_domain_manager.fetch_next_request()

    check_readiness.assert_not_awaited()
    fetch_next_request.assert_not_awaited()


async def test_cooling_exhausted_domain_not_probed(
    two_domain_manager: ThrottlingRequestManager[RequestQueue],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A domain in a cooldown whose RQ reported `finished` isn't asked again while the manager waits."""
    for domain in (THROTTLED_DOMAIN, SECOND_THROTTLED_DOMAIN):
        two_domain_manager.record_pacing_signal(
            MinIntervalSignal(f'https://{domain}/', interval=timedelta(seconds=30), scope='hostname')
        )
    await _add_and_handle(two_domain_manager, f'https://{THROTTLED_DOMAIN}/page1')
    await two_domain_manager.add_requests([f'https://{SECOND_THROTTLED_DOMAIN}/page{i}' for i in range(2)])
    assert await two_domain_manager.fetch_next_request() is not None
    assert (await two_domain_manager.check_readiness()).status == 'waiting'

    sub_manager = two_domain_manager._sub_managers[THROTTLED_DOMAIN]
    check_readiness = AsyncMock(wraps=sub_manager.check_readiness)
    monkeypatch.setattr(sub_manager, 'check_readiness', check_readiness)

    await two_domain_manager.check_readiness()

    check_readiness.assert_not_awaited()


async def test_migration_unmarks_exhausted_domain(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A request moved from inner to a domain whose RQ reported `finished` is fetched once the cooldown ends."""
    url = f'https://{THROTTLED_DOMAIN}/page2'
    manager.record_pacing_signal(
        MinIntervalSignal(f'https://{THROTTLED_DOMAIN}/', interval=timedelta(seconds=30), scope='hostname')
    )
    clock = MagicMock(now=Mock(return_value=CLOCK_START))
    monkeypatch.setattr(f'{MANAGER_MODULE}.datetime', clock)

    await _add_and_handle(manager, f'https://{THROTTLED_DOMAIN}/page1')
    assert (await manager.check_readiness()).status == 'finished'
    # Stored in inner before the domain was configured, so it moves to the domain's RQ during the cooldown.
    await inner_queue.add_request(url)
    assert await manager.fetch_next_request() is None

    clock.now.return_value += timedelta(seconds=31)
    request = await manager.fetch_next_request()

    assert request is not None
    assert request.url == url


@pytest.mark.parametrize(
    'batch',
    [
        pytest.param(False, id='add-request'),
        pytest.param(True, id='add-requests'),
    ],
)
async def test_committed_add_unmarks_domain(
    manager: ThrottlingRequestManager[RequestQueue],
    *,
    batch: bool,
) -> None:
    """A deferred add is fetched right after the commit, though a check before it marked the domain exhausted."""
    url = f'https://{THROTTLED_DOMAIN}/page2'
    await _add_and_handle(manager, f'https://{THROTTLED_DOMAIN}/page1')
    transaction = StorageTransaction(defer_request_queue_adds=True)

    with transaction.activate():
        if batch:
            await manager.add_requests([url])
        else:
            await manager.add_request(url)
    await manager.check_readiness()
    assert THROTTLED_DOMAIN in manager._exhausted_domains

    await transaction.commit()
    request = await manager.fetch_next_request()

    assert request is not None
    assert request.url == url


@pytest.mark.parametrize(
    ('stall', 'final_status'),
    [
        pytest.param(False, 'finished', id='finished'),
        pytest.param(True, 'stalled', id='stalled'),
    ],
)
async def test_final_status_probes_exhausted(
    two_domain_manager: ThrottlingRequestManager[RequestQueue],
    monkeypatch: pytest.MonkeyPatch,
    *,
    stall: bool,
    final_status: str,
) -> None:
    """Before reporting `finished` or `stalled`, the manager asks every RQ again and finds what another client added."""
    url = f'https://{SECOND_THROTTLED_DOMAIN}/page2'
    await _add_and_handle(two_domain_manager, f'https://{SECOND_THROTTLED_DOMAIN}/page1')
    clock = MagicMock(now=Mock(return_value=CLOCK_START))
    monkeypatch.setattr(f'{MANAGER_MODULE}.datetime', clock)

    if stall:
        stalled_url = f'https://{THROTTLED_DOMAIN}/page1'
        await two_domain_manager.add_request(stalled_url)
        make_stalled(two_domain_manager, clock, stalled_url)
    assert (await two_domain_manager.check_readiness()).status == final_status
    # Added to the RQ directly, as another client sharing its store would.
    await two_domain_manager._sub_managers[SECOND_THROTTLED_DOMAIN].add_request(url)

    status = await two_domain_manager.check_readiness()
    request = await two_domain_manager.fetch_next_request()

    assert status.status == 'ready'
    assert request is not None
    assert request.url == url


async def test_final_status_probes_once_no_skip(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A check that skipped no domain reports `finished` after asking `inner` and the domain's RQ once."""
    await _add_and_handle(manager, f'https://{THROTTLED_DOMAIN}/page1')
    sub_manager = manager._sub_managers[THROTTLED_DOMAIN]
    inner_check = AsyncMock(wraps=inner_queue.check_readiness)
    sub_manager_check = AsyncMock(wraps=sub_manager.check_readiness)
    monkeypatch.setattr(inner_queue, 'check_readiness', inner_check)
    monkeypatch.setattr(sub_manager, 'check_readiness', sub_manager_check)

    status = await manager.check_readiness()

    assert status.status == 'finished'
    inner_check.assert_awaited_once()
    sub_manager_check.assert_awaited_once()


async def test_exhausted_skip_expires(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A request that reaches a skipped domain's RQ other than through the manager is fetched once the skip expires."""
    monotonic = Mock(return_value=0.0)
    monkeypatch.setattr(f'{MANAGER_MODULE}.time', Mock(monotonic=monotonic))
    manager = ThrottlingRequestManager(
        inner_queue,
        domains=[THROTTLED_DOMAIN, SECOND_THROTTLED_DOMAIN],
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )
    url = f'https://{THROTTLED_DOMAIN}/page2'
    await _add_and_handle(manager, f'https://{THROTTLED_DOMAIN}/page1')
    await manager.add_request(f'https://{SECOND_THROTTLED_DOMAIN}/page1')
    assert (await manager.check_readiness()).status == 'ready'
    # Added to the RQ directly, as another client sharing its store would.
    await manager._sub_managers[THROTTLED_DOMAIN].add_request(url)
    assert await manager.fetch_next_request() is not None
    assert await manager.fetch_next_request() is None

    monotonic.return_value = _EXHAUSTED_DOMAIN_TTL.total_seconds()
    status = await manager.check_readiness()
    request = await manager.fetch_next_request()

    assert status.status == 'ready'
    assert request is not None
    assert request.url == url


async def test_add_during_pass_unmarks_domain(
    two_domain_manager: ThrottlingRequestManager[RequestQueue],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A request added to a domain after its RQ answered, while the same check still waits on another RQ, is fetched."""
    url = f'https://{THROTTLED_DOMAIN}/page2'
    other_url = f'https://{SECOND_THROTTLED_DOMAIN}/page1'
    await _add_and_handle(two_domain_manager, f'https://{THROTTLED_DOMAIN}/page1')
    await two_domain_manager.add_request(other_url)
    other_sub_manager = two_domain_manager._sub_managers[SECOND_THROTTLED_DOMAIN]
    probe = other_sub_manager.check_readiness
    entered = asyncio.Event()
    release = asyncio.Event()

    async def slow_probe() -> RequestLoaderStatus:
        entered.set()
        await release.wait()
        return await probe()

    monkeypatch.setattr(other_sub_manager, 'check_readiness', AsyncMock(side_effect=slow_probe))
    readiness = asyncio.create_task(two_domain_manager.check_readiness())
    await entered.wait()
    assert THROTTLED_DOMAIN in two_domain_manager._exhausted_domains
    await two_domain_manager.add_request(url)
    release.set()
    await readiness

    fetched = [await two_domain_manager.fetch_next_request() for _ in range(2)]

    assert {request.url for request in fetched if request is not None} == {url, other_url}


@pytest.mark.parametrize(
    'batch',
    [
        pytest.param(False, id='add-request'),
        pytest.param(True, id='add-requests'),
    ],
)
async def test_probe_during_add_unmarks_domain(
    two_domain_manager: ThrottlingRequestManager[RequestQueue],
    monkeypatch: pytest.MonkeyPatch,
    *,
    batch: bool,
) -> None:
    """A readiness check that runs while a request is being added to the domain's RQ leaves the request fetchable."""
    url = f'https://{THROTTLED_DOMAIN}/page2'
    other_url = f'https://{SECOND_THROTTLED_DOMAIN}/page1'
    await _add_and_handle(two_domain_manager, f'https://{THROTTLED_DOMAIN}/page1')
    await two_domain_manager.add_request(other_url)
    sub_manager = two_domain_manager._sub_managers[THROTTLED_DOMAIN]
    method = 'add_requests' if batch else 'add_request'
    add = getattr(sub_manager, method)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def slow_add(*args: Any, **kwargs: Any) -> Any:
        entered.set()
        await release.wait()
        return await add(*args, **kwargs)

    monkeypatch.setattr(sub_manager, method, AsyncMock(side_effect=slow_add))
    manager_add = two_domain_manager.add_requests([url]) if batch else two_domain_manager.add_request(url)
    adding = asyncio.create_task(manager_add)
    await entered.wait()
    await two_domain_manager.check_readiness()
    release.set()
    await adding

    fetched = [await two_domain_manager.fetch_next_request() for _ in range(2)]

    assert {request.url for request in fetched if request is not None} == {url, other_url}


@pytest.mark.parametrize(
    'via',
    [
        pytest.param('add-request', id='add-request'),
        pytest.param('add-requests', id='add-requests'),
        pytest.param('migration', id='migration'),
        pytest.param('commit', id='commit'),
    ],
)
async def test_add_after_answer_unmarks_domain(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
    monkeypatch: pytest.MonkeyPatch,
    *,
    via: str,
) -> None:
    """A request added between the RQ's `finished` and the check reading it leaves the check waiting and is fetched."""
    url = f'https://{THROTTLED_DOMAIN}/page2'
    manager.record_pacing_signal(
        MinIntervalSignal(f'https://{THROTTLED_DOMAIN}/', interval=timedelta(seconds=30), scope='hostname')
    )
    clock = MagicMock(now=Mock(return_value=CLOCK_START))
    monkeypatch.setattr(f'{MANAGER_MODULE}.datetime', clock)
    await _add_and_handle(manager, f'https://{THROTTLED_DOMAIN}/page1')
    transaction = StorageTransaction(defer_request_queue_adds=True)
    if via == 'commit':
        # Recorded before the check, so only the commit below changes the RQ after its answer.
        with transaction.activate():
            await manager.add_request(url)
    sub_manager = manager._sub_managers[THROTTLED_DOMAIN]
    probe = sub_manager.check_readiness
    answered = asyncio.Event()
    release = asyncio.Event()

    async def held_probe() -> RequestLoaderStatus:
        status = await probe()
        answered.set()
        await release.wait()
        return status

    monkeypatch.setattr(sub_manager, 'check_readiness', AsyncMock(side_effect=held_probe))
    readiness = asyncio.create_task(manager.check_readiness(), name='readiness')
    await answered.wait()
    if via == 'add-request':
        await manager.add_request(url)
    elif via == 'add-requests':
        await manager.add_requests([url])
    elif via == 'commit':
        await transaction.commit()
    else:
        # Stored in inner directly, so a fetch during the cooldown moves it to the domain's RQ.
        await inner_queue.add_request(url)
        assert await manager.fetch_next_request() is None
    release.set()
    status = await readiness

    clock.now.return_value += timedelta(seconds=31)
    request = await manager.fetch_next_request()

    assert status.status == 'waiting'
    assert request is not None
    assert request.url == url


@pytest.mark.parametrize(
    'batch',
    [
        pytest.param(False, id='add-request'),
        pytest.param(True, id='add-requests'),
    ],
)
async def test_failed_add_unmarks_domain(
    manager: ThrottlingRequestManager[RequestQueue],
    monkeypatch: pytest.MonkeyPatch,
    *,
    batch: bool,
) -> None:
    """A request that the domain's RQ stored before the add raised is fetched."""
    url = f'https://{THROTTLED_DOMAIN}/page2'
    await _add_and_handle(manager, f'https://{THROTTLED_DOMAIN}/page1')
    await manager.check_readiness()
    assert THROTTLED_DOMAIN in manager._exhausted_domains
    sub_manager = manager._sub_managers[THROTTLED_DOMAIN]
    method = 'add_requests' if batch else 'add_request'
    add = getattr(sub_manager, method)

    async def add_then_raise(*args: Any, **kwargs: Any) -> None:
        await add(*args, **kwargs)
        raise RuntimeError('A later batch failed.')

    monkeypatch.setattr(sub_manager, method, AsyncMock(side_effect=add_then_raise))
    manager_add = manager.add_requests([url]) if batch else manager.add_request(url)
    with pytest.raises(RuntimeError, match='A later batch failed'):
        await manager_add

    request = await manager.fetch_next_request()

    assert request is not None
    assert request.url == url


@pytest.mark.parametrize(
    'reset',
    [
        pytest.param('purge', id='purge'),
        pytest.param('drop', id='drop'),
    ],
)
async def test_reset_forgets_exhausted_domains(
    manager: ThrottlingRequestManager[RequestQueue],
    reset: Literal['purge', 'drop'],
) -> None:
    """`purge()` and `drop()` forget which domains had no requests left."""
    await _add_and_handle(manager, f'https://{THROTTLED_DOMAIN}/page1')
    await manager.check_readiness()
    assert THROTTLED_DOMAIN in manager._exhausted_domains

    await getattr(manager, reset)()

    assert THROTTLED_DOMAIN not in manager._exhausted_domains


# ── Delegation Tests ────────────────────────────────────


async def test_reclaim_request_routes_to_sub_manager(
    manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """reclaim_request should route to sub-manager for listed domains."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    # Fetch it first, then reclaim.
    request = await manager.fetch_next_request()
    assert request is not None

    await manager.reclaim_request(request)

    # Should be back in the sub-manager.
    assert (await manager._sub_managers[THROTTLED_DOMAIN].check_readiness()).status == 'ready'


async def test_reclaim_request_routes_to_inner(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """reclaim_request should route to inner for non-listed domains."""
    url = f'https://{NON_THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    request = await manager.fetch_next_request()
    assert request is not None

    await manager.reclaim_request(request)

    # Should be back in inner manager.
    assert (await inner_queue.check_readiness()).status == 'ready'


async def test_mark_request_as_handled_routes_to_sub_manager(
    manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """mark_request_as_handled should route to sub-manager for listed domains."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    request = await manager.fetch_next_request()
    assert request is not None

    await manager.mark_request_as_handled(request)

    assert await manager._sub_managers[THROTTLED_DOMAIN].get_handled_count() == 1


async def test_mark_request_as_handled_routes_to_inner(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """mark_request_as_handled should route to inner for non-listed domains."""
    url = f'https://{NON_THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    request = await manager.fetch_next_request()
    assert request is not None

    await manager.mark_request_as_handled(request)

    assert await inner_queue.get_handled_count() == 1


async def test_reclaim_returns_inner_request_to_inner(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """A request fetched from inner is reclaimed back into inner, even when its domain is configured."""
    # A domain configured only after the request had already been stored in inner.
    await inner_queue.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    request = await manager.fetch_next_request()
    assert request is not None

    await manager.reclaim_request(request)

    assert (await inner_queue.check_readiness()).status == 'ready'
    assert (await manager._sub_managers[THROTTLED_DOMAIN].check_readiness()).status == 'finished'


async def test_handled_inner_request_finishes_inner(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """A request fetched from inner is marked as handled in inner, so inner can finish."""
    await inner_queue.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    request = await manager.fetch_next_request()
    assert request is not None

    await manager.mark_request_as_handled(request)

    assert (await inner_queue.check_readiness()).status == 'finished'
    assert (await manager.check_readiness()).status == 'finished'


async def test_purge_forgets_in_flight_inner_requests(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """A purge drops the requests still in flight, so their routing must not outlive it."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await inner_queue.add_request(url)
    assert await manager.fetch_next_request() is not None

    await manager.purge()

    # The same URL yields the same unique key, so a stale record would send it back to inner.
    await manager.add_request(url)
    request = await manager.fetch_next_request()
    assert request is not None
    await manager.mark_request_as_handled(request)

    assert (await manager._sub_managers[THROTTLED_DOMAIN].check_readiness()).status == 'finished'


async def test_failed_completion_keeps_its_inner_routing_for_the_retry(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A completion that fails keeps its inner routing, so a retried completion is not diverted to the sub-manager."""
    await inner_queue.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    request = await manager.fetch_next_request()
    assert request is not None

    # `BasicCrawler` retries this, so a failed attempt must not consume the routing record.
    monkeypatch.setattr(
        inner_queue,
        'mark_request_as_handled',
        AsyncMock(side_effect=RuntimeError('transient storage failure')),
    )
    with pytest.raises(RuntimeError, match='transient storage failure'):
        await manager.mark_request_as_handled(request)

    monkeypatch.undo()
    await manager.mark_request_as_handled(request)

    assert (await inner_queue.check_readiness()).status == 'finished'
    assert (await manager.check_readiness()).status == 'finished'


async def test_shared_unique_key_does_not_reroute_sub_manager_request(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """A unique key shared with an in-flight inner request must not send a sub-manager request back to inner."""
    shared_key = 'shared-unique-key'
    # A leftover from before the domain was configured, sharing its explicit unique key with a fresh request.
    await inner_queue.add_request(
        Request.from_url(f'https://{THROTTLED_DOMAIN}/page1', unique_key=shared_key),
    )
    await manager.add_request(Request.from_url(f'https://{THROTTLED_DOMAIN}/page2', unique_key=shared_key))

    # Sub-managers are drained before inner, so the first fetch is the sub-manager's request.
    sub_request = await manager.fetch_next_request()
    inner_request = await manager.fetch_next_request()
    assert sub_request is not None
    assert inner_request is not None
    assert sub_request.url == f'https://{THROTTLED_DOMAIN}/page2'
    assert inner_request.url == f'https://{THROTTLED_DOMAIN}/page1'

    await manager.reclaim_request(sub_request)

    # The reclaim has to land in the sub-manager; inner keeps its own request in flight.
    assert (await manager._sub_managers[THROTTLED_DOMAIN].check_readiness()).status == 'ready'
    assert (await inner_queue.check_readiness()).status == 'waiting'


async def test_get_handled_count_aggregates(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """get_handled_count should sum inner and all sub-managers."""
    throttled_url = f'https://{THROTTLED_DOMAIN}/page1'
    free_url = f'https://{NON_THROTTLED_DOMAIN}/page1'

    await manager.add_request(throttled_url)
    await manager.add_request(free_url)

    # Fetch and handle both.
    req1 = await manager.fetch_next_request()
    assert req1 is not None
    await manager.mark_request_as_handled(req1)

    req2 = await manager.fetch_next_request()
    assert req2 is not None
    await manager.mark_request_as_handled(req2)

    assert await manager.get_handled_count() == 2


async def test_get_total_count_aggregates(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """get_total_count should sum inner and all sub-managers."""
    throttled_url = f'https://{THROTTLED_DOMAIN}/page1'
    free_url = f'https://{NON_THROTTLED_DOMAIN}/page1'

    await manager.add_request(throttled_url)
    await manager.add_request(free_url)

    assert await manager.get_total_count() == 2


async def test_get_pending_count_aggregates(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Test that the pending count sums inner and every sub-manager, without the handled requests."""
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    await manager.add_request(f'https://{NON_THROTTLED_DOMAIN}/page1')

    request = await manager.fetch_next_request()
    assert request is not None
    await manager.mark_request_as_handled(request)

    assert await manager.get_pending_count() == 1


async def test_pending_count_after_migration(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """Test that a request migrated from inner to its domain's sub-manager counts once as pending."""
    await inner_queue.add_requests([f'https://{THROTTLED_DOMAIN}/page{i}' for i in range(2)])
    manager.record_pacing_signal(RateLimitedSignal(f'https://{THROTTLED_DOMAIN}/', wait=timedelta(seconds=60)))

    assert await manager.fetch_next_request() is None

    assert await inner_queue.get_handled_count() == 2
    assert await manager.get_pending_count() == 2


async def test_readiness_aggregates(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Test that the readiness follows a request through the sub-manager it's routed to."""
    assert (await manager.check_readiness()).status == 'finished'

    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    assert (await manager.check_readiness()).status == 'ready'

    request = await manager.fetch_next_request()
    assert request is not None
    assert (await manager.check_readiness()).status == 'waiting'

    await manager.mark_request_as_handled(request)
    assert (await manager.check_readiness()).status == 'finished'


async def test_drop_clears_all(
    manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """drop should clear inner and all sub-managers."""
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    assert THROTTLED_DOMAIN in manager._sub_managers

    await manager.drop()

    assert len(manager._sub_managers) == 0


async def test_purge_clears_requests_and_resets_throttle_state(
    manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """purge should empty inner and sub-managers, reset transient backoff, and preserve domain configuration."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)
    manager.record_pacing_signal(RateLimitedSignal(url))

    state = manager._domain_states[THROTTLED_DOMAIN]
    assert state.consecutive_429_count == 1
    assert state.throttled_until > datetime.now(UTC)

    await manager.purge()

    # Domain configuration is preserved.
    assert THROTTLED_DOMAIN in manager._domain_states
    # Manager is finished.
    assert (await manager.check_readiness()).status == 'finished'
    # Transient backoff state is reset.
    assert state.consecutive_429_count == 0
    assert state.concurrency_cap is None
    assert state.throttled_until <= datetime.now(UTC)


async def test_purge_forgets_last_dispatch(site_manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """After `purge()`, a raised crawl-delay doesn't hold the domain from a dispatch made before it."""
    await site_manager.add_request('https://www.example.com/page1')
    assert await site_manager.fetch_next_request() is not None

    await site_manager.purge()
    site_manager.record_pacing_signal(
        MinIntervalSignal('https://api.example.com/', interval=timedelta(seconds=9), scope='hostname')
    )
    await site_manager.add_request('https://api.example.com/page1')

    assert await site_manager.fetch_next_request() is not None


async def test_processing_time_reaches_every_queue(
    two_domain_manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """Test that an expected processing time reaches `inner` and every sub-manager, opening them first."""
    processing_time = timedelta(minutes=10)

    with patch.object(RequestQueue, 'set_expected_request_processing_time', autospec=True) as set_processing_time:
        await two_domain_manager.set_expected_request_processing_time(processing_time)

    queues = [two_domain_manager.inner, *two_domain_manager._sub_managers.values()]
    assert len(queues) == 3
    assert set_processing_time.await_count == len(queues)
    set_processing_time.assert_has_awaits([call(queue, processing_time) for queue in queues], any_order=True)


async def test_extend_routes_to_sub_manager(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Test that a lock extension goes to the sub-manager the request was fetched from."""
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    request = await manager.fetch_next_request()
    assert request is not None

    with patch.object(RequestQueue, 'extend_request_processing_time', autospec=True, return_value=True) as extend:
        assert await manager.extend_request_processing_time(request, timedelta(minutes=1))

    extend.assert_awaited_once_with(manager._sub_managers[THROTTLED_DOMAIN], request, timedelta(minutes=1))


async def test_extend_keeps_inner_routing(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """Test that a lock extension goes to `inner` for a request fetched from it and keeps its completion there."""
    await inner_queue.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    request = await manager.fetch_next_request()
    assert request is not None

    with patch.object(RequestQueue, 'extend_request_processing_time', autospec=True, return_value=True) as extend:
        assert await manager.extend_request_processing_time(request, timedelta(minutes=1))

    extend.assert_awaited_once_with(inner_queue, request, timedelta(minutes=1))

    await manager.mark_request_as_handled(request)
    assert (await inner_queue.check_readiness()).status == 'finished'


async def test_sub_managers_opened_for_every_configured_domain(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> None:
    """Every configured domain gets a sub-manager on first use, not during construction."""
    domains = [THROTTLED_DOMAIN, SECOND_THROTTLED_DOMAIN]
    manager = ThrottlingRequestManager(
        inner_queue,
        domains=domains,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )

    assert manager._sub_managers == {}

    await manager.check_readiness()

    assert set(manager._sub_managers) == set(domains)


@pytest.mark.parametrize(
    'domains',
    [
        pytest.param([THROTTLED_DOMAIN, SECOND_THROTTLED_DOMAIN], id='distinct'),
        pytest.param([THROTTLED_DOMAIN, THROTTLED_DOMAIN.upper(), SECOND_THROTTLED_DOMAIN], id='listed-twice'),
    ],
)
async def test_sub_managers_opened_once(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    domains: list[str],
) -> None:
    """Concurrent first calls open each sub-manager exactly once, even for a domain listed twice."""
    opener = AsyncMock(side_effect=RequestQueue.open)
    manager: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains=domains,
        request_manager_opener=opener,
        service_locator=service_locator,
    )

    await asyncio.gather(manager.check_readiness(), manager.check_readiness(), manager.fetch_next_request())

    assert opener.await_count == 2


async def test_default_inner_opened_on_first_use(
    service_locator: ServiceLocator,
    memory_storage_backend: MemoryStorageBackend,
) -> None:
    """Test that a manager without `inner` opens the default store through the opener and routes requests there."""
    opener = AsyncMock(side_effect=RequestQueue.open)
    manager = ThrottlingRequestManager(
        domains=TEST_DOMAINS,
        request_manager_opener=opener,
        service_locator=service_locator,
    )
    assert manager.inner is None

    await manager.add_request(f'https://{NON_THROTTLED_DOMAIN}/page1')

    opener.assert_any_await(storage_backend=memory_storage_backend, configuration=service_locator.get_configuration())
    assert manager.inner is not None
    assert (await manager.inner.check_readiness()).status == 'ready'


@pytest.mark.parametrize(
    'passed_locator',
    [
        pytest.param(None, id='not-passed'),
        pytest.param(public_service_locator, id='public-service-locator'),
    ],
)
async def test_active_locator_taken_at_creation(
    service_locator: ServiceLocator,
    memory_storage_backend: MemoryStorageBackend,
    passed_locator: ServiceLocator | None,
) -> None:
    """Without `service_locator` or with the public one, the manager uses the service locator active at creation."""
    opener = AsyncMock(side_effect=RequestQueue.open)
    context = copy_context()
    context.run(active_service_locator.set, service_locator)
    manager = context.run(
        ThrottlingRequestManager,
        domains=TEST_DOMAINS,
        request_manager_opener=opener,
        service_locator=passed_locator,
    )

    await manager.add_request(f'https://{NON_THROTTLED_DOMAIN}/page1')

    opener.assert_any_await(storage_backend=memory_storage_backend, configuration=service_locator.get_configuration())


async def test_default_inner_opened_once(service_locator: ServiceLocator) -> None:
    """Test that concurrent first calls open the default `inner` exactly once."""

    # Suspends before opening, so the other calls arrive while the default `inner` is still being opened.
    async def open_after_yield(**kwargs: Any) -> RequestQueue:
        await asyncio.sleep(0)
        return await RequestQueue.open(**kwargs)

    opener = AsyncMock(side_effect=open_after_yield)
    manager = ThrottlingRequestManager(
        domains=TEST_DOMAINS,
        request_manager_opener=opener,
        service_locator=service_locator,
    )

    await asyncio.gather(manager.get_total_count(), manager.get_handled_count(), manager.get_pending_count())

    assert opener.await_count == len(TEST_DOMAINS) + 1


@pytest.mark.parametrize(
    'method',
    [
        pytest.param('purge', id='purge'),
        pytest.param('drop', id='drop'),
    ],
)
async def test_clearing_reaches_unopened_default_inner(service_locator: ServiceLocator, method: str) -> None:
    """Test that purging or dropping also clears a default `inner` the manager hasn't opened yet."""
    queue = await RequestQueue.open(
        storage_backend=service_locator.get_storage_backend(),
        configuration=service_locator.get_configuration(),
    )
    await queue.add_request(f'https://{NON_THROTTLED_DOMAIN}/page1')
    manager = ThrottlingRequestManager(
        domains=TEST_DOMAINS,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )

    await getattr(manager, method)()

    reopened = await RequestQueue.open(
        storage_backend=service_locator.get_storage_backend(),
        configuration=service_locator.get_configuration(),
    )
    assert (await reopened.check_readiness()).status == 'finished'


async def test_drop_reopens_default_inner(service_locator: ServiceLocator) -> None:
    """Test that the default `inner` opens again after `drop()`, so new requests don't go into the dropped store."""
    manager = ThrottlingRequestManager(
        domains=TEST_DOMAINS,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )
    await manager.add_request(f'https://{NON_THROTTLED_DOMAIN}/page1')
    dropped = manager.inner

    await manager.drop()
    assert manager.inner is None

    await manager.add_request(f'https://{NON_THROTTLED_DOMAIN}/page2')
    assert manager.inner is not None
    assert manager.inner is not dropped
    assert await manager.get_pending_count() == 1


async def test_drop_keeps_passed_inner(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Test that `drop()` keeps an `inner` passed by the caller, since the manager can't open it again."""
    inner = manager.inner

    await manager.drop()

    assert manager.inner is inner


async def test_drop_resets_migrations(service_locator: ServiceLocator) -> None:
    """Test that `drop()` clears the migration count, so requests added after it are counted right."""
    manager = ThrottlingRequestManager(
        domains=TEST_DOMAINS,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )
    await manager.add_request(f'https://{NON_THROTTLED_DOMAIN}/page1')
    assert manager.inner is not None
    # Stored in inner as if before the domain was configured, so a fetch in the cooldown moves it to the domain's RQ.
    await manager.inner.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    manager.record_pacing_signal(RateLimitedSignal(f'https://{THROTTLED_DOMAIN}/', wait=timedelta(seconds=60)))
    assert await manager.fetch_next_request() is not None
    assert await manager.fetch_next_request() is None

    await manager.drop()
    await manager.add_request(f'https://{NON_THROTTLED_DOMAIN}/page2')

    assert await manager.get_total_count() == 1
    assert await manager.get_handled_count() == 0


async def test_drop_resets_backoff_keeps_delay(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Test that `drop()` clears the 429 backoff of a domain and keeps its robots.txt crawl-delay."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    manager.record_pacing_signal(MinIntervalSignal(url, interval=timedelta(seconds=5), scope='hostname'))
    manager.record_pacing_signal(RateLimitedSignal(url))
    state = manager._domain_states[THROTTLED_DOMAIN]
    assert state.throttled_until > datetime.now(UTC)

    await manager.drop()

    assert state.consecutive_429_count == 0
    assert state.concurrency_cap is None
    assert state.is_cap_untested is False
    assert state.throttled_until <= datetime.now(UTC)
    assert state.crawl_delay == timedelta(seconds=5)


async def test_processing_time_reaches_default_inner(service_locator: ServiceLocator) -> None:
    """Test that an expected processing time set before the default `inner` opens is applied to it."""
    manager = ThrottlingRequestManager(
        domains=TEST_DOMAINS,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )

    with patch.object(RequestQueue, 'set_expected_request_processing_time', autospec=True) as set_processing_time:
        await manager.set_expected_request_processing_time(timedelta(minutes=10))
        assert manager.inner is None
        await manager.add_request(f'https://{NON_THROTTLED_DOMAIN}/page1')

    set_processing_time.assert_any_await(manager.inner, timedelta(minutes=10))


async def test_default_inner_gets_longest_time(service_locator: ServiceLocator) -> None:
    """Test that a default `inner` opened late gets the longest processing time set before it opened."""
    manager = ThrottlingRequestManager(
        domains=TEST_DOMAINS,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )

    with patch.object(RequestQueue, 'set_expected_request_processing_time', autospec=True) as set_processing_time:
        await manager.set_expected_request_processing_time(timedelta(minutes=10))
        await manager.set_expected_request_processing_time(timedelta(minutes=5))
        await manager.add_request(f'https://{NON_THROTTLED_DOMAIN}/page1')

    awaits = set_processing_time.await_args_list
    inner_times = [awaited.args[1] for awaited in awaits if awaited.args[0] is manager.inner]
    assert inner_times == [timedelta(minutes=10)]


async def test_check_readiness_opens_default_inner(service_locator: ServiceLocator) -> None:
    """Test that `check_readiness` opens the default `inner`, so requests already in it aren't missed."""
    default_queue = await RequestQueue.open(
        storage_backend=service_locator.get_storage_backend(),
        configuration=service_locator.get_configuration(),
    )
    await default_queue.add_request(f'https://{NON_THROTTLED_DOMAIN}/left-behind')
    manager = ThrottlingRequestManager(
        domains=TEST_DOMAINS,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )

    assert (await manager.check_readiness()).status == 'ready'
    assert manager.inner is default_queue


async def test_default_inner_open_retried_after_failure(service_locator: ServiceLocator) -> None:
    """Test that a failed open of the default `inner` is retried on the next use."""
    default_queue = await RequestQueue.open(
        storage_backend=service_locator.get_storage_backend(),
        configuration=service_locator.get_configuration(),
    )
    # Without configured domains, the opener is called only for the default `inner`.
    manager = ThrottlingRequestManager(
        domains=[],
        request_manager_opener=AsyncMock(side_effect=[RuntimeError('storage unavailable'), default_queue]),
        service_locator=service_locator,
    )

    with pytest.raises(RuntimeError, match='storage unavailable'):
        await manager.check_readiness()
    assert manager.inner is None

    assert (await manager.check_readiness()).status == 'finished'
    assert manager.inner is default_queue


async def test_failed_open_keeps_successful_sub_managers(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> None:
    """A failing opener leaves the sub-managers that did open in place, so a retry opens only what is missing."""
    domains = [THROTTLED_DOMAIN, SECOND_THROTTLED_DOMAIN]
    failing_alias = f'throttled-failing-{SECOND_THROTTLED_DOMAIN}'
    pending_failures = {failing_alias}

    async def open_once_failing(*, alias: str, **kwargs: Any) -> RequestQueue:
        if alias in pending_failures:
            pending_failures.discard(alias)
            raise RuntimeError('storage unavailable')
        return await RequestQueue.open(alias=alias, **kwargs)

    opener = AsyncMock(side_effect=open_once_failing)
    manager: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains=domains,
        request_manager_opener=opener,
        service_locator=service_locator,
        id='failing',
    )

    with pytest.raises(RuntimeError, match='storage unavailable'):
        await manager.check_readiness()

    assert (await manager.check_readiness()).status == 'finished'

    # The domain that opened before its sibling failed is reused, not opened a second time.
    opened_aliases = [call.kwargs['alias'] for call in opener.await_args_list]
    assert opened_aliases.count(f'throttled-failing-{THROTTLED_DOMAIN}') == 1
    assert opened_aliases.count(failing_alias) == 2


async def test_managers_with_different_ids_keep_separate_sub_managers(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> None:
    """Two managers that list the same domain don't share its sub-manager."""
    first: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains=TEST_DOMAINS,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
        id='first',
    )
    second: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        await RequestQueue.open(name='second-inner', storage_backend=service_locator.get_storage_backend()),
        domains=TEST_DOMAINS,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
        id='second',
    )

    await first.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    assert await first.get_pending_count() == 1
    assert await second.get_pending_count() == 0


def test_id_defaults_to_counter(inner_queue: RequestQueue, service_locator: ServiceLocator) -> None:
    """Only a constructed manager without an explicit ID advances the ID counter."""

    def create_manager(
        id: str | None = None, domains: list[str] = TEST_DOMAINS
    ) -> ThrottlingRequestManager[RequestQueue]:
        return ThrottlingRequestManager(
            inner_queue,
            domains=domains,
            request_manager_opener=RequestQueue.open,
            service_locator=service_locator,
            id=id,
        )

    assert create_manager()._id == '0'
    assert create_manager(id='custom')._id == 'custom'
    with pytest.raises(ValueError, match='not a valid hostname'):
        create_manager(domains=['*.example.com'])
    assert create_manager()._id == '1'


@pytest.mark.parametrize(
    ('manager_id', 'domain', 'expected_alias'),
    [
        pytest.param('shop', 'eu-shop.com', 'throttled-shop-eu-shop.com', id='hyphen-in-domain'),
        pytest.param('shop-eu', 'shop.com', 'throttled-shop%2Deu-shop.com', id='hyphen-in-id'),
        pytest.param('shop', '::1', 'throttled-shop-%3A%3A1', id='reserved-characters-in-domain'),
        pytest.param(
            'shop', 'xn--e1afmkfd.xn--p1ai', 'throttled-shop-xn--e1afmkfd.xn--p1ai', id='internationalized-domain'
        ),
    ],
)
async def test_sub_manager_alias_encodes_id_and_domain(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    manager_id: str,
    domain: str,
    expected_alias: str,
) -> None:
    """The per-domain alias percent-encodes the ID and the punycode domain, so different pairs never share an alias."""
    opener = AsyncMock(side_effect=RequestQueue.open)
    manager: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains=[domain],
        request_manager_opener=opener,
        service_locator=service_locator,
        id=manager_id,
    )

    await manager.check_readiness()

    assert [c.kwargs['alias'] for c in opener.await_args_list] == [expected_alias]


async def test_sub_manager_long_alias_shortened(inner_queue: RequestQueue, service_locator: ServiceLocator) -> None:
    """An alias over 255 characters is shortened with a hash, so domains that differ only at the end stay apart."""
    long_host = '.'.join(['a' * 63] * 3 + ['b' * 50])
    opener = AsyncMock(side_effect=RequestQueue.open)
    manager: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains=[f'{long_host}.com', f'{long_host}.net'],
        request_manager_opener=opener,
        service_locator=service_locator,
        id='shop',
    )

    await manager.check_readiness()

    aliases = {c.kwargs['alias'] for c in opener.await_args_list}
    assert len(aliases) == 2
    assert all(len(alias) <= 255 for alias in aliases)


async def test_all_domains_alias_encodes_asterisk(inner_queue: RequestQueue, service_locator: ServiceLocator) -> None:
    """Under `domains='all'`, a `*` in a crawled hostname is percent-encoded in the alias, so it's a valid file name."""
    opener = AsyncMock(side_effect=RequestQueue.open)
    manager: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains='all',
        request_manager_opener=opener,
        service_locator=service_locator,
        id='shop',
    )

    await manager.add_request('https://*.example.com/page1')

    assert [c.kwargs['alias'] for c in opener.await_args_list] == ['throttled-shop-%2A.example.com']


async def test_read_path_after_drop_reopens_sub_managers(
    manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """After drop(), the next read reopens the sub-managers."""
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    await manager.drop()
    assert manager._sub_managers == {}

    assert (await manager.check_readiness()).status == 'finished'
    assert set(manager._sub_managers) == set(TEST_DOMAINS)


async def test_read_paths_reopen_persisted_sub_queues(fs_service_locator: ServiceLocator) -> None:
    """A restarted manager sees the requests a previous run left in a persisted sub-queue."""
    urls = [f'https://{THROTTLED_DOMAIN}/page1', f'https://{THROTTLED_DOMAIN}/page2']
    manager = await _open_fs_manager(fs_service_locator)
    await manager.add_requests(urls)

    restarted = await _restart_fs_manager(fs_service_locator)

    assert (await restarted.check_readiness()).status == 'ready'
    assert await restarted.get_total_count() == 2

    request = await restarted.fetch_next_request()
    assert request is not None
    assert request.url in urls


async def test_default_purge_on_start_empties_persisted_sub_queues(fs_service_locator: ServiceLocator) -> None:
    """With the default `purge_on_start`, opening the sub-queues empties what a previous run left in them."""
    manager = await _open_fs_manager(fs_service_locator)
    await manager.add_requests([f'https://{THROTTLED_DOMAIN}/page1', f'https://{THROTTLED_DOMAIN}/page2'])

    # Restart under the default configuration, which purges an aliased store as it opens.
    fs_service_locator.storage_instance_manager.clear_cache()
    purging_locator = ServiceLocator(configuration=Configuration(), storage_backend=FileSystemStorageBackend())
    purged = await _open_fs_manager(purging_locator)
    assert (await purged.check_readiness()).status == 'finished'

    # Reopen without purging: an empty queue proves the requests were deleted, not just hidden.
    restarted = await _restart_fs_manager(fs_service_locator)
    assert await restarted.get_total_count() == 0
    assert (await restarted.check_readiness()).status == 'finished'


async def test_purge_empties_sub_queues_from_a_previous_run(fs_service_locator: ServiceLocator) -> None:
    """purge() empties sub-queues left behind by a previous run."""
    manager = await _open_fs_manager(fs_service_locator)
    await manager.add_requests([f'https://{THROTTLED_DOMAIN}/page1', f'https://{THROTTLED_DOMAIN}/page2'])

    restarted = await _restart_fs_manager(fs_service_locator)
    await restarted.purge()

    sub_queue = await RequestQueue.open(
        alias=f'throttled-persistent-{THROTTLED_DOMAIN}',
        storage_backend=fs_service_locator.get_storage_backend(),
        configuration=fs_service_locator.get_configuration(),
    )
    assert await sub_queue.get_total_count() == 0


async def test_drop_removes_sub_queues_from_a_previous_run(fs_service_locator: ServiceLocator) -> None:
    """drop() removes the on-disk sub-queues left behind by a previous run."""
    manager = await _open_fs_manager(fs_service_locator)
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    storage_dir = Path(fs_service_locator.get_configuration().storage_dir)
    sub_queue_path = storage_dir / 'request_queues' / f'throttled-persistent-{THROTTLED_DOMAIN}'
    assert sub_queue_path.exists()

    restarted = await _restart_fs_manager(fs_service_locator)
    await restarted.drop()

    assert not sub_queue_path.exists()


async def test_reclaim_routes_to_sub_manager_after_restart(fs_service_locator: ServiceLocator) -> None:
    """After a restart, a reclaimed request goes back to its sub-manager rather than to inner."""
    manager = await _open_fs_manager(fs_service_locator)
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    restarted = await _restart_fs_manager(fs_service_locator)
    request = await restarted.fetch_next_request()
    assert request is not None

    await restarted.reclaim_request(request)

    assert (await restarted._sub_managers[THROTTLED_DOMAIN].check_readiness()).status == 'ready'
    assert restarted.inner is not None
    assert (await restarted.inner.check_readiness()).status == 'finished'


def make_stalled(manager: ThrottlingRequestManager[Any], clock: MagicMock, url: str) -> None:
    """Rate-limit `url` twice, a full stall window apart, so its domain counts as stalled."""
    manager.record_pacing_signal(RateLimitedSignal(url))
    clock.now.return_value += manager._max_domain_stall + timedelta(seconds=1)
    # The wait starts another cooldown even while the request of the first 429 is still in flight.
    manager.record_pacing_signal(RateLimitedSignal(url, wait=manager._base_delay))


async def test_stall_reported_after_window(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A domain rate-limiting every request for longer than the window is reported as stalled."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    with _frozen_clock() as clock:
        manager.record_pacing_signal(RateLimitedSignal(url))
        ready_at = manager._domain_states[THROTTLED_DOMAIN].throttled_until
        assert await manager.check_readiness() == WaitingStatus(ready_at=ready_at)

        clock.now.return_value += manager._max_domain_stall + timedelta(seconds=1)
        manager.record_pacing_signal(RateLimitedSignal(url))
        readiness = await manager.check_readiness()

    assert readiness.status == 'stalled'
    assert f'"{THROTTLED_DOMAIN}" (901s)' in readiness.reason
    assert '`max_domain_stall` (900s)' in readiness.reason


async def test_suppressed_429_extends_stall(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A 429 inside an active backoff still counts as the domain turning us away."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    state = manager._domain_states[THROTTLED_DOMAIN]

    with _frozen_clock() as clock:
        manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(seconds=60)))
        clock.now.return_value += timedelta(seconds=30)
        manager.record_pacing_signal(RateLimitedSignal(url))

    assert state.backoff_until == CLOCK_START + timedelta(seconds=60)
    assert state.rate_limited_since == CLOCK_START
    assert state.last_rate_limited_at == CLOCK_START + timedelta(seconds=30)


async def test_first_429_after_idle_not_stalled(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Idle time before the first 429 doesn't count towards the stall window."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    with _frozen_clock() as clock:
        clock.now.return_value += manager._max_domain_stall * 2
        manager.record_pacing_signal(RateLimitedSignal(url))
        ready_at = manager._domain_states[THROTTLED_DOMAIN].throttled_until
        assert await manager.check_readiness() == WaitingStatus(ready_at=ready_at)


async def test_old_rate_limit_not_stalled(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A domain that stopped rate-limiting a window ago is waited out, not stalled."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    with _frozen_clock() as clock:
        manager.record_pacing_signal(RateLimitedSignal(url))
        clock.now.return_value += manager._max_domain_stall + timedelta(seconds=1)
        assert (await manager.check_readiness()).status == 'ready'


@pytest.mark.parametrize(
    'from_inner',
    [
        pytest.param(False, id='sub-manager'),
        pytest.param(True, id='inner'),
    ],
)
async def test_handled_request_clears_stall(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
    *,
    from_inner: bool,
) -> None:
    """Marking a request of the domain as handled resets its stall clock, whoever holds the request."""
    url = f'https://{THROTTLED_DOMAIN}/page1'

    with _frozen_clock() as clock:
        await (inner_queue if from_inner else manager).add_request(url)
        request = await manager.fetch_next_request()
        assert request is not None
        await manager.add_request(f'https://{THROTTLED_DOMAIN}/page2')

        make_stalled(manager, clock, url)
        state = manager._domain_states[THROTTLED_DOMAIN]
        assert state.is_stall_candidate(clock.now.return_value, manager._max_domain_stall)

        await manager.mark_request_as_handled(request)
        assert not state.is_stall_candidate(clock.now.return_value, manager._max_domain_stall)
        ready_at = manager._domain_states[THROTTLED_DOMAIN].throttled_until
        assert await manager.check_readiness() == WaitingStatus(ready_at=ready_at)


async def test_reclaim_keeps_stall(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Reclaiming a request doesn't reset the stall clock."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    with _frozen_clock() as clock:
        request = await manager.fetch_next_request()
        assert request is not None
        make_stalled(manager, clock, url)

        await manager.reclaim_request(request)
        assert (await manager.check_readiness()).status == 'stalled'


@pytest.mark.parametrize(
    'ready_url',
    [
        pytest.param(f'https://{NON_THROTTLED_DOMAIN}/page1', id='inner'),
        pytest.param(f'https://{SECOND_THROTTLED_DOMAIN}/page1', id='other-domain'),
    ],
)
async def test_ready_work_masks_stall(
    two_domain_manager: ThrottlingRequestManager[RequestQueue], ready_url: str
) -> None:
    """Dispatchable work anywhere else keeps a stalled domain from ending the crawl."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await two_domain_manager.add_request(url)
    await two_domain_manager.add_request(ready_url)

    with _frozen_clock() as clock:
        make_stalled(two_domain_manager, clock, url)
        assert (await two_domain_manager.check_readiness()).status == 'ready'


async def test_waiting_domain_masks_stall(two_domain_manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A domain waiting out a cooldown with work left keeps a stalled domain from ending the crawl."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    waiting_url = f'https://{SECOND_THROTTLED_DOMAIN}/page1'
    await two_domain_manager.add_request(url)
    await two_domain_manager.add_request(waiting_url)

    with _frozen_clock() as clock:
        make_stalled(two_domain_manager, clock, url)
        two_domain_manager.record_pacing_signal(RateLimitedSignal(waiting_url, wait=timedelta(seconds=60)))
        ready_at = two_domain_manager._domain_states[SECOND_THROTTLED_DOMAIN].throttled_until
        assert await two_domain_manager.check_readiness() == WaitingStatus(ready_at=ready_at)


async def test_empty_waiting_domain_does_not_mask_stall(
    two_domain_manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """A domain in a cooldown with no work left doesn't keep a stalled domain from being reported."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await two_domain_manager.add_request(url)

    with _frozen_clock() as clock:
        make_stalled(two_domain_manager, clock, url)
        two_domain_manager.record_pacing_signal(RateLimitedSignal(f'https://{SECOND_THROTTLED_DOMAIN}/page1'))
        readiness = await two_domain_manager.check_readiness()

    assert readiness.status == 'stalled'
    assert THROTTLED_DOMAIN in readiness.reason
    assert SECOND_THROTTLED_DOMAIN not in readiness.reason


async def test_lapsed_backoff_does_not_mask_stall(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A stalled domain between two 429s isn't progress just because its backoff has run out."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    with _frozen_clock() as clock:
        make_stalled(manager, clock, url)
        clock.now.return_value = manager._domain_states[THROTTLED_DOMAIN].throttled_until + timedelta(seconds=1)
        assert (await manager.check_readiness()).status == 'stalled'


async def test_empty_domain_not_stalled(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """A domain with no requests left is finished, not stalled."""
    with _frozen_clock() as clock:
        make_stalled(manager, clock, f'https://{THROTTLED_DOMAIN}/page1')
        assert (await manager.check_readiness()).status == 'finished'


async def test_stall_candidate_not_ready(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Test that a stalled domain doesn't read as ready, but its request can still be fetched."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)

    with _frozen_clock() as clock:
        make_stalled(manager, clock, url)
        clock.now.return_value = manager._domain_states[THROTTLED_DOMAIN].throttled_until + timedelta(seconds=1)

        assert (await manager.check_readiness()).status == 'stalled'
        request = await manager.fetch_next_request()

    assert request is not None
    assert request.url == url


async def test_work_in_progress_masks_stall(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Test that a request in progress elsewhere keeps a stall from being reported."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(f'https://{NON_THROTTLED_DOMAIN}/page1')
    assert await manager.fetch_next_request() is not None
    await manager.add_request(url)

    with _frozen_clock() as clock:
        make_stalled(manager, clock, url)
        assert (await manager.check_readiness()).status == 'waiting'


async def test_stall_candidate_adding_in_background(manager: ThrottlingRequestManager[RequestQueue]) -> None:
    """Test that requests still being added for a stalled domain keep the manager from finishing."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await manager.add_request(url)
    sub_manager = manager._sub_managers[THROTTLED_DOMAIN]

    with _frozen_clock() as clock, patch.object(sub_manager, 'check_readiness', return_value=WaitingStatus()):
        make_stalled(manager, clock, url)
        readiness = await manager.check_readiness()

    assert readiness.status == 'waiting'


async def test_purge_resets_stall_and_migrations(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """A purge clears the stall clock and the migration count."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await inner_queue.add_request(url)
    state = manager._domain_states[THROTTLED_DOMAIN]

    with _frozen_clock() as clock:
        make_stalled(manager, clock, url)
        assert await manager.fetch_next_request() is None

        await manager.purge()

    assert state.rate_limited_since is None
    assert state.last_rate_limited_at is None
    assert await manager.get_total_count() == 0
    assert await manager.get_handled_count() == 0


@pytest.mark.parametrize(
    'max_domain_stall',
    [
        pytest.param(timedelta(0), id='zero'),
        pytest.param(timedelta(seconds=-1), id='negative'),
    ],
)
async def test_max_domain_stall_must_be_positive(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    max_domain_stall: timedelta,
) -> None:
    """A non-positive `max_domain_stall` is rejected."""
    with pytest.raises(ValueError, match='max_domain_stall'):
        ThrottlingRequestManager(
            inner_queue,
            domains=TEST_DOMAINS,
            request_manager_opener=RequestQueue.open,
            service_locator=service_locator,
            max_domain_stall=max_domain_stall,
        )


@pytest.mark.parametrize(
    'option',
    [
        pytest.param('base_delay', id='base-delay'),
        pytest.param('max_delay', id='max-delay'),
    ],
)
@pytest.mark.parametrize(
    'delay',
    [
        pytest.param(timedelta(0), id='zero'),
        pytest.param(timedelta(seconds=-1), id='negative'),
    ],
)
async def test_delays_must_be_positive(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    option: str,
    delay: timedelta,
) -> None:
    """A non-positive `base_delay` or `max_delay` is rejected."""
    with pytest.raises(ValueError, match=option):
        ThrottlingRequestManager(
            inner_queue,
            domains=TEST_DOMAINS,
            request_manager_opener=RequestQueue.open,
            service_locator=service_locator,
            **{option: delay},  # ty: ignore[invalid-argument-type]
        )


async def test_unknown_throttle_by_is_rejected(inner_queue: RequestQueue, service_locator: ServiceLocator) -> None:
    """An unknown `throttle_by` is rejected."""
    with pytest.raises(ValueError, match='throttle_by'):
        ThrottlingRequestManager(
            inner_queue,
            domains=TEST_DOMAINS,
            throttle_by='site',  # ty: ignore[invalid-argument-type]
            request_manager_opener=RequestQueue.open,
            service_locator=service_locator,
        )


async def test_min_crawl_delay_must_not_be_negative(inner_queue: RequestQueue, service_locator: ServiceLocator) -> None:
    """A negative `min_crawl_delay` is rejected."""
    with pytest.raises(ValueError, match='min_crawl_delay'):
        ThrottlingRequestManager(
            inner_queue,
            domains=TEST_DOMAINS,
            request_manager_opener=RequestQueue.open,
            service_locator=service_locator,
            min_crawl_delay=timedelta(seconds=-1),
        )


async def test_other_domains_string_is_rejected(inner_queue: RequestQueue, service_locator: ServiceLocator) -> None:
    """A `domains` string other than `'all'` is rejected rather than read as a sequence of letters."""
    with pytest.raises(ValueError, match='domains'):
        ThrottlingRequestManager(
            inner_queue,
            domains='All',
            request_manager_opener=RequestQueue.open,
            service_locator=service_locator,
        )


@pytest.mark.parametrize(
    'max_throttled_domains',
    [
        pytest.param(0, id='zero'),
        pytest.param(-1, id='negative'),
    ],
)
async def test_max_throttled_domains_must_be_positive(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    max_throttled_domains: int,
) -> None:
    """A non-positive `max_throttled_domains` is rejected."""
    with pytest.raises(ValueError, match='max_throttled_domains'):
        ThrottlingRequestManager(
            inner_queue,
            domains='all',
            request_manager_opener=RequestQueue.open,
            service_locator=service_locator,
            max_throttled_domains=max_throttled_domains,
        )


@pytest.mark.parametrize(
    ('manager_id', 'error'),
    [
        pytest.param('a b/c', ValueError, id='reserved-characters'),
        pytest.param(5, TypeError, id='not-a-string'),
    ],
)
async def test_id_invalid_as_key_is_rejected(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    manager_id: object,
    error: type[Exception],
) -> None:
    """An explicit `id` that can't be part of a key-value store key is rejected."""
    with pytest.raises(error, match='ThrottlingRequestManager'):
        ThrottlingRequestManager(
            inner_queue,
            domains=TEST_DOMAINS,
            request_manager_opener=RequestQueue.open,
            service_locator=service_locator,
            id=manager_id,  # ty: ignore[invalid-argument-type]
        )


async def test_empty_persist_state_key_is_rejected(inner_queue: RequestQueue, service_locator: ServiceLocator) -> None:
    """An empty `persist_state_key` is rejected."""
    with pytest.raises(ValueError, match='persist_state_key'):
        ThrottlingRequestManager(
            inner_queue,
            domains='all',
            request_manager_opener=RequestQueue.open,
            service_locator=service_locator,
            persist_state_key='',
        )


async def test_all_domains_sub_manager_per_domain(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> None:
    """Under `domains='all'`, each new domain gets a sub-manager of its own, and the domains are persisted in order."""
    await all_domains_manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    await all_domains_manager.add_requests([f'https://{SECOND_THROTTLED_DOMAIN}/page1'])

    assert (await inner_queue.check_readiness()).status == 'finished'
    assert await all_domains_manager._sub_managers[THROTTLED_DOMAIN].get_total_count() == 1
    assert await all_domains_manager._sub_managers[SECOND_THROTTLED_DOMAIN].get_total_count() == 1
    persisted = await _persisted_domains(service_locator, 'CRAWLEE_THROTTLED_DOMAINS_all')
    assert persisted == [THROTTLED_DOMAIN, SECOND_THROTTLED_DOMAIN]


async def test_all_domains_list_saved_right_away(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
    service_locator: ServiceLocator,
) -> None:
    """Under `domains='all'`, a domain found in a storage transaction is persisted right away, and stays on rollback."""
    transaction = StorageTransaction()

    with transaction.activate():
        await all_domains_manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')
        transaction.rollback()

    assert await _persisted_domains(service_locator, 'CRAWLEE_THROTTLED_DOMAINS_all') == [THROTTLED_DOMAIN]


async def test_all_domains_hostless_goes_to_inner(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """Under `domains='all'`, a request without a hostname goes to `inner` and gets no sub-manager."""
    await all_domains_manager.add_request('http:///page1')

    assert await inner_queue.get_total_count() == 1
    assert all_domains_manager._sub_managers == {}


async def test_all_domains_paces_new_domain(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """Under `domains='all'`, a new domain's requests are dispatched from its sub-manager, and a 429 backs it off."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await all_domains_manager.add_requests([url, f'https://{THROTTLED_DOMAIN}/page2'])

    request = await all_domains_manager.fetch_next_request()
    assert request is not None
    assert all_domains_manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(seconds=60))) is True
    await all_domains_manager.reclaim_request(request)

    assert await all_domains_manager.fetch_next_request() is None
    assert (await all_domains_manager.check_readiness()).status == 'waiting'


async def test_all_domains_site_shares_one_clock(
    all_sites_manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """Under `domains='all'` with `registrable_domain`, a site and its subdomains share one clock."""
    await all_sites_manager.add_request('https://a.example.com/1')
    await all_sites_manager.add_request('https://b.example.com/1')

    request = await all_sites_manager.fetch_next_request()
    assert request is not None
    assert request.url == 'https://a.example.com/1'
    assert await all_sites_manager.fetch_next_request() is None


async def test_all_domains_hosts_without_site_apart(
    all_sites_manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """Under `domains='all'` with `registrable_domain`, hosts without a registrable domain are paced per hostname."""
    await all_sites_manager.add_request('http://127.0.0.1:8080/1')
    await all_sites_manager.add_request('http://localhost:8080/1')

    assert await all_sites_manager.fetch_next_request() is not None
    assert await all_sites_manager.fetch_next_request() is not None
    assert set(all_sites_manager._sub_managers) == {'127.0.0.1', 'localhost'}


async def test_custom_persist_state_key(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> None:
    """An explicit `persist_state_key` is where `domains='all'` persists its domains."""
    manager: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains='all',
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
        persist_state_key='MY_DOMAINS',
    )

    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    assert await _persisted_domains(service_locator, 'MY_DOMAINS') == [THROTTLED_DOMAIN]


@pytest.mark.parametrize(
    'batched',
    [
        pytest.param(False, id='add-request'),
        pytest.param(True, id='add-requests'),
    ],
)
async def test_all_domains_over_limit_rejected(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
    *,
    batched: bool,
) -> None:
    """A request for a domain beyond `max_throttled_domains` is added nowhere, and the requests that fit are added."""
    urls = [f'https://{domain}/page1' for domain in (THROTTLED_DOMAIN, SECOND_THROTTLED_DOMAIN, NON_THROTTLED_DOMAIN)]

    if batched:
        adding = all_domains_manager.add_requests(urls)
    else:
        for url in urls[:-1]:
            await all_domains_manager.add_request(url)
        adding = all_domains_manager.add_request(urls[-1])

    with pytest.raises(RuntimeError, match=NON_THROTTLED_DOMAIN):
        await adding

    assert await all_domains_manager.get_total_count() == 2
    assert NON_THROTTLED_DOMAIN not in all_domains_manager._sub_managers


async def test_all_domains_over_limit_names_ten(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """The error over `max_throttled_domains` names ten new domains and counts the rest."""
    fitting = [f'https://{THROTTLED_DOMAIN}/page1', f'https://{SECOND_THROTTLED_DOMAIN}/page1']
    over_limit = [f'https://site{i}.com/page1' for i in range(12)]

    with pytest.raises(RuntimeError, match='and 2 more') as error:
        await all_domains_manager.add_requests(fitting + over_limit)

    assert '"site9.com"' in str(error.value)
    assert '"site10.com"' not in str(error.value)


async def test_all_domains_over_limit_stops_fetching(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """After refusals over `max_throttled_domains`, fetching and readiness checks raise the first of them."""
    await all_domains_manager.add_requests([f'https://{THROTTLED_DOMAIN}/page1', f'https://{SECOND_THROTTLED_DOMAIN}/'])
    with pytest.raises(RuntimeError, match=NON_THROTTLED_DOMAIN):
        await all_domains_manager.add_request(f'https://{NON_THROTTLED_DOMAIN}/page1')
    with pytest.raises(RuntimeError, match=r'late\.com'):
        await all_domains_manager.add_request('https://late.com/page1')

    with pytest.raises(RuntimeError, match=NON_THROTTLED_DOMAIN):
        await all_domains_manager.fetch_next_request()
    with pytest.raises(RuntimeError, match=NON_THROTTLED_DOMAIN):
        await all_domains_manager.check_readiness()


@pytest.mark.parametrize(
    'reset',
    [
        pytest.param('purge', id='purge'),
        pytest.param('drop', id='drop'),
    ],
)
async def test_all_domains_reset_clears_refusal(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
    reset: Literal['purge', 'drop'],
) -> None:
    """`purge()` and `drop()` clear a refusal over `max_throttled_domains`, so fetching works again."""
    await all_domains_manager.add_requests([f'https://{THROTTLED_DOMAIN}/page1', f'https://{SECOND_THROTTLED_DOMAIN}/'])
    with pytest.raises(RuntimeError, match=NON_THROTTLED_DOMAIN):
        await all_domains_manager.add_request(f'https://{NON_THROTTLED_DOMAIN}/page1')

    await getattr(all_domains_manager, reset)()

    assert (await all_domains_manager.check_readiness()).status == 'finished'
    assert await all_domains_manager.fetch_next_request() is None


async def test_all_domains_429_refused_untracked(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """Under `domains='all'`, a 429 for a domain the manager has no state for is refused."""
    assert all_domains_manager.record_pacing_signal(RateLimitedSignal(f'https://{THROTTLED_DOMAIN}/page1')) is False


async def test_all_domains_retries_failed_open(inner_queue: RequestQueue, service_locator: ServiceLocator) -> None:
    """A new domain whose sub-manager failed to open isn't persisted or counted, and opens on the next request."""
    sub_queue = await RequestQueue.open(alias='retry-sub-queue', storage_backend=service_locator.get_storage_backend())
    opener = AsyncMock(side_effect=[RuntimeError('storage unavailable'), sub_queue])
    manager: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains='all',
        request_manager_opener=opener,
        service_locator=service_locator,
        id='retry',
        max_throttled_domains=1,
    )

    with pytest.raises(RuntimeError, match='storage unavailable'):
        await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    assert await _persisted_domains(service_locator, 'CRAWLEE_THROTTLED_DOMAINS_retry') is None
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    assert await sub_queue.get_total_count() == 1
    assert await _persisted_domains(service_locator, 'CRAWLEE_THROTTLED_DOMAINS_retry') == [THROTTLED_DOMAIN]


async def test_all_domains_failed_open_adds_rest(inner_queue: RequestQueue, service_locator: ServiceLocator) -> None:
    """A batch with a domain whose sub-manager fails to open adds the other domains' requests, then raises."""
    sub_queue = await RequestQueue.open(alias='rest-sub-queue', storage_backend=service_locator.get_storage_backend())
    opener = AsyncMock(side_effect=[OSError('File name too long'), sub_queue])
    manager: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains='all',
        request_manager_opener=opener,
        service_locator=service_locator,
    )

    with pytest.raises(OSError, match='File name too long'):
        await manager.add_requests([f'https://{SECOND_THROTTLED_DOMAIN}/page1', f'https://{THROTTLED_DOMAIN}/page1'])

    assert await sub_queue.get_total_count() == 1


async def test_all_domains_failed_hint_still_fetched(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A new domain whose sub-manager failed to take the processing-time hint still has its requests fetched."""
    sub_queue = await RequestQueue.open(alias='hint-sub-queue', storage_backend=service_locator.get_storage_backend())
    failing_hint = AsyncMock(side_effect=RuntimeError('storage unavailable'))
    monkeypatch.setattr(sub_queue, 'set_expected_request_processing_time', failing_hint)
    manager: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains='all',
        request_manager_opener=AsyncMock(return_value=sub_queue),
        service_locator=service_locator,
    )
    await manager.set_expected_request_processing_time(timedelta(minutes=1))
    url = f'https://{THROTTLED_DOMAIN}/page1'

    with pytest.raises(RuntimeError, match='storage unavailable'):
        await manager.add_request(url)
    await manager.add_request(url)

    request = await manager.fetch_next_request()
    assert request is not None
    assert request.url == url


async def test_all_domains_retries_failed_list_read(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """A failed read of the persisted domain list is retried, so the persisted domains still get their sub-managers."""
    failing_read = AsyncMock(side_effect=[RuntimeError('storage unavailable'), [THROTTLED_DOMAIN]])

    with patch.object(KeyValueStore, 'get_value', failing_read):
        with pytest.raises(RuntimeError, match='storage unavailable'):
            await all_domains_manager.check_readiness()
        await all_domains_manager.check_readiness()

    assert set(all_domains_manager._sub_managers) == {THROTTLED_DOMAIN}


async def test_all_domains_sub_manager_opened_once(inner_queue: RequestQueue, service_locator: ServiceLocator) -> None:
    """Concurrent adds for a new domain under `domains='all'` open its sub-manager once."""

    async def open_after_yield(**kwargs: Any) -> RequestQueue:
        # Lets the other adds reach the claim while this one is still opening the sub-manager.
        await asyncio.sleep(0)
        return await RequestQueue.open(**kwargs)

    opener = AsyncMock(side_effect=open_after_yield)
    manager: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains='all',
        request_manager_opener=opener,
        service_locator=service_locator,
    )

    await asyncio.gather(*(manager.add_request(f'https://{THROTTLED_DOMAIN}/page{i}') for i in range(3)))

    assert opener.await_count == 1


async def test_all_domains_crawl_delay_before_add(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
) -> None:
    """Under `domains='all'`, a crawl-delay that arrives before the domain has requests paces them once added."""
    signal = MinIntervalSignal(f'https://{THROTTLED_DOMAIN}/', interval=timedelta(seconds=60), scope='hostname')

    assert all_domains_manager.record_pacing_signal(signal) is True
    assert (await all_domains_manager.check_readiness()).status == 'finished'
    assert await all_domains_manager.fetch_next_request() is None

    await all_domains_manager.add_requests([f'https://{THROTTLED_DOMAIN}/page1', f'https://{THROTTLED_DOMAIN}/page2'])

    assert await all_domains_manager.fetch_next_request() is not None
    assert await all_domains_manager.fetch_next_request() is None
    assert (await all_domains_manager.check_readiness()).status == 'waiting'


async def test_all_domains_inner_request_migrates(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """Under `domains='all'`, an inner request of a domain in a cooldown moves into a sub-manager opened for it."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await inner_queue.add_request(url)
    all_domains_manager.record_pacing_signal(MinIntervalSignal(url, interval=timedelta(seconds=1), scope='hostname'))
    all_domains_manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(seconds=60)))

    assert await all_domains_manager.fetch_next_request() is None

    assert (await inner_queue.check_readiness()).status == 'finished'
    assert await all_domains_manager._sub_managers[THROTTLED_DOMAIN].get_total_count() == 1


async def test_all_domains_over_limit_inner_raises(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """An inner request that has to move into a domain beyond `max_throttled_domains` raises and stays in `inner`."""
    urls = [f'https://{NON_THROTTLED_DOMAIN}/page1', f'https://{NON_THROTTLED_DOMAIN}/page2']
    await inner_queue.add_requests(urls)
    signal = MinIntervalSignal(urls[0], interval=timedelta(seconds=60), scope='hostname')
    all_domains_manager.record_pacing_signal(signal)
    for domain in (THROTTLED_DOMAIN, SECOND_THROTTLED_DOMAIN):
        url = f'https://{domain}/page1'
        await all_domains_manager.add_request(url)
        all_domains_manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(seconds=60)))

    # The first dispatch arms the crawl-delay, so the second request is fetched in the cooldown.
    assert await all_domains_manager.fetch_next_request() is not None
    with pytest.raises(RuntimeError, match=NON_THROTTLED_DOMAIN):
        await all_domains_manager.fetch_next_request()

    reclaimed = await inner_queue.fetch_next_request()
    assert reclaimed is not None
    assert reclaimed.url == urls[1]


@pytest.mark.parametrize(
    ('domains', 'warnings'),
    [
        pytest.param('all', 1, id='all-domains'),
        pytest.param([SECOND_THROTTLED_DOMAIN], 0, id='listed-domains'),
    ],
)
async def test_inner_requests_warn_once_under_all(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    caplog: pytest.LogCaptureFixture,
    domains: list[str] | Literal['all'],
    warnings: int,
) -> None:
    """Requests fetched from `inner` log a single warning that they aren't paced, only under `domains='all'`."""
    manager: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains=domains,
        request_manager_opener=RequestQueue.open,
        service_locator=service_locator,
    )
    await inner_queue.add_requests([f'https://{THROTTLED_DOMAIN}/page1', f'https://{THROTTLED_DOMAIN}/page2'])

    with caplog.at_level(logging.WARNING, logger=MANAGER_MODULE):
        assert await manager.fetch_next_request() is not None
        assert await manager.fetch_next_request() is not None

    assert len([r for r in caplog.records if 'go out unpaced' in r.getMessage()]) == warnings


async def test_all_domains_reopens_persisted_domains(fs_service_locator: ServiceLocator) -> None:
    """Under `domains='all'`, a restarted manager reopens the sub-managers of the domains a previous run met."""
    manager = await _open_fs_manager(fs_service_locator, 'all')
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    restarted = await _restart_fs_manager(fs_service_locator, 'all')

    assert (await restarted.check_readiness()).status == 'ready'
    request = await restarted.fetch_next_request()
    assert request is not None
    assert request.url == f'https://{THROTTLED_DOMAIN}/page1'


@pytest.mark.parametrize(
    ('stored_by', 'fetched_by'),
    [
        pytest.param('hostname', 'registrable_domain', id='hostname-to-site'),
        pytest.param('registrable_domain', 'hostname', id='site-to-hostname'),
    ],
)
async def test_all_domains_throttle_by_change_raises(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    stored_by: Literal['hostname', 'registrable_domain'],
    fetched_by: Literal['hostname', 'registrable_domain'],
) -> None:
    """A request stored under another `throttle_by` makes the fetch raise and stays queued for the original setting."""

    def open_manager(throttle_by: Literal['hostname', 'registrable_domain']) -> ThrottlingRequestManager[RequestQueue]:
        return ThrottlingRequestManager(
            inner_queue,
            domains='all',
            throttle_by=throttle_by,
            request_manager_opener=RequestQueue.open,
            service_locator=service_locator,
            id='switched',
        )

    await open_manager(stored_by).add_request('https://www.example.com/page1')

    with pytest.raises(RuntimeError, match='throttle_by'):
        await open_manager(fetched_by).fetch_next_request()

    request = await open_manager(stored_by).fetch_next_request()
    assert request is not None
    assert request.url == 'https://www.example.com/page1'


async def test_drop_forgets_discovered_domains(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
    service_locator: ServiceLocator,
) -> None:
    """`drop()` deletes the persisted domain list, so neither this manager nor a new one reopens the dropped domains."""
    await all_domains_manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    await all_domains_manager.drop()
    await all_domains_manager.check_readiness()

    assert all_domains_manager._sub_managers == {}
    assert await _persisted_domains(service_locator, 'CRAWLEE_THROTTLED_DOMAINS_all') is None


async def test_drop_failed_delete_forgets_domains(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A `drop()` whose delete of the domain list fails still doesn't reopen the dropped domains."""
    await all_domains_manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')
    store = all_domains_manager._domain_list_store
    assert store is not None
    monkeypatch.setattr(store, 'delete_value', AsyncMock(side_effect=RuntimeError('storage unavailable')))

    with pytest.raises(RuntimeError, match='storage unavailable'):
        await all_domains_manager.drop()
    await all_domains_manager.check_readiness()

    assert all_domains_manager._sub_managers == {}


async def test_purge_keeps_discovered_domains(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
    service_locator: ServiceLocator,
) -> None:
    """`purge()` keeps the discovered domains throttled and persisted."""
    await all_domains_manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    await all_domains_manager.purge()

    assert set(all_domains_manager._sub_managers) == {THROTTLED_DOMAIN}
    assert list(all_domains_manager._discovered_domains) == [THROTTLED_DOMAIN]
    assert await _persisted_domains(service_locator, 'CRAWLEE_THROTTLED_DOMAINS_all') == [THROTTLED_DOMAIN]


async def test_all_domains_inner_finishes_in_inner(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """A request fetched from `inner` is completed there, even if its domain gets a sub-manager while in progress."""
    await inner_queue.add_request(f'https://{THROTTLED_DOMAIN}/start')
    request = await all_domains_manager.fetch_next_request()
    assert request is not None

    await all_domains_manager.add_request(f'https://{THROTTLED_DOMAIN}/next')
    await all_domains_manager.mark_request_as_handled(request)

    assert (await inner_queue.check_readiness()).status == 'finished'


async def test_processing_time_reaches_new_domain(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
) -> None:
    """A sub-manager opened after `set_expected_request_processing_time` still gets the hint."""
    sub_manager = AsyncMock(spec=RequestQueue)
    manager: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains='all',
        request_manager_opener=AsyncMock(return_value=sub_manager),
        service_locator=service_locator,
    )

    await manager.set_expected_request_processing_time(timedelta(minutes=10))
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    sub_manager.set_expected_request_processing_time.assert_awaited_once_with(timedelta(minutes=10))


@pytest.mark.parametrize(
    'reset',
    [
        pytest.param('purge', id='purge'),
        pytest.param('drop', id='drop'),
    ],
)
async def test_processing_time_reaches_new_domain_after_reset(
    inner_queue: RequestQueue,
    service_locator: ServiceLocator,
    reset: Literal['purge', 'drop'],
) -> None:
    """A sub-manager opened after `purge()` or `drop()` gets the hint set after it."""
    sub_manager = AsyncMock(spec=RequestQueue)
    manager: ThrottlingRequestManager[RequestQueue] = ThrottlingRequestManager(
        inner_queue,
        domains='all',
        request_manager_opener=AsyncMock(return_value=sub_manager),
        service_locator=service_locator,
    )

    await manager.set_expected_request_processing_time(timedelta(minutes=10))
    await getattr(manager, reset)()
    await manager.set_expected_request_processing_time(timedelta(minutes=1))
    await manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    sub_manager.set_expected_request_processing_time.assert_awaited_once_with(timedelta(minutes=1))


async def test_failed_domain_persist_adds_nothing(
    all_domains_manager: ThrottlingRequestManager[RequestQueue],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A new domain whose persisting fails gets no sub-manager, and its request is added nowhere."""
    await all_domains_manager.check_readiness()
    store = all_domains_manager._domain_list_store
    assert store is not None
    monkeypatch.setattr(store, 'set_value', AsyncMock(side_effect=RuntimeError('storage unavailable')))

    with pytest.raises(RuntimeError, match='storage unavailable'):
        await all_domains_manager.add_request(f'https://{THROTTLED_DOMAIN}/page1')

    assert THROTTLED_DOMAIN not in all_domains_manager._sub_managers
    assert all_domains_manager._discovered_domains == {}
    assert await all_domains_manager.get_total_count() == 0


async def test_inner_request_migrates_while_throttled(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """An inner request whose domain is in a cooldown moves into the domain's sub-manager instead of being fetched."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await inner_queue.add_request(url)
    manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(seconds=60)))

    assert await manager.fetch_next_request() is None

    assert (await inner_queue.check_readiness()).status == 'finished'
    assert await manager._sub_managers[THROTTLED_DOMAIN].get_total_count() == 1
    assert await manager.get_total_count() == 1
    assert await manager.get_handled_count() == 0
    assert (await manager.check_readiness()).status == 'waiting'


async def test_inner_request_dispatched_when_not_throttled(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """An inner request whose domain isn't in a cooldown is fetched from inner."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await inner_queue.add_request(url)

    request = await manager.fetch_next_request()

    assert request is not None
    assert request.url == url
    assert await manager._sub_managers[THROTTLED_DOMAIN].get_total_count() == 0


async def test_migrated_copy_is_unhandled(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """The request that lands in the sub-manager isn't marked handled along with the inner one."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await inner_queue.add_request(url)

    with _frozen_clock() as clock:
        manager.record_pacing_signal(RateLimitedSignal(url))
        assert await manager.fetch_next_request() is None

        clock.now.return_value = manager._domain_states[THROTTLED_DOMAIN].throttled_until
        request = await manager.fetch_next_request()

    assert request is not None
    assert request.url == url
    assert request.handled_at is None


async def test_migration_count_is_capped(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """One fetch moves at most `_MAX_INNER_MIGRATIONS` requests out of inner."""
    await inner_queue.add_requests([f'https://{THROTTLED_DOMAIN}/page{i}' for i in range(3)])
    manager.record_pacing_signal(RateLimitedSignal(f'https://{THROTTLED_DOMAIN}/', wait=timedelta(seconds=60)))

    with patch(f'{MANAGER_MODULE}._MAX_INNER_MIGRATIONS', 2):
        assert await manager.fetch_next_request() is None

    assert await inner_queue.get_handled_count() == 2
    assert await manager._sub_managers[THROTTLED_DOMAIN].get_total_count() == 2


@pytest.mark.parametrize(
    ('add_request_mock', 'expected_error'),
    [
        pytest.param(AsyncMock(side_effect=RuntimeError('storage failure')), RuntimeError, id='error'),
        pytest.param(AsyncMock(side_effect=asyncio.CancelledError), asyncio.CancelledError, id='cancelled'),
        pytest.param(AsyncMock(return_value=None), RuntimeError, id='refused'),
    ],
)
async def test_migration_failure_reclaims_request(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
    add_request_mock: AsyncMock,
    expected_error: type[BaseException],
) -> None:
    """A request whose migration fails goes back to inner before the error is raised."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await inner_queue.add_request(url)
    manager.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(seconds=60)))
    await manager._ensure_sub_managers()

    sub_manager = manager._sub_managers[THROTTLED_DOMAIN]
    with patch.object(sub_manager, 'add_request', add_request_mock), pytest.raises(expected_error):
        await manager.fetch_next_request()

    assert await inner_queue.get_handled_count() == 0
    assert await manager.get_total_count() == 1
    request = await inner_queue.fetch_next_request()
    assert request is not None
    assert request.url == url


async def test_stall_sees_migrated_inner_work(
    manager: ThrottlingRequestManager[RequestQueue],
    inner_queue: RequestQueue,
) -> None:
    """Moving a stalled domain's request out of inner lets the stall be reported."""
    url = f'https://{THROTTLED_DOMAIN}/page1'
    await inner_queue.add_request(url)

    with _frozen_clock() as clock:
        request = await manager.fetch_next_request()
        assert request is not None
        make_stalled(manager, clock, url)
        await manager.reclaim_request(request)
        assert (await manager.check_readiness()).status != 'stalled'

        assert await manager.fetch_next_request() is None
        assert (await manager.check_readiness()).status == 'stalled'


# ── Utility Tests ──────────────────────────────────────


def test_parse_retry_after_none_value() -> None:
    assert parse_retry_after_header(None) is None


def test_parse_retry_after_empty_string() -> None:
    assert parse_retry_after_header('') is None


def test_parse_retry_after_integer_seconds() -> None:
    result = parse_retry_after_header('120')
    assert result == timedelta(seconds=120)


def test_parse_retry_after_zero_seconds() -> None:
    """A delay of `0` carries no backoff, so it must be reported as a missing header."""
    assert parse_retry_after_header('0') is None


def test_parse_retry_after_negative_seconds() -> None:
    """`delay-seconds` is non-negative per RFC 7231; a malformed negative value must be ignored."""
    assert parse_retry_after_header('-5') is None


def test_parse_retry_after_invalid_value() -> None:
    assert parse_retry_after_header('not-a-date-or-number') is None


@pytest.mark.parametrize(
    'value',
    [
        pytest.param('86401', id='just-over-a-day'),
        pytest.param('1' + '0' * 15, id='past-the-timedelta-range'),
        pytest.param('Fri, 31 Dec 9999 23:59:59 GMT', id='far-future-date'),
    ],
)
def test_parse_retry_after_capped_at_one_day(value: str) -> None:
    """A Retry-After delay longer than one day is capped at one day."""
    assert parse_retry_after_header(value) == timedelta(days=1)


def test_parse_retry_after_http_date_with_timezone() -> None:
    """A future HTTP-date with explicit timezone should yield a positive delay."""
    future = datetime.now(UTC) + timedelta(seconds=120)
    header = future.strftime('%a, %d %b %Y %H:%M:%S GMT')

    result = parse_retry_after_header(header)

    assert result is not None
    assert timedelta(seconds=60) < result <= timedelta(seconds=121)


def test_parse_retry_after_naive_http_date_treated_as_utc() -> None:
    """A future HTTP-date without timezone info should be treated as UTC, not raise on subtraction."""
    future = datetime.now(UTC) + timedelta(seconds=120)
    # Format without any timezone designator — `parsedate_to_datetime` returns a naive datetime here.
    header = future.strftime('%a, %d %b %Y %H:%M:%S')

    result = parse_retry_after_header(header)

    assert result is not None
    assert timedelta(seconds=60) < result <= timedelta(seconds=121)
