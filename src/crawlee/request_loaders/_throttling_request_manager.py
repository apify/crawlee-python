from __future__ import annotations

import asyncio
import ipaddress
import time
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from logging import DEBUG, getLogger
from typing import TYPE_CHECKING, Generic, Literal, Protocol, TypeVar, cast
from urllib.parse import quote

from cachetools import TTLCache
from typing_extensions import override
from yarl import URL

from crawlee._service_locator import ServiceLocator, active_service_locator
from crawlee._service_locator import service_locator as public_service_locator
from crawlee._utils.crypto import compute_short_hash
from crawlee._utils.docs import docs_group
from crawlee._utils.ids import validate_id
from crawlee._utils.log import LoggerOnce
from crawlee._utils.public_suffix import public_suffix_list
from crawlee.request_loaders._request_manager import RequestManager

from ._types import FinishedStatus, StalledStatus, WaitingStatus
from ._utils import join_request_source_statuses

if TYPE_CHECKING:
    from collections.abc import MutableMapping, Sequence

    from crawlee._request import Request
    from crawlee.configuration import Configuration
    from crawlee.storage_backends import StorageBackend
    from crawlee.storage_backends.models import ProcessedRequest
    from crawlee.storages import KeyValueStore

    from ._types import PacingScope, PacingSignal, RequestSourceStatus

logger = getLogger(__name__)

TRequestManager = TypeVar('TRequestManager', bound=RequestManager)

TRequestManager_co = TypeVar('TRequestManager_co', bound=RequestManager, covariant=True)
"""Covariant counterpart of `TRequestManager`, for protocols that only ever return a request manager."""

_NEVER_THROTTLED = datetime.min.replace(tzinfo=UTC)
"""Sentinel timestamp meaning one of a domain's throttle clocks has never been armed."""

_MAX_BACKOFF_EXPONENT = 20
"""Highest exponent the 429 backoff doubles to. `max_delay` caps the delay far below this, while an unbounded exponent
eventually overflows the `timedelta` multiplication. Low enough that the doubling stays representable for any
`base_delay` up to a year.
"""

_MAX_INNER_MIGRATIONS = 1000
"""How many requests one fetch may move out of `inner` before it returns `None`."""

_PERSIST_STATE_KEY_PREFIX = 'CRAWLEE_THROTTLED_DOMAINS_'
"""Prefix of the default key under which `domains='all'` keeps the list of domains it throttles."""

_MIGRATION_STATE_KEY_PREFIX = 'CRAWLEE_THROTTLER_STATE_'
"""Prefix of the key under which a manager keeps how many requests it moved out of `inner`."""

_MIGRATED_COUNT_FIELD = 'migratedFromInner'
"""Field of the record under `_MIGRATION_STATE_KEY_PREFIX` that holds the count."""

_MAX_NAMED_DOMAINS = 10
"""How many domains the error about `max_throttled_domains` names before it only counts the rest."""

_MAX_ALIAS_LENGTH = 255
"""Longest alias of a sub-manager. The file-system backend names a directory after it, and the SQL backend keeps it in
a column of this length."""

_EXHAUSTED_DOMAIN_TTL = timedelta(seconds=30)
"""How long fetches and readiness checks skip a sub-manager that reported `finished`. A readiness check that would
report the crawl finished or stalled asks it anyway. A request that reaches a skipped sub-manager other than through the
manager, such as from another process sharing an SQL or Redis store, can wait this long while other domains have
work."""


@docs_group('Request loaders')
class ThrottlingRequestManager(RequestManager, Generic[TRequestManager]):
    """A request manager that wraps another and enforces per-domain delays.

    Requests for explicitly configured domains are routed into dedicated sub-managers, so each request lives in exactly
    one store and is deduplicated there. A configured-domain request that's already in `inner` moves into the domain's
    sub-manager if it's fetched during the domain's cooldown. Otherwise it's dispatched and completed in `inner`. With
    `domains='all'`, every request already in `inner` moves into its domain's sub-manager before it's dispatched, and
    each domain gets its sub-manager with its first request, up to `max_throttled_domains` domains.

    `fetch_next_request()` takes from the sub-manager whose domain has been waiting the longest, skipping domains in a
    cooldown, and falls back to the inner manager when no sub-manager yields a request. If nothing can be dispatched
    right now, it returns `None` rather than waiting, so the caller's task slot is released. `check_readiness()` then
    reports the crawl as waiting until the earliest cooldown ends, so it idles instead of ending early.

    The crawler reports HTTP 429 responses and robots.txt crawl-delay directives through `record_pacing_signal`, which
    wrapping managers such as `RequestManagerTandem` forward, so the throttler paces its domains wherever it sits.

    The crawler's `same_domain_delay` builds one with `domains='all'` and `throttle_by='registrable_domain'`. Pass one
    like that as the crawler's `request_manager`, and `same_domain_delay` raises its `min_crawl_delay` instead.

    The class is generic over the wrapped manager type. The first asynchronous operation opens one sub-manager per
    throttled domain through `request_manager_opener`, so all of them share the subclass and backing store of `inner`;
    `record_pacing_signal` never opens anything. The opener must accept `alias`, `storage_backend`, and `configuration`
    keyword arguments (as `RequestQueue.open` does) and return the same concrete subclass as `inner`. Without `inner`,
    the opener also opens the default store, such as the default request queue, on first use.

    Requests a previous run left in a persistent store become visible again at open, if the manager has the same `id` as
    in that run. The default `purge_on_start=True` empties them; `purge_on_start=False` resumes them. Named stores are
    exempt from that purge and aliased ones are not, so a named `inner` keeps its requests while the per-domain stores
    are emptied. A request that moved out of a named `inner` is then lost, since `inner` holds it as handled. Under
    `domains='all'`, the manager keeps the domains it throttles in the default key-value store under
    `persist_state_key`, so a restart reopens their sub-managers too.

    ### Usage

    ```python
    from crawlee.crawlers import BasicCrawler
    from crawlee.request_loaders import ThrottlingRequestManager
    from crawlee.storages import RequestQueue

    throttler = ThrottlingRequestManager(
        domains=['api.example.com', 'slow-site.org'],
        request_manager_opener=RequestQueue.open,
    )
    crawler = BasicCrawler(request_manager=throttler)
    ```
    """

    __next_id = 0

    def __init__(
        self,
        inner: TRequestManager | None = None,
        *,
        domains: Sequence[str] | Literal['all'],
        throttle_by: Literal['hostname', 'registrable_domain'] = 'hostname',
        request_manager_opener: OpenRequestManagerFunction[TRequestManager],
        id: str | None = None,
        service_locator: ServiceLocator | None = None,
        base_delay: timedelta = timedelta(seconds=2),
        max_delay: timedelta = timedelta(seconds=60),
        max_domain_stall: timedelta = timedelta(seconds=900),
        min_crawl_delay: timedelta = timedelta(0),
        max_throttled_domains: int = 100,
        persist_state_key: str | None = None,
    ) -> None:
        """Initialize the throttling manager.

        Args:
            inner: The underlying request manager to wrap (typically a `RequestQueue`). Requests for non-throttled
                domains are stored here. If omitted, `request_manager_opener` opens the default one on first use,
                which the whole process shares.
            domains: Domains to throttle, each given as a bare hostname such as `api.example.com`, or as any URL on
                the domain, of which only the hostname is used. Blank entries are ignored, so a list built by
                splitting a string needs no pruning. Only requests matching these domains will be routed to
                per-domain sub-managers. Matching is spelling-insensitive: casing, punycode versus Unicode, and a
                trailing root dot are all normalized away. With the default `throttle_by`, it's also exact. Subdomain
                wildcards such as `*.example.com` are not supported. List each subdomain explicitly, or set
                `throttle_by='registrable_domain'`. Pass `'all'` to throttle every domain the requests come from, each
                getting its sub-manager with its first request, whether added or already in `inner`.
            throttle_by: What counts as one domain. `'hostname'` paces each hostname on its own. `'registrable_domain'`
                gives a site and its subdomains, such as `example.com` and `www.example.com`, one delay and one
                sub-manager, and makes each `domains` entry cover its whole site. Sites come from the ICANN section of
                the Public Suffix List, so sites on a shared hosting domain, such as `alice.github.io` and
                `bob.github.io`, count as one. Hosts without a registrable domain, such as IP addresses and `localhost`,
                stay per hostname.
            request_manager_opener: Async callable used to open one sub-manager per throttled domain on first use.
                Must accept `alias`, `storage_backend`, and `configuration` keyword arguments and return the same
                concrete subclass as `inner` (e.g. `RequestQueue.open` when `inner` is a `RequestQueue`). Without
                `inner`, it's also called without `alias` to open the default one.
            id: An identifier of the manager, used in the aliases of the per-domain sub-managers, in the default
                `persist_state_key` and in the key of the record that counts the requests moved out of `inner`. Defaults
                to a per-process counter of the `ThrottlingRequestManager` instances created without an `id`. Pass the
                same `id` after a restart to resume the requests of the previous run. Explicit IDs share one namespace
                with the generated ones, so avoid explicit IDs like `'0'` or `'1'`.
            service_locator: Service locator for creating sub-managers and the default `inner`, and for opening the
                default key-value store, which keeps the manager's state. Defaults to the one active when the manager is
                created: the crawler's within its methods, the global one elsewhere. The public `service_locator` stands
                for that one too.
            base_delay: Initial delay after the first 429 response from a domain. Must be positive.
            max_delay: Maximum delay between requests to a rate-limited domain. Must be positive.
            max_domain_stall: How long a domain may rate-limit every request before the crawler raises
                `PersistentRateLimitError`. A crawler running with `keep_alive` never raises it. The crawler checks
                for a stall about twice a second, so a window under a second may not be detected.
            min_crawl_delay: Minimum interval between two requests to each throttled domain. A longer robots.txt
                crawl-delay takes precedence. A `MinIntervalEverywhereSignal` raises it, and never lowers it.
            max_throttled_domains: How many domains `domains='all'` throttles before it refuses new ones, since each of
                them holds a sub-manager of its own. Adding a request for a domain beyond this limit raises
                `RuntimeError`, and from then on so do `fetch_next_request` and `check_readiness`, so a crawler stops.
                A domain counts from its first request, added or moved out of `inner`, also when an
                `AdaptivePlaywrightCrawler` run that added it is then dropped.
            persist_state_key: Key under which `domains='all'` keeps the domains it throttles in the default key-value
                store, so a restart with `purge_on_start=False` reopens their sub-managers. Defaults to
                `CRAWLEE_THROTTLED_DOMAINS_{id}`.

        Raises:
            TypeError: If `id` is not a string.
            ValueError: If `domains` is a string other than `'all'`, if a non-blank entry of `domains` does not yield a
                hostname a crawled URL could match, if `throttle_by` is unknown, if `base_delay`, `max_delay`,
                `max_domain_stall` or `max_throttled_domains` is not positive, if `min_crawl_delay` is negative, if
                `persist_state_key` is empty, or if `id` can't be part of a key-value store key.
        """
        # A string is a sequence of strings too, so a misspelled `'all'` would otherwise throttle single letters.
        if isinstance(domains, str) and domains != 'all':
            raise ValueError(f"domains must be a sequence of domains or 'all', got {domains!r}.")

        if throttle_by not in ('hostname', 'registrable_domain'):
            raise ValueError(f"throttle_by must be 'hostname' or 'registrable_domain', got {throttle_by!r}.")

        # A zero delay would let the crawler defer a rate-limited request and dispatch it again at once.
        if base_delay <= timedelta(0):
            raise ValueError(f'base_delay must be positive, got {base_delay}.')

        if max_delay <= timedelta(0):
            raise ValueError(f'max_delay must be positive, got {max_delay}.')

        if max_domain_stall <= timedelta(0):
            raise ValueError(f'max_domain_stall must be positive, got {max_domain_stall}.')

        if min_crawl_delay < timedelta(0):
            raise ValueError(f'min_crawl_delay must not be negative, got {min_crawl_delay}.')

        if max_throttled_domains <= 0:
            raise ValueError(f'max_throttled_domains must be positive, got {max_throttled_domains}.')

        if persist_state_key == '':
            raise ValueError('persist_state_key must not be empty.')

        if id is not None:
            validate_id(id, type(self).__name__)

        self._inner = inner
        self._owns_inner = inner is None
        """Whether `inner` is the default store, which `drop()` forgets so the next use opens it again."""
        self._inner_lock = asyncio.Lock()
        # The public `service_locator` resolves to the active service locator on each use, so the manager keeps the one
        # active now, the same as without the argument.
        if service_locator is None or service_locator is public_service_locator:
            service_locator = active_service_locator.get()
        self._service_locator = service_locator
        self._base_delay = base_delay
        self._max_delay = max_delay
        self._max_domain_stall = max_domain_stall
        self._min_crawl_delay = min_crawl_delay
        self._request_manager_opener = request_manager_opener
        self._throttle_by = throttle_by
        self._logger_once = LoggerOnce(logger)
        self._throttles_every_domain = domains == 'all'
        listed = [] if domains == 'all' else domains
        # Padding on an entry would otherwise survive parsing into a key no crawled hostname can match.
        listed_keys = [self._parse_configured_domain(entry) for d in listed if (entry := d.strip())]
        # Entries spelled differently, or several hosts of one site, can give the same key.
        self._listed_domains = list(dict.fromkeys(listed_keys))
        self._domain_states: dict[str, _DomainState] = {key: _DomainState(domain=key) for key in self._listed_domains}
        """Throttle state of each domain. Under `domains='all'`, a domain can have a state but no sub-manager, such as
        one whose robots.txt crawl-delay arrived before its first request."""
        # A generated ID is taken only after the calls that can raise, so a failed construction doesn't skip one.
        if id is None:
            id = str(ThrottlingRequestManager.__next_id)
            ThrottlingRequestManager.__next_id += 1
        self._discovered_domains: dict[str, None] = {}
        """Domains `domains='all'` throttles, persisted under `persist_state_key`, in the order they were met."""
        self._max_throttled_domains = max_throttled_domains
        self._persist_state_key = (
            persist_state_key if persist_state_key is not None else f'{_PERSIST_STATE_KEY_PREFIX}{id}'
        )
        self._domain_list_store: KeyValueStore | None = None
        self._id = id
        self._sub_managers: dict[str, TRequestManager] = {}
        self._sub_managers_ready = False
        self._sub_managers_lock = asyncio.Lock()
        self._in_flight_from_inner: set[tuple[str, str]] = set()
        """`(unique_key, url)` pairs of requests that `fetch_next_request` took from `inner` and dispatched, which must
        be completed there, even if their domain has a sub-manager. A request fetched while its domain is in a cooldown,
        and every one with a hostname under `domains='all'`, moves into the domain's sub-manager instead. The URL is
        part of the key because an explicit `unique_key` is only unique per store. Identical pairs held by `inner` and
        by a sub-manager are indistinguishable, so their completions can cross; both stores hold the key, so the cost is
        a duplicate crawl and a retry without the domain's delay."""
        # Follows the ID, as the aliases of the sub-managers that hold the moved requests do.
        self._migration_state_key = f'{_MIGRATION_STATE_KEY_PREFIX}{id}'
        self._migrated_from_inner = 0
        """Number of requests moved from `inner` into a sub-manager. Both stores count such a request, so the handled
        and total counts subtract it."""
        self._migration_state: MutableMapping[str, int] | None = None
        """The auto-saved record of `_migrated_from_inner`. `None` until the first move, unless a previous run left a
        record, since the store keeps saving every auto-saved value until it's closed."""
        self._expected_request_processing_time: timedelta | None = None
        """The longest `set_expected_request_processing_time` value since the last purge or drop, kept for a default
        `inner` or a sub-manager opened later."""
        self._exhausted_domains = TTLCache[str, bool](
            maxsize=float('inf'), ttl=_EXHAUSTED_DOMAIN_TTL.total_seconds(), timer=time.monotonic
        )
        """Domains whose sub-manager reported `finished`, skipped until a request is added to them through the manager
        or such an add is committed, a check finds work in their sub-manager, or the entry expires."""
        self._domain_adds = Counter[str]()
        """How many adds each domain's sub-manager got through the manager, moves out of `inner` included. Failed ones
        count, as they may have stored requests too. An add that a storage transaction defers counts again when its
        requests are committed. A check of the sub-manager during which an add ended doesn't mark the domain, since its
        answer may predate the add."""
        self._domain_limit_message: str | None = None
        """Message of the first refusal over `max_throttled_domains`. Fetching and readiness checks raise it from then
        on, so a crawl stops instead of failing every page that links to a new domain."""

    @property
    def inner(self) -> TRequestManager | None:
        """The wrapped request manager that stores requests for non-throttled domains.

        `None` until the default one is opened on first use, and again after `drop()`, if no `inner` was passed.
        """
        return self._inner

    @override
    async def drop(self) -> None:
        """Drop the inner manager and all sub-managers, and reset transient throttle state as `purge()` does.

        Any robots.txt-derived `crawl_delay` is preserved. The domains discovered under `domains='all'` are forgotten.
        """
        await self._ensure_sub_managers()
        inner = await self._get_inner()
        await asyncio.gather(inner.drop(), *(sm.drop() for sm in self._sub_managers.values()))
        self._discovered_domains.clear()
        self._sub_managers.clear()
        self._sub_managers_ready = False
        self._in_flight_from_inner.clear()
        self._exhausted_domains.clear()
        self._domain_limit_message = None
        self._expected_request_processing_time = None
        for state in self._domain_states.values():
            state.reset_throttling()
        if self._owns_inner:
            self._inner = None
        await self._reset_migrated_count()
        # The list only reopens sub-managers, and they are gone now.
        if self._domain_list_store is not None:
            await self._domain_list_store.delete_value(self._persist_state_key)

    @override
    async def purge(self) -> None:
        """Empty the inner manager and all sub-managers, and reset transient per-domain throttle state.

        The throttled domains and any robots.txt-derived `crawl_delay` are preserved. Only the dynamic backoff
        state (consecutive 429 counter, the throttle clocks and the stall clock), the kept processing-time hint,
        and a refusal over `max_throttled_domains` are cleared. Sub-managers stay open; they're just emptied.
        """
        await self._ensure_sub_managers()
        inner = await self._get_inner()
        await asyncio.gather(inner.purge(), *(sm.purge() for sm in self._sub_managers.values()))
        self._in_flight_from_inner.clear()
        self._exhausted_domains.clear()
        self._domain_limit_message = None
        self._expected_request_processing_time = None
        for state in self._domain_states.values():
            state.reset_throttling()
        await self._reset_migrated_count()

    @override
    async def set_expected_request_processing_time(self, processing_time: timedelta) -> None:
        # Opened before the value is kept, so the sub-managers opened here get the new value only from the loop below.
        await self._ensure_sub_managers()
        # A request queue keeps only the longest value, so the one kept for a later `inner` or sub-manager follows suit.
        # Otherwise a shorter value set last would reach it alone and cut the locks of a consumer that holds requests
        # longer.
        kept = self._expected_request_processing_time
        self._expected_request_processing_time = processing_time if kept is None else max(kept, processing_time)
        await asyncio.gather(
            *(manager.set_expected_request_processing_time(processing_time) for manager in self._opened_managers())
        )

    @override
    async def extend_request_processing_time(self, request: Request, delta: timedelta) -> bool:
        await self._ensure_sub_managers()
        manager = await self._fetch_owner(request)
        return await manager.extend_request_processing_time(request, delta)

    @override
    async def add_request(self, request: str | Request, *, forefront: bool = False) -> ProcessedRequest | None:
        """Add a request, routing it to the appropriate manager.

        Requests for throttled domains are routed directly to their per-domain sub-manager. All other requests go to
        the inner manager.

        Raises:
            RuntimeError: If the request's domain is new to `domains='all'` and `max_throttled_domains` domains are
                already throttled.
        """
        await self._ensure_sub_managers()

        url = self._get_url_from_request(request)
        domain = self._extract_domain(url)

        if self._is_throttled(domain):
            sub_manager = await self._get_sub_manager(domain)
            try:
                return await sub_manager.add_request(request, forefront=forefront)
            finally:
                self._count_domain_add(domain)

        inner = await self._get_inner()
        return await inner.add_request(request, forefront=forefront)

    @override
    async def add_requests(
        self,
        requests: Sequence[str | Request],
        *,
        forefront: bool = False,
        batch_size: int = 1000,
        wait_time_between_batches: timedelta = timedelta(seconds=1),
        wait_for_all_requests_to_be_added: bool = False,
        wait_for_all_requests_to_be_added_timeout: timedelta | None = None,
    ) -> None:
        """Add multiple requests, routing each to the appropriate manager.

        Raises:
            RuntimeError: If some requests' domains are new to `domains='all'` and `max_throttled_domains` domains are
                already throttled. The other requests are added first, as they are when the sub-manager of a domain
                fails to open.
        """
        await self._ensure_sub_managers()

        inner_requests: list[str | Request] = []
        domain_requests: dict[str, list[str | Request]] = {}

        for request in requests:
            url = self._get_url_from_request(request)
            domain = self._extract_domain(url)

            if self._is_throttled(domain):
                domain_requests.setdefault(domain, []).append(request)
            else:
                inner_requests.append(request)

        claimed: list[str] = []
        over_limit: list[str] = []
        errors: list[Exception] = []
        for domain in domain_requests:
            try:
                if await self._claim_domain(domain):
                    claimed.append(domain)
                else:
                    over_limit.append(domain)
            except Exception as error:
                errors.append(error)

        if inner_requests:
            inner = await self._get_inner()
            await inner.add_requests(
                inner_requests,
                forefront=forefront,
                batch_size=batch_size,
                wait_time_between_batches=wait_time_between_batches,
                wait_for_all_requests_to_be_added=wait_for_all_requests_to_be_added,
                wait_for_all_requests_to_be_added_timeout=wait_for_all_requests_to_be_added_timeout,
            )

        for domain in claimed:
            try:
                await self._sub_managers[domain].add_requests(
                    domain_requests[domain],
                    forefront=forefront,
                    batch_size=batch_size,
                    wait_time_between_batches=wait_time_between_batches,
                    wait_for_all_requests_to_be_added=wait_for_all_requests_to_be_added,
                    wait_for_all_requests_to_be_added_timeout=wait_for_all_requests_to_be_added_timeout,
                )
            finally:
                self._count_domain_add(domain)

        if over_limit:
            errors.append(self._refuse_domains(over_limit))
        if errors:
            raise errors[0]

    @override
    async def fetch_next_request(self) -> Request | None:
        """Fetch the next request, respecting per-domain delays.

        Sub-managers are checked in order of longest-overdue domain first, then the inner manager. Domains in a
        cooldown are skipped, so the call returns `None` when nothing is dispatchable right now.

        Note:
            Since the manager never waits out a cooldown itself, a caller that only polls picks up a cooldown expiring
            between two polls on the next one. To resume on time, wake up at the `ready_at` from `check_readiness()`.

        Raises:
            RuntimeError: Once a request was refused over `max_throttled_domains`, if a request from `inner` has to
                move into the sub-manager of a domain beyond it, or if a sub-manager holds a request of another
                domain, such as one stored by a run with a different `throttle_by`.
        """
        if self._domain_limit_message is not None:
            raise RuntimeError(self._domain_limit_message)

        await self._ensure_sub_managers()

        for domain in self._fetchable_domains():
            request = await self._fetch_from_sub_manager(domain)
            if request is not None:
                return request

        return await self._fetch_from_inner()

    @override
    async def reclaim_request(self, request: Request, *, forefront: bool = False) -> ProcessedRequest | None:
        await self._ensure_sub_managers()
        manager = await self._fetch_owner(request)
        result = await manager.reclaim_request(request, forefront=forefront)
        self._clear_fetch_owner(request)
        return result

    @override
    async def mark_request_as_handled(self, request: Request) -> ProcessedRequest | None:
        await self._ensure_sub_managers()
        # Reached on success, when retries run out, or when the request is skipped. None of these ends in a 429, so the
        # domain isn't turning every request away.
        state = self._get_domain_state(request.url)
        if state is not None:
            state.rate_limited_since = None
        manager = await self._fetch_owner(request)
        result = await manager.mark_request_as_handled(request)
        self._clear_fetch_owner(request)
        return result

    @override
    async def get_handled_count(self) -> int:
        await self._ensure_sub_managers()
        inner = await self._get_inner()
        counts = await asyncio.gather(
            inner.get_handled_count(), *(sm.get_handled_count() for sm in self._sub_managers.values())
        )
        return sum(counts) - self._migrated_from_inner

    @override
    async def get_total_count(self) -> int:
        await self._ensure_sub_managers()
        inner = await self._get_inner()
        counts = await asyncio.gather(
            inner.get_total_count(), *(sm.get_total_count() for sm in self._sub_managers.values())
        )
        return sum(counts) - self._migrated_from_inner

    @override
    async def get_pending_count(self) -> int:
        await self._ensure_sub_managers()
        inner = await self._get_inner()
        counts = await asyncio.gather(
            inner.get_pending_count(), *(sm.get_pending_count() for sm in self._sub_managers.values())
        )
        # `inner` counts a migrated request as handled, so it is pending only in its sub-manager and needs no fix-up.
        return sum(counts)

    @override
    async def check_readiness(self) -> RequestSourceStatus:
        """Report whether anything can be dispatched now, and otherwise when it can be or why it never will.

        Requests of a domain in a cooldown count as outstanding work, so the crawl waits until the earliest cooldown
        ends. A domain is stalled once it has rate-limited every request for longer than `max_domain_stall`. It's
        reported only when nothing else is ready or waiting, such as a domain in a cooldown with requests left, or
        requests in progress or still being added.

        Raises:
            RuntimeError: Once a request was refused over `max_throttled_domains`.
        """
        if self._domain_limit_message is not None:
            raise RuntimeError(self._domain_limit_message)

        await self._ensure_sub_managers()
        inner = await self._get_inner()
        adds = self._domain_adds.total()
        skipped = {domain for domain in self._sub_managers if domain in self._exhausted_domains}
        status = await self._probe_readiness(inner, skipped=skipped)
        # A skipped sub-manager may have received a request meanwhile, so a final status probes them all.
        if skipped and status.status in {'finished', 'stalled'}:
            status = await self._probe_readiness(inner, skipped=set())
        # A request that moved out of `inner` during the check is missed if `inner` answered after the move, and its
        # sub-manager before it or, if the move opened it, not at all. The next check asks again.
        if status.status in {'finished', 'stalled'} and self._domain_adds.total() != adds:
            return WaitingStatus()
        return status

    async def _probe_readiness(self, inner: TRequestManager, *, skipped: set[str]) -> RequestSourceStatus:
        """Combine the readiness of `inner` and the sub-managers outside `skipped` into the status to report."""
        now = datetime.now(UTC)
        dispatchable: list[str] = []
        cooling: list[str] = []
        candidates: list[str] = []

        for domain, state in self._domain_states.items():
            # A domain without a sub-manager, such as one with only a crawl-delay so far, has no requests of its own.
            if domain not in self._sub_managers:
                continue
            if domain in skipped:
                continue
            # A domain that turned away every request for the whole window isn't dispatchable just because its backoff
            # lapsed between two 429s.
            if state.is_stall_candidate(now, self._max_domain_stall):
                candidates.append(domain)
            elif now >= state.throttled_until:
                dispatchable.append(domain)
            else:
                cooling.append(domain)

        probed: RequestSourceStatus = FinishedStatus()
        probes = [inner.check_readiness(), *(self._probe_domain(domain) for domain in dispatchable)]
        for readiness in await asyncio.gather(*probes):
            probed = join_request_source_statuses(probed, readiness)
        if probed.status == 'ready':
            return probed

        cooling_statuses = await asyncio.gather(*(self._probe_domain(domain) for domain in cooling))

        ready_at = min(
            (
                self._domain_states[domain].throttled_until
                for domain, readiness in zip(cooling, cooling_statuses, strict=True)
                if readiness.status != 'finished'
            ),
            default=None,
        )

        # A domain waiting out a cooldown with work left will still make progress, so the crawl isn't stuck yet.
        if ready_at is not None:
            return join_request_source_statuses(probed, WaitingStatus(ready_at=ready_at))

        candidate_statuses = await asyncio.gather(*(self._probe_domain(domain) for domain in candidates))
        stalled = [
            domain
            for domain, readiness in zip(candidates, candidate_statuses, strict=True)
            if readiness.status == 'ready'
        ]

        # A candidate's requests that are in progress or still being added in the background aren't finished yet.
        for readiness in candidate_statuses:
            if readiness.status != 'ready':
                probed = join_request_source_statuses(probed, readiness)

        if stalled:
            summary = ', '.join(
                f'"{domain}" ({(now - since).total_seconds():.0f}s)'
                for domain in stalled
                if (since := self._domain_states[domain].rate_limited_since) is not None
            )
            window = self._max_domain_stall.total_seconds()
            stall = StalledStatus(
                f'{summary} rate-limited every request for longer than `max_domain_stall` ({window:.0f}s). Waiting '
                "longer will not help - lower the crawler's concurrency, or drop these domains. Their requests are "
                'still queued, so re-running with `purge_on_start` disabled will resume them if the rate limit lifts.'
            )
            # Requests still in progress or being added elsewhere may yet bring work, so they outrank the stall.
            return join_request_source_statuses(probed, stall)

        return probed

    @override
    def record_pacing_signal(self, signal: PacingSignal) -> bool:
        """Record a pacing signal for the domain of its URL, or for every domain.

        A `RateLimitedSignal` backs the domain off for the signal's `wait` if it's positive, and exponentially from
        `base_delay` otherwise. Only the first refusal of a burst advances the backoff. A `MinIntervalSignal` becomes
        the domain's crawl-delay, unless the domain already has a longer one or `min_crawl_delay` is longer. So the
        strictest robots.txt among the origins a domain covers sets the pace, and a robots.txt re-fetch can't speed up
        the dispatch cadence. A `MinIntervalEverywhereSignal` raises `min_crawl_delay`. A crawl-delay or
        `min_crawl_delay` raised after a dispatch holds the domain from that dispatch.

        Returns:
            `True` if the URL's domain is throttled, so the manager paces it by the signal. `False` if the domain isn't
                throttled or the signal's `reason` isn't one this manager handles, in which case the call is a no-op.
                Under `domains='all'`, a crawl-delay counts for any domain, and a 429 for a domain the manager already
                tracks. A `MinIntervalEverywhereSignal` is refused only by a manager that throttles no domain.

        Raises:
            ValueError: If the signal's `scope` is wider than `throttle_by`, or one this manager doesn't know, or if a
                `MinIntervalEverywhereSignal` arrives while only listed domains are throttled.
        """
        if signal.reason == 'rate_limited':
            self._check_scope(signal.scope, signal.url)
            return self._record_rate_limit(signal.url, signal.wait)

        if signal.reason == 'min_interval':
            self._check_scope(signal.scope, signal.url)
            return self._record_declared_interval(signal.url, signal.interval)

        if signal.reason == 'min_interval_everywhere':
            return self._record_everywhere_floor(signal.interval, signal.scope)

        return False

    def _check_scope(self, scope: PacingScope | None, url: str | None) -> None:
        """Raise unless a signal scoped to `scope` can be honored as declared or wider."""
        # No scope means the reporter can't tell how far the signal reaches, so `throttle_by` is as good as any.
        if scope is None or scope == self._throttle_by:
            return

        if scope == 'hostname' and self._throttle_by == 'registrable_domain':
            state = self._get_domain_state(url) if url is not None else None
            # A host without a registrable domain is paced on its own, so the signal isn't widened.
            if state is not None and public_suffix_list.get_registrable_domain(state.domain) is not None:
                self._logger_once.log(
                    'Applying a pacing signal scoped to "hostname" to the whole registrable domain "%s", as '
                    '`throttle_by` groups requests that way. Sibling subdomains are paced with it.',
                    state.domain,
                    key=state.domain,
                    level=DEBUG,
                )
            return

        if scope == 'registrable_domain':
            hint = "Set `throttle_by='registrable_domain'` to group requests that way."
        else:
            hint = f'Pace by "{scope}" with a request manager that groups requests by it.'

        raise ValueError(
            f'Cannot honor a pacing signal scoped to "{scope}": this manager paces by "{self._throttle_by}", so it '
            f'would leave part of what the signal covers unpaced. {hint}'
        )

    def _record_everywhere_floor(self, interval: timedelta, scope: PacingScope) -> bool:
        """Raise `min_crawl_delay` to `interval`, if this manager throttles every domain."""
        # Refused before the scope check, so a caller can pace a manager that throttles nothing from the outside.
        if not (self._listed_domains or self._throttles_every_domain):
            return False

        self._check_scope(scope, None)

        if not self._throttles_every_domain:
            raise ValueError(
                'Cannot honor a minimum interval for every domain: this manager throttles only the `domains` it was '
                "given, so the others would go unpaced. Set `domains='all'`, or set `min_crawl_delay` on this manager "
                'instead.'
            )

        if interval > self._min_crawl_delay:
            self._min_crawl_delay = interval
            now = datetime.now(UTC)
            for state in self._domain_states.values():
                state.extend_crawl_delay(now, self._min_crawl_delay)
            logger.debug('Set crawl-delay floor for every domain to %.1fs', interval.total_seconds())

        return True

    def _record_rate_limit(self, url: str, wait: timedelta | None) -> bool:
        """Put the URL's domain into a backoff after a refusal, doubling from `base_delay` while it keeps refusing.

        Every call, including one inside a burst, also starts or extends the domain's stall clock.
        """
        state = self._get_domain_state(url)
        if state is None:
            return False

        now = datetime.now(UTC)

        state.last_rate_limited_at = now
        if state.rate_limited_since is None:
            state.rate_limited_since = now

        # Requests in flight when the limit was hit all come back 429. That is one rate-limit event, so only the first
        # advances the exponent. Checking `crawl_delay_until` too would swallow every 429, as it is armed on every
        # dispatch.
        if now < state.backoff_until:
            return True

        # The domain has been quiet for a full extra window, so this 429 opens a new run instead of continuing the old.
        if now >= state.backoff_decays_at:
            state.consecutive_429_count = 0

        state.consecutive_429_count += 1

        # A non-positive wait is no delay at all, so fall back to the backoff and let it engage.
        if wait is not None and wait > timedelta(0):
            delay = wait
            source = 'requested wait'
        else:
            delay = self._base_delay * 2 ** min(state.consecutive_429_count - 1, _MAX_BACKOFF_EXPONENT)
            source = 'exponential backoff'

        if delay > self._max_delay:
            logger.warning(
                (
                    'Capping %s delay of %.1fs for domain "%s" to max_delay (%.1fs); the domain may '
                    'continue to rate-limit. Consider increasing max_delay if this recurs.'
                ),
                source,
                delay.total_seconds(),
                state.domain,
                self._max_delay.total_seconds(),
            )
            delay = self._max_delay

        state.apply_backoff(now, delay)

        logger.info(
            'Rate limit (429) detected for domain "%s" (consecutive: %s, delay: %.1fs)',
            state.domain,
            state.consecutive_429_count,
            delay.total_seconds(),
        )
        return True

    def _record_declared_interval(self, url: str, interval: timedelta) -> bool:
        """Record a declared minimum interval as the crawl-delay of the URL's domain, unless it has a longer one."""
        state = self._get_domain_state(url)
        if state is None:
            domain = self._extract_domain(url)
            if not (domain and self._throttles_every_domain):
                return False
            # The crawler reads robots.txt of the start requests before adding them, so their crawl-delay comes first.
            state = self._domain_states[domain] = _DomainState(domain=domain)

        if state.crawl_delay is None or interval > state.crawl_delay:
            state.crawl_delay = interval
            state.extend_crawl_delay(datetime.now(UTC), self._min_crawl_delay)
            logger.debug('Set crawl-delay for domain "%s" to %.1fs', state.domain, interval.total_seconds())

        return True

    @staticmethod
    def _normalize_domain(hostname: str) -> str:
        """Reduce a parsed hostname to the form domain keys are stored in: lowercase, without the root dot."""
        return hostname.lower().removesuffix('.')

    def _group_hostname(self, hostname: str) -> str:
        """Return the key that requests to a normalized hostname are grouped under."""
        if self._throttle_by == 'hostname':
            return hostname
        # IP addresses and single-label hosts such as `localhost` have no registrable domain to group by.
        return public_suffix_list.get_registrable_domain(hostname) or hostname

    def _parse_configured_domain(self, domain: str) -> str:
        """Turn one `domains` entry, a bare hostname or a URL, into the key its requests are looked up under."""
        if '://' in domain:
            url_text = domain
        else:
            # A bare hostname reaches the parser's IDNA handling only through a synthetic URL, and a bare IPv6
            # literal has to be bracketed there, or the parser reads its last group as a port.
            try:
                ipaddress.IPv6Address(domain)
            except ValueError:
                url_text = f'https://{domain}'
            else:
                url_text = f'https://[{domain}]'

        # TODO: Drop `IndexError` once yarl raises `ValueError` for malformed authorities such as `http://[]@`.
        # https://github.com/aio-libs/yarl/issues/1822
        try:
            host = URL(url_text).host
        except (ValueError, IndexError):
            host = None

        key = self._normalize_domain(host) if host else ''

        # A wildcard passes through the parser untouched, so it would become a key no crawled hostname can match.
        if not key or '*' in key:
            raise ValueError(
                f'"{domain}" is not a valid hostname. The `domains` option takes bare hostnames such as '
                '"example.com", or any URL on the domain.'
            )

        return self._group_hostname(key)

    def _extract_domain(self, url: str) -> str:
        """Extract the domain key from a URL."""
        hostname = self._normalize_domain(URL(url).host or '')
        return self._group_hostname(hostname)

    @staticmethod
    def _get_url_from_request(request: str | Request) -> str:
        """Extract URL string from a request that may be a string or Request object."""
        return request if isinstance(request, str) else request.url

    def _get_domain_state(self, url: str) -> _DomainState | None:
        """Look up the per-domain state for the given URL, if its domain has one."""
        domain = self._extract_domain(url)
        return self._domain_states.get(domain) if domain else None

    async def _open_sub_manager(self, domain: str) -> TRequestManager:
        """Open the sub-manager for a single domain using the configured `request_manager_opener`."""
        # Encoded as Crawlee JS does with `encodeURIComponent`, which keeps every character `validate_id` allows in an
        # ID. The `-` in the ID is encoded too, so an ID and a domain that contain `-` can't produce the alias of
        # another pair. The domain goes in its punycode form, and with `*` encoded as well, so the alias stays a valid
        # file name.
        encoded_id = self._id.replace('-', '%2D')
        ascii_domain = URL.build(host=domain).raw_host or domain
        encoded_domain = quote(ascii_domain, safe="!'()")
        alias = f'throttled-{encoded_id}-{encoded_domain}'
        if len(alias) > _MAX_ALIAS_LENGTH:
            # The hash of the whole alias keeps apart two shortened aliases with a common start.
            digest = compute_short_hash(alias.encode(), length=16)
            alias = f'{alias[: _MAX_ALIAS_LENGTH - len(digest) - 1]}-{digest}'
        return await self._request_manager_opener(
            alias=alias,
            storage_backend=self._service_locator.get_storage_backend(),
            configuration=self._service_locator.get_configuration(),
        )

    async def _register_sub_manager(self, domain: str, sub_manager: TRequestManager) -> None:
        """Make an opened sub-manager fetchable and pass it the kept processing-time hint."""
        # Set before the hint is applied, so a hint that arrives meanwhile reaches it directly.
        self._sub_managers[domain] = sub_manager
        if self._expected_request_processing_time is not None:
            await sub_manager.set_expected_request_processing_time(self._expected_request_processing_time)

    async def _open_state_store(self) -> KeyValueStore:
        """Open the default key-value store, which keeps what a restart needs besides the requests."""
        from crawlee.storages import KeyValueStore  # noqa: PLC0415 avoid circular import

        return await KeyValueStore.open(
            storage_backend=self._service_locator.get_storage_backend(),
            configuration=self._service_locator.get_configuration(),
        )

    async def _ensure_sub_managers(self) -> None:
        """Open a sub-manager for every throttled domain, once; a retry opens only what is still missing.

        Under `domains='all'`, the throttled domains are the ones a previous run persisted under `persist_state_key`.
        """
        if self._sub_managers_ready:
            return

        async with self._sub_managers_lock:
            if self._sub_managers_ready:
                return

            store = await self._open_state_store()
            if self._throttles_every_domain and self._domain_list_store is None:
                persisted = await store.get_value(self._persist_state_key, [])
                self._discovered_domains.update(dict.fromkeys(persisted))
                self._domain_list_store = store

            if self._migration_state is None and await store.record_exists(self._migration_state_key):
                await self._open_migration_state()

            for domain in self._discovered_domains:
                self._domain_states.setdefault(domain, _DomainState(domain=domain))

            async def reopen(domain: str) -> None:
                await self._register_sub_manager(domain, await self._open_sub_manager(domain))

            # All attempts must settle before the lock is released: openers left running would write into
            # `_sub_managers` after a retry has already replaced that domain's manager.
            throttled = [*self._listed_domains, *self._discovered_domains]
            missing = [domain for domain in throttled if domain not in self._sub_managers]
            results = await asyncio.gather(*(reopen(domain) for domain in missing), return_exceptions=True)
            for result in results:
                if isinstance(result, BaseException):
                    raise result

            self._sub_managers_ready = True

    def _is_throttled(self, domain: str) -> bool:
        """Check whether requests of the domain belong in a sub-manager rather than in `inner`."""
        return domain in self._sub_managers or (bool(domain) and self._throttles_every_domain)

    async def _claim_domain(self, domain: str) -> bool:
        """Make sure a throttled domain has a sub-manager, opening one for a domain new to `domains='all'`.

        Returns:
            `False` if the domain is new and `max_throttled_domains` domains are already throttled.
        """
        if domain in self._sub_managers:
            return True

        async with self._sub_managers_lock:
            if domain in self._sub_managers:
                return True

            if len(self._discovered_domains) >= self._max_throttled_domains:
                return False

            if self._domain_list_store is None:
                raise RuntimeError('The domain list store must be opened by `_ensure_sub_managers` first.')

            sub_manager = await self._open_sub_manager(domain)

            from crawlee.storages import direct_storage_access  # noqa: PLC0415 avoid circular import

            # Persisted after the open, so a domain whose store can't be opened never reaches the list a restart
            # reopens, and before the registration, so no request lands in a store the list doesn't name. It's saved
            # right away, not with the storage writes of the request that found the domain, since requests can land in
            # the store before that request finishes.
            with direct_storage_access():
                await self._domain_list_store.set_value(self._persist_state_key, [*self._discovered_domains, domain])
            self._discovered_domains[domain] = None

            # Created before the registration, so the sub-manager is fetched from at once, even if the processing-time
            # hint then fails. A state alone is skipped.
            self._domain_states.setdefault(domain, _DomainState(domain=domain))
            await self._register_sub_manager(domain, sub_manager)
            return True

    async def _get_sub_manager(self, domain: str) -> TRequestManager:
        """Return the sub-manager of a throttled domain, opening one for a domain new to `domains='all'`.

        Raises:
            RuntimeError: If the domain is new and `max_throttled_domains` domains are already throttled.
        """
        if not await self._claim_domain(domain):
            raise self._refuse_domains([domain])
        return self._sub_managers[domain]

    def _refuse_domains(self, domains: Sequence[str]) -> RuntimeError:
        """Build the error for domains beyond `max_throttled_domains`, keeping the first one for fetches and checks."""
        named = ', '.join(f'"{domain}"' for domain in domains[:_MAX_NAMED_DOMAINS])
        if len(domains) > _MAX_NAMED_DOMAINS:
            named += f' and {len(domains) - _MAX_NAMED_DOMAINS} more'
        message = (
            f'Cannot throttle {named}: {self._max_throttled_domains} domains are already throttled '
            '(`max_throttled_domains`). Each of them holds a sub-manager of its own, so a crawl that keeps finding new '
            'domains would fill the storage with them. Narrow the crawl down, pace it with '
            "`ConcurrencySettings.max_tasks_per_minute` instead, or raise `max_throttled_domains`. With a crawler's "
            '`same_domain_delay`, pass a `ThrottlingRequestManager` of your own to raise it.'
        )
        if self._domain_limit_message is None:
            self._domain_limit_message = message
        return RuntimeError(message)

    async def _get_inner(self) -> TRequestManager:
        """Return `inner`, opening the default one through `request_manager_opener` on first use."""
        if self._inner is not None:
            return self._inner

        async with self._inner_lock:
            inner = self._inner
            if inner is None:
                inner = await self._request_manager_opener(
                    storage_backend=self._service_locator.get_storage_backend(),
                    configuration=self._service_locator.get_configuration(),
                )
                # Set before the hint is applied, so a hint that arrives meanwhile reaches it directly.
                self._inner = inner
                if self._expected_request_processing_time is not None:
                    await inner.set_expected_request_processing_time(self._expected_request_processing_time)

        return inner

    def _opened_managers(self) -> list[TRequestManager]:
        """Return the opened sub-managers and `inner`, without opening the default `inner` just for this."""
        managers = list(self._sub_managers.values())
        if self._inner is not None:
            managers.append(self._inner)
        return managers

    async def _fetch_from_sub_manager(self, domain: str) -> Request | None:
        """Fetch the next request from the domain's sub-manager, unless the domain is in a cooldown."""
        state = self._domain_states[domain]
        # Another call may have armed the domain while an earlier fetch of this call was suspended.
        if datetime.now(UTC) < state.throttled_until:
            return None
        # Armed before the fetch suspends, so a concurrent call can't dispatch to the domain in the same window.
        previous_crawl_delay_until = state.crawl_delay_until
        state.apply_crawl_delay(datetime.now(UTC), self._min_crawl_delay)
        armed_crawl_delay_until = state.crawl_delay_until
        request: Request | None = None
        try:
            request = await self._sub_managers[domain].fetch_next_request()
        finally:
            # Nothing was dispatched, so the domain keeps its turn, unless another call has armed it since. A
            # crawl-delay raised during the fetch still holds from the last dispatch.
            if request is None and state.crawl_delay_until == armed_crawl_delay_until:
                state.crawl_delay_until = previous_crawl_delay_until
                state.extend_crawl_delay(datetime.now(UTC), self._min_crawl_delay)
        if request is None:
            return None

        # Completions are routed by the request's domain, so a request in the store of another domain could never be
        # marked as handled.
        request_domain = self._extract_domain(request.url)
        if request_domain != domain:
            await self._sub_managers[domain].reclaim_request(request, forefront=True)
            raise RuntimeError(
                f'Request {request.url} is stored under "{domain}", but `throttle_by={self._throttle_by!r}` '
                f'groups it under "{request_domain}". Its store was most likely filled by a run with a '
                'different `throttle_by`. Keep `throttle_by` the same between runs that resume stored '
                'requests, or start with `purge_on_start=True`.'
            )
        # The window runs from the dispatch, so a slow fetch doesn't shorten it. A fetch slower than the crawl-delay
        # outlives the arm, so a concurrent call may have dispatched to the domain meanwhile.
        self._mark_domain_dispatched(domain)
        return request

    async def _fetch_from_inner(self) -> Request | None:
        """Fetch the next request from `inner`, moving requests into their domain's sub-manager where needed.

        A request moves if its domain is in a cooldown. Under `domains='all'`, every request with a hostname moves, so
        its sub-manager deduplicates it against the requests added through the manager.
        """
        inner = await self._get_inner()
        for _ in range(_MAX_INNER_MIGRATIONS):
            request = await inner.fetch_next_request()
            if request is None:
                return None

            domain = self._extract_domain(request.url)
            state = self._domain_states.get(domain)
            is_cooling = state is not None and datetime.now(UTC) < state.throttled_until
            always_moves = bool(domain) and self._throttles_every_domain
            if not is_cooling and not always_moves:
                self._in_flight_from_inner.add((request.unique_key, request.url))
                self._mark_domain_dispatched(domain)
                return request

            await self._migrate_to_sub_manager(request, inner)
            # `None` if the domain is in a cooldown, or if its sub-manager has nothing to hand out, such as when it has
            # already handled the moved request.
            request = await self._fetch_from_sub_manager(domain)
            if request is not None:
                return request

        return None

    async def _migrate_to_sub_manager(self, request: Request, inner: TRequestManager) -> None:
        """Move a request fetched from `inner` into its domain's sub-manager."""
        domain = self._extract_domain(request.url)
        try:
            # Opened before the move, so that no other storage call comes between the mark and the count.
            if self._migration_state is None:
                await self._open_migration_state()
            # Under `domains='all'`, the domain may have no sub-manager yet.
            sub_manager = await self._get_sub_manager(domain)
            try:
                # A copy, because some storage backends keep the added object and `inner` marks this one handled below.
                processed = await sub_manager.add_request(request.model_copy(deep=True))
            finally:
                # Before the mark, so a readiness check that finds the request gone from `inner` sees the add.
                self._count_domain_add(domain)
            # A storage that refuses the request returns `None` instead of raising.
            if processed is None:
                raise RuntimeError(f'The storage refused to move request {request.url} into its domain queue.')  # noqa: TRY301
            await inner.mark_request_as_handled(request)
        # Includes cancellation, which would otherwise leave the request in progress in `inner`. The sub-manager may
        # already hold the request, and deduplicates it if it moves again. With listed domains, `inner` can dispatch it
        # too, so it may be crawled twice.
        except BaseException:
            await inner.reclaim_request(request, forefront=True)
            raise
        self._set_migrated_count(self._migrated_from_inner + 1)

    async def _open_migration_state(self) -> None:
        """Start auto-saving the migration count, from the value that a previous run left, if any."""
        store = await self._open_state_store()
        state = cast('MutableMapping[str, int]', await store.get_auto_saved_value(self._migration_state_key))
        inner = await self._get_inner()
        # `inner` holds each moved request as handled. If it has handled fewer, it was purged since, or the previous run
        # wrapped another one.
        count = min(state.get(_MIGRATED_COUNT_FIELD, 0), await inner.get_handled_count())
        # A concurrent move may have opened it meanwhile.
        if self._migration_state is None:
            self._migration_state = state
            self._set_migrated_count(count)

    def _set_migrated_count(self, count: int) -> None:
        self._migrated_from_inner = count
        if self._migration_state is not None:
            self._migration_state[_MIGRATED_COUNT_FIELD] = count

    async def _reset_migrated_count(self) -> None:
        """Set the migration count to zero and delete its record right away, since a killed process saves nothing."""
        self._migrated_from_inner = 0
        if self._migration_state is not None:
            store = await self._open_state_store()
            await store.delete_value(self._migration_state_key)

    def _count_domain_add(self, domain: str) -> None:
        """Count an add to the domain's sub-manager and stop skipping the domain.

        A storage transaction that defers RQ adds, such as that of an `AdaptivePlaywrightCrawler` run, only records the
        requests. They reach the sub-manager when the transaction that holds them commits, which counts the add again.
        """
        from crawlee.storages._transaction import active_storage_transaction  # noqa: PLC0415 avoid circular import

        self._domain_adds[domain] += 1
        self._exhausted_domains.pop(domain, None)

        transaction = active_storage_transaction()
        if transaction is not None and transaction.defer_request_queue_adds:
            transaction.after_commit(partial(self._count_domain_add, domain))

    def _fetchable_domains(self) -> list[str]:
        """Return the domains with a sub-manager that are neither exhausted nor in a cooldown, longest-overdue first."""
        now = datetime.now(UTC)
        available = [
            domain
            for domain, state in self._domain_states.items()
            if domain in self._sub_managers and domain not in self._exhausted_domains and now >= state.throttled_until
        ]
        available.sort(key=lambda domain: self._domain_states[domain].throttled_until)
        return available

    async def _probe_domain(self, domain: str) -> RequestSourceStatus:
        """Check the domain's sub-manager, marking the domain exhausted on `finished` unless an add ended meanwhile."""
        adds = self._domain_adds[domain]
        status = await self._sub_managers[domain].check_readiness()
        # Applied as soon as this sub-manager answers, so an add during the rest of the pass unmarks the domain.
        if status.status != 'finished':
            self._exhausted_domains.pop(domain, None)
        elif self._domain_adds[domain] == adds:
            self._exhausted_domains[domain] = True
        else:
            # The answer may predate the add, so the next check asks again.
            self._exhausted_domains.pop(domain, None)
            return WaitingStatus()
        return status

    def _mark_domain_dispatched(self, domain: str) -> None:
        """Record a dispatch to the domain and arm its crawl-delay or `min_crawl_delay`, whichever is longer."""
        state = self._domain_states.get(domain)
        if state is not None:
            now = datetime.now(UTC)
            state.last_dispatched_at = now
            state.apply_crawl_delay(now, self._min_crawl_delay)

    async def _fetch_owner(self, request: Request) -> TRequestManager:
        """Return the manager the request must be given back to, leaving its in-flight record in place.

        `_clear_fetch_owner` drops the record only once the completion is accepted, so a retry resolves the same way.
        """
        sub_manager = self._sub_managers.get(self._extract_domain(request.url))
        if sub_manager is None or (request.unique_key, request.url) in self._in_flight_from_inner:
            return await self._get_inner()
        return sub_manager

    def _clear_fetch_owner(self, request: Request) -> None:
        """Drop the in-flight record of a request whose completion was accepted."""
        self._in_flight_from_inner.discard((request.unique_key, request.url))


@docs_group('Functions')
class OpenRequestManagerFunction(Protocol[TRequestManager_co]):
    """Callable that opens a `RequestManager` instance.

    Matches the keyword-only signature shared by storage `open` classmethods such as `RequestQueue.open`.
    `ThrottlingRequestManager` invokes the opener at sub-manager creation time, so every sub-manager shares the same
    backing type as `inner`. Without an `alias`, it opens the default `inner`.
    """

    async def __call__(
        self,
        *,
        alias: str | None = ...,
        storage_backend: StorageBackend | None = ...,
        configuration: Configuration | None = ...,
    ) -> TRequestManager_co:
        """Open a request manager.

        Args:
            alias: The alias of the request manager to open. Without it, the default one is opened.
            storage_backend: The storage backend to open the request manager in.
            configuration: The configuration to open the request manager with.
        """


@dataclass
class _DomainState:
    """Tracks delay state for a single domain."""

    domain: str
    """The domain being tracked."""

    backoff_until: datetime = _NEVER_THROTTLED
    """Earliest time the next request is allowed by the 429 backoff. Kept apart from `crawl_delay_until`, which is
    armed on every dispatch and would otherwise pass for an active backoff.
    """

    crawl_delay_until: datetime = _NEVER_THROTTLED
    """Earliest time the next request is allowed by the domain's crawl-delay."""

    backoff_decays_at: datetime = _NEVER_THROTTLED
    """Time after which an incoming 429 is treated as a fresh burst rather than a continuation of the current one."""

    backoff_delay: timedelta = timedelta(0)
    """Delay of the most recent 429 backoff, which is also the quiet period that ends its run."""

    consecutive_429_count: int = 0
    """Number of consecutive 429 responses (for exponential backoff)."""

    crawl_delay: timedelta | None = None
    """Minimum interval between requests the domain declared, such as a robots.txt crawl-delay."""

    last_dispatched_at: datetime | None = None
    """Time of the most recent request dispatched to the domain, from which a raised crawl-delay is held."""

    rate_limited_since: datetime | None = None
    """Time of the first 429 since the domain last completed a request."""

    last_rate_limited_at: datetime | None = None
    """Time of the most recent 429 from the domain."""

    @property
    def throttled_until(self) -> datetime:
        """Earliest time the next request to this domain is allowed by either of its two independent clocks."""
        return max(self.backoff_until, self.crawl_delay_until)

    def apply_backoff(self, now: datetime, delay: timedelta) -> None:
        """Block the domain for `delay`.

        If no 429 arrives for another `delay` after the domain becomes dispatchable again, the exponent resets.
        """
        self.backoff_until = now + delay
        self.backoff_delay = delay
        # The quiet period runs from the moment the domain becomes dispatchable again, not from `backoff_until`. A
        # crawl-delay longer than `delay` sets the retry cadence, and measuring from `backoff_until` would expire the
        # window before the domain is even retried, making every 429 look like a fresh burst.
        self.backoff_decays_at = self.throttled_until + delay

    def is_stall_candidate(self, now: datetime, window: timedelta) -> bool:
        """Check whether the domain still rate-limits us and has rate-limited every request for longer than `window`."""
        since = self.rate_limited_since
        last = self.last_rate_limited_at
        return since is not None and last is not None and now - last <= window and now - since > window

    def apply_crawl_delay(self, now: datetime, min_crawl_delay: timedelta) -> None:
        """Block the domain for its crawl-delay or `min_crawl_delay`, whichever is longer."""
        delay = max(self.crawl_delay or timedelta(0), min_crawl_delay)
        if delay > timedelta(0):
            self.crawl_delay_until = now + delay

    def extend_crawl_delay(self, now: datetime, min_crawl_delay: timedelta) -> None:
        """Block the domain for its crawl-delay or `min_crawl_delay` from the last dispatch, if that ends later.

        A 429 run that hasn't decayed yet then lasts for another backoff delay after that hold ends.
        """
        delay = max(self.crawl_delay or timedelta(0), min_crawl_delay)
        if self.last_dispatched_at is not None and delay > timedelta(0):
            held_until = self.last_dispatched_at + delay
            self.crawl_delay_until = max(self.crawl_delay_until, held_until)
            if now < self.backoff_decays_at:
                self.backoff_decays_at = max(self.backoff_decays_at, held_until + self.backoff_delay)

    def reset_throttling(self) -> None:
        """Clear the transient throttle state."""
        self.consecutive_429_count = 0
        self.backoff_until = _NEVER_THROTTLED
        self.crawl_delay_until = _NEVER_THROTTLED
        self.last_dispatched_at = None
        self.backoff_decays_at = _NEVER_THROTTLED
        self.backoff_delay = timedelta(0)
        self.rate_limited_since = None
        self.last_rate_limited_at = None
