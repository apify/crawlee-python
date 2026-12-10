# Inspiration: https://github.com/apify/crawlee/blob/v3.9.2/packages/core/src/crawlers/statistics.ts
from __future__ import annotations

import asyncio
import math
import time
from datetime import UTC, datetime, timedelta
from logging import Logger, getLogger
from typing import TYPE_CHECKING, Generic, Literal, Self

from typing_extensions import TypeVar

from crawlee._utils.context import ensure_context
from crawlee._utils.docs import docs_group
from crawlee._utils.ids import validate_id
from crawlee._utils.recoverable_state import RecoverableState
from crawlee._utils.recurring_task import RecurringTask
from crawlee.statistics import FinalStatistics, StatisticsState
from crawlee.statistics._error_tracker import ErrorTracker

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine
    from types import TracebackType

    from crawlee.storages import KeyValueStore

TStatisticsState = TypeVar('TStatisticsState', bound=StatisticsState, default=StatisticsState)
logger = getLogger(__name__)


class RequestProcessingRecord:
    """Tracks information about the processing of a request."""

    def __init__(self) -> None:
        self._last_run_at_ns: int | None = None
        self.duration: timedelta | None = None
        self.counted_retries = 0
        """The bucket of the retry histogram that holds the request, 0 if none does."""

    def run(self) -> None:
        """Mark the job as started."""
        self._last_run_at_ns = time.perf_counter_ns()

    def finish(self) -> timedelta:
        """Mark the job as finished."""
        if self._last_run_at_ns is None:
            raise RuntimeError('Invalid state')

        self.duration = timedelta(microseconds=math.ceil((time.perf_counter_ns() - self._last_run_at_ns) / 1000))
        return self.duration


@docs_group('Statistics')
class Statistics(Generic[TStatisticsState]):
    """A class for collecting, tracking, and logging runtime statistics for requests.

    It is designed to record information such as request durations, retries, successes, and failures, enabling
    analysis of crawler performance. The collected statistics are persisted to a `KeyValueStore`, ensuring they
    remain available across crawler migrations, abortions, and restarts. This persistence allows for tracking
    and evaluation of crawler behavior over its lifecycle.
    """

    __next_id = 0

    def __init__(
        self,
        *,
        persistence_enabled: bool = True,
        persist_state_kvs_name: str | None = None,
        persist_state_key: str | None = None,
        persist_state_kvs_factory: Callable[[], Coroutine[None, None, KeyValueStore]] | None = None,
        log_message: str = 'Statistics',
        periodic_message_logger: Logger | None = None,
        log_interval: timedelta = timedelta(minutes=1),
        state_model: type[TStatisticsState],
        statistics_log_format: Literal['table', 'inline'] = 'table',
        save_error_snapshots: bool = False,
        id: str | None = None,
    ) -> None:
        if id is not None:
            validate_id(id, type(self).__name__)
        self._id = str(Statistics.__next_id) if id is None else id

        self.error_tracker = ErrorTracker(
            save_error_snapshots=save_error_snapshots,
            snapshot_kvs_name=persist_state_kvs_name,
        )
        self.error_tracker_retry = ErrorTracker(
            save_error_snapshots=save_error_snapshots,
            snapshot_kvs_name=persist_state_kvs_name,
        )

        self._requests_in_progress = dict[str, RequestProcessingRecord]()

        self._state = RecoverableState(
            default_state=state_model(stats_id=self._id),
            persist_state_key=persist_state_key or f'CRAWLEE_CRAWLER_STATISTICS_{self._id}',
            persistence_enabled=persistence_enabled,
            persist_state_kvs_name=persist_state_kvs_name,
            persist_state_kvs_factory=persist_state_kvs_factory,
            logger=logger,
        )

        # A generated ID is counted only after the calls that can raise, so a failed construction doesn't skip one.
        if id is None:
            Statistics.__next_id += 1

        self._log_message = log_message
        self._statistics_log_format = statistics_log_format
        self._periodic_message_logger = periodic_message_logger or logger
        self._periodic_logger = RecurringTask(self._log, log_interval)

        # Flag to indicate the context state.
        self._active = False

    @staticmethod
    def with_default_state(
        *,
        persistence_enabled: bool = True,
        persist_state_kvs_name: str | None = None,
        persist_state_key: str | None = None,
        persist_state_kvs_factory: Callable[[], Coroutine[None, None, KeyValueStore]] | None = None,
        log_message: str = 'Statistics',
        periodic_message_logger: Logger | None = None,
        log_interval: timedelta = timedelta(minutes=1),
        statistics_log_format: Literal['table', 'inline'] = 'table',
        save_error_snapshots: bool = False,
        id: str | None = None,
    ) -> Statistics[StatisticsState]:
        """Initialize a new instance with default state model `StatisticsState`."""
        return Statistics[StatisticsState](
            persistence_enabled=persistence_enabled,
            persist_state_kvs_name=persist_state_kvs_name,
            persist_state_key=persist_state_key,
            persist_state_kvs_factory=persist_state_kvs_factory,
            log_message=log_message,
            periodic_message_logger=periodic_message_logger,
            log_interval=log_interval,
            state_model=StatisticsState,
            statistics_log_format=statistics_log_format,
            save_error_snapshots=save_error_snapshots,
            id=id,
        )

    @property
    def active(self) -> bool:
        """Indicate whether the context is active."""
        return self._active

    async def __aenter__(self) -> Self:
        """Subscribe to events and start collecting statistics.

        Raises:
            RuntimeError: If the context manager is already active.
        """
        if self._active:
            raise RuntimeError(f'The {self.__class__.__name__} is already active.')

        self._active = True

        try:
            await self._state.initialize()

            # The timestamps belong to the previous run, restored or kept in memory. Fold that run into the accumulated
            # runtime and clear them, so that the downtime since then (e.g. a migration or resurrection) doesn't count
            # towards the runtime, and a clock that is behind the previous host's doesn't make `crawler_runtime` treat
            # the new run as already checkpointed.
            self.state.accumulated_runtime = self.state.crawler_runtime
            self.state.crawler_last_started_at = None
            self.state.crawler_finished_at = None
            self.state.stats_persisted_at = None

            # Start periodic logging and let it print the restored state before the new run starts being measured.
            self._periodic_logger.start()
            await asyncio.sleep(0.01)
        except BaseException:
            await self._stop_capturing()
            raise

        self.state.crawler_last_started_at = datetime.now(UTC)
        self.state.crawler_started_at = self.state.crawler_started_at or self.state.crawler_last_started_at
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        """Stop collecting statistics.

        Raises:
            RuntimeError: If the context manager is not active.
        """
        if not self._active:
            raise RuntimeError(f'The {self.__class__.__name__} is not active.')

        # Before the first await, so that a cancelled exit doesn't count the time until the next run as runtime.
        self.state.crawler_finished_at = datetime.now(UTC)

        await self._stop_capturing()

    @property
    def state(self) -> TStatisticsState:
        return self._state.current_value

    @property
    def state_model(self) -> type[TStatisticsState]:
        """The model class of the statistics state."""
        return self._state._state_type  # noqa: SLF001

    @ensure_context
    def register_status_code(self, code: int) -> None:
        """Increment the number of times a status code has been received."""
        state = self._state.current_value
        state.requests_with_status_code.setdefault(str(code), 0)
        state.requests_with_status_code[str(code)] += 1

    @ensure_context
    def record_request_processing_start(self, request_id_or_key: str) -> None:
        """Mark a request as started."""
        record = self._requests_in_progress.get(request_id_or_key, RequestProcessingRecord())
        record.run()
        self._requests_in_progress[request_id_or_key] = record

    @ensure_context
    def record_request_processing_success(self, request_id_or_key: str, *, retry_count: int) -> None:
        """Mark a request as succeeded after `retry_count` retries."""
        record = self._requests_in_progress.get(request_id_or_key)
        if record is None:
            return

        state = self._state.current_value
        duration = record.finish()

        self._save_retry_count_for_request(record, retry_count)
        state.requests_succeeded += 1
        state.request_total_succeeded_duration += duration
        state.request_min_duration = min(
            state.request_min_duration if state.request_min_duration is not None else timedelta.max, duration
        )
        state.request_max_duration = max(
            state.request_max_duration if state.request_max_duration is not None else timedelta(), duration
        )

        del self._requests_in_progress[request_id_or_key]

    @ensure_context
    def record_request_processing_failure(self, request_id_or_key: str, *, retry_count: int) -> None:
        """Mark a request as failed after `retry_count` retries."""
        record = self._requests_in_progress.get(request_id_or_key)
        if record is None:
            return

        state = self._state.current_value

        self._save_retry_count_for_request(record, retry_count)
        state.request_total_failed_duration += record.finish()
        state.requests_failed += 1

        del self._requests_in_progress[request_id_or_key]

    @ensure_context
    def discard_request_record(self, request_id_or_key: str) -> None:
        """Forget a started request without counting it as succeeded or failed, such as one that is skipped."""
        record = self._requests_in_progress.pop(request_id_or_key, None)
        if record is not None:
            self._count_retries(record, 0)

    @ensure_context
    def register_retry(self, request_id_or_key: str, *, retry_count: int) -> None:
        """Count a retry of a started request when it happens, `retry_count` including this retry.

        The request moves to its new bucket of `request_retry_histogram`, so the histogram also counts the requests
        that haven't finished yet.
        """
        record = self._requests_in_progress.get(request_id_or_key)
        if record is None:
            return

        self._claim_restored_retries(record, retry_count - 1)
        self._count_retries(record, retry_count)

    def calculate(self) -> FinalStatistics:
        """Calculate the current statistics."""
        state = self._state.current_value
        serialized_state = state.model_dump(by_alias=False)

        return FinalStatistics(
            request_avg_failed_duration=state.request_avg_failed_duration,
            request_avg_succeeded_duration=state.request_avg_succeeded_duration,
            requests_succeeded_per_minute=state.requests_succeeded_per_minute,
            requests_failed_per_minute=state.requests_failed_per_minute,
            request_total_duration=state.request_total_succeeded_duration + state.request_total_failed_duration,
            requests_total=state.requests_failed + state.requests_succeeded,
            crawler_runtime=state.crawler_runtime,
            requests_succeeded=state.requests_succeeded,
            requests_failed=state.requests_failed,
            retry_histogram=serialized_state['request_retry_histogram'],
        )

    async def persist_state(self) -> None:
        """Persist the current statistics, if persistence is enabled."""
        await self._state.persist_state()

    def reset(self) -> None:
        """Reset the statistics to their defaults, leaving the persisted record alone.

        Use `reset_store` to clear the persisted record as well.
        """
        self._state.reset()
        self.error_tracker.reset()
        self.error_tracker_retry.reset()
        self._requests_in_progress.clear()

    async def reset_store(self) -> None:
        """Clear the persisted statistics record, leaving the in-memory state alone.

        Raises:
            RuntimeError: If the statistics are active with persistence enabled, since the next persist would write the
                record straight back.
        """
        await self._state.reset_store()

    async def _stop_capturing(self) -> None:
        try:
            await self._periodic_logger.stop()
        finally:
            try:
                if self._state.is_initialized:
                    await self._state.teardown()
            finally:
                self._active = False

    def _log(self) -> None:
        stats = self.calculate()
        if self._statistics_log_format == 'table':
            self._periodic_message_logger.info('%s\n%s', self._log_message, stats.to_table())
        else:
            self._periodic_message_logger.info(self._log_message, extra=stats.to_dict())

    def _save_retry_count_for_request(self, record: RequestProcessingRecord, retry_count: int) -> None:
        self._claim_restored_retries(record, retry_count)
        self._count_retries(record, retry_count)

        if record.counted_retries == 0:
            histogram = self._state.current_value.request_retry_histogram
            histogram[0] = histogram.get(0, 0) + 1

    def _claim_restored_retries(self, record: RequestProcessingRecord, retry_count: int) -> None:
        """Take over the bucket of a request whose retries a restored histogram counts already."""
        if record.counted_retries > 0 or retry_count < 1:
            return

        state = self._state.current_value
        histogram = state.request_retry_histogram
        known_unfinished = sum(other.counted_retries > 0 for other in self._requests_in_progress.values())
        restored_unfinished = sum(histogram.values()) - state.requests_total - known_unfinished
        if restored_unfinished > 0 and histogram.get(retry_count):
            record.counted_retries = retry_count

    def _count_retries(self, record: RequestProcessingRecord, retry_count: int) -> None:
        """Move an unfinished request to the bucket of its retry count, or out of the histogram for no retries."""
        state = self._state.current_value
        histogram = state.request_retry_histogram

        if record.counted_retries > 0:
            histogram[record.counted_retries] -= 1
            state.requests_retries -= 1

        # A handler can lower `Request.retry_count`, even below 0.
        record.counted_retries = max(retry_count, 0)

        if record.counted_retries > 0:
            histogram[record.counted_retries] = histogram.get(record.counted_retries, 0) + 1
            state.requests_retries += 1
