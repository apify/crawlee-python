from __future__ import annotations

import asyncio
import itertools
import logging
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, Mock

import pytest

from crawlee import service_locator
from crawlee.crawlers import AdaptivePlaywrightCrawlerStatisticState
from crawlee.events import Event, EventPersistStateData
from crawlee.statistics import Statistics, StatisticsState
from crawlee.statistics import _models as statistics_models
from crawlee.storages import KeyValueStore

if TYPE_CHECKING:
    from collections.abc import Callable


@pytest.mark.parametrize(
    'build_statistics',
    [
        pytest.param(Statistics.with_default_state, id='with-default-state'),
        pytest.param(lambda: Statistics(state_model=StatisticsState), id='constructor'),
    ],
)
async def test_persists_by_default(build_statistics: Callable[[], Statistics[StatisticsState]]) -> None:
    """Without `persistence_enabled`, the statistics persist their state under their default key."""
    async with build_statistics() as statistics:
        statistics.state.requests_failed = 42

    kvs = await KeyValueStore.open()
    record = await kvs.get_value(f'CRAWLEE_CRAWLER_STATISTICS_{statistics.state.stats_id}')
    assert record['requestsFailed'] == 42


async def test_basic_persistence() -> None:
    key = 'statistics_foo'

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key) as statistics:
        statistics.state.requests_failed = 42

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key) as statistics:
        pass

    assert statistics.state.requests_failed == 42


async def test_first_periodic_log_of_fresh_run_reports_zero_runtime(caplog: pytest.LogCaptureFixture) -> None:
    """The first periodic log of a fresh run reports a runtime of exactly zero."""
    caplog.set_level(logging.INFO)
    log_message = 'Fresh statistics'

    async with Statistics.with_default_state(log_message=log_message, statistics_log_format='inline'):
        pass

    periodic_records = [record for record in caplog.records if record.message == log_message]
    assert periodic_records
    assert periodic_records[0].crawler_runtime == 0  # ty: ignore[missing-attribute]


async def test_periodic_log_after_resume_excludes_downtime(caplog: pytest.LogCaptureFixture) -> None:
    """The first periodic log of a resumed run reports exactly the previous runtime, without the downtime."""
    caplog.set_level(logging.INFO)
    key = 'statistics_downtime_clean'
    log_message = 'Statistics after resume'
    downtime = timedelta(hours=2)

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key):
        pass

    # Simulate a resurrection after two hours of downtime by shifting the persisted timestamps into the past.
    kvs = await KeyValueStore.open()
    stored_state = await kvs.get_value(key)
    for field in ('crawlerStartedAt', 'crawlerLastStartTimestamp', 'crawlerFinishedAt', 'statsPersistedAt'):
        stored_state[field] = (datetime.fromisoformat(stored_state[field]) - downtime).isoformat()
    await kvs.set_value(key, stored_state)

    caplog.clear()
    async with Statistics.with_default_state(
        persistence_enabled=True,
        persist_state_key=key,
        log_message=log_message,
        statistics_log_format='inline',
    ):
        pass

    periodic_records = [record for record in caplog.records if record.message == log_message]
    assert periodic_records
    first_logged_runtime = timedelta(seconds=periodic_records[0].crawler_runtime)  # ty: ignore[missing-attribute]
    previous_runtime = timedelta(milliseconds=stored_state['crawlerRuntimeMillis'])
    assert abs(first_logged_runtime - previous_runtime) < timedelta(milliseconds=1)


async def test_runtime_accumulates_over_multiple_resurrections() -> None:
    """The persisted total runtime is restored on resume, so runs before the last one still count."""
    key = 'statistics_accumulated_runtime'
    now = datetime.now(UTC)
    last_run_start = now - timedelta(hours=1)
    last_run_duration = timedelta(seconds=5)
    total_runtime = timedelta(seconds=30)

    # State persisted after a clean run whose own segment took 5s, with 30s of runtime accumulated in total.
    kvs = await KeyValueStore.open()
    await kvs.set_value(
        key,
        {
            'crawlerStartedAt': (now - timedelta(hours=2)).isoformat(),
            'crawlerLastStartTimestamp': last_run_start.isoformat(),
            'crawlerFinishedAt': (last_run_start + last_run_duration).isoformat(),
            'statsPersistedAt': (last_run_start + last_run_duration).isoformat(),
            'crawlerRuntimeMillis': total_runtime.total_seconds() * 1000,
        },
    )

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key) as statistics:
        runtime = statistics.state.crawler_runtime

    assert total_runtime <= runtime < total_runtime + timedelta(minutes=1)


async def test_runtime_after_unclean_shutdown_excludes_downtime() -> None:
    """A state checkpointed mid-run restores the runtime up to the last persist, without the downtime that follows."""
    key = 'statistics_downtime_unclean'
    now = datetime.now(UTC)
    downtime = timedelta(hours=2)
    previous_runtime = timedelta(seconds=10)

    # State persisted by a periodic persist during a run that never finished cleanly (migration or abort):
    # there is no finish timestamp, only the runtime checkpointed at the last persist.
    kvs = await KeyValueStore.open()
    await kvs.set_value(
        key,
        {
            'crawlerStartedAt': (now - downtime - previous_runtime).isoformat(),
            'crawlerLastStartTimestamp': (now - downtime - previous_runtime).isoformat(),
            'crawlerFinishedAt': None,
            'statsPersistedAt': (now - downtime).isoformat(),
            'crawlerRuntimeMillis': previous_runtime.total_seconds() * 1000,
        },
    )

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key) as statistics:
        runtime = statistics.state.crawler_runtime

    assert previous_runtime <= runtime < previous_runtime + timedelta(minutes=1)


async def test_runtime_counts_after_resume_on_host_with_clock_behind() -> None:
    """A resumed run is measured even when the persist timestamp of the previous host lies in the future."""
    key = 'statistics_clock_behind'
    run_in_progress_duration = timedelta(seconds=10)

    kvs = await KeyValueStore.open()
    await kvs.set_value(
        key,
        {
            'statsPersistedAt': (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
            'crawlerRuntimeMillis': 0,
        },
    )

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key) as statistics:
        assert statistics.state.crawler_last_started_at
        statistics.state.crawler_last_started_at -= run_in_progress_duration
        runtime = statistics.state.crawler_runtime

    assert runtime >= run_in_progress_duration


async def test_serialized_state_includes_runtime_of_run_in_progress() -> None:
    """A state serialized during a run carries the runtime up to that moment, so every persist is a checkpoint."""
    run_in_progress_duration = timedelta(hours=1)

    async with Statistics.with_default_state() as statistics:
        # Simulate a run that has been in progress for an hour by shifting its start timestamp into the past.
        assert statistics.state.crawler_last_started_at
        statistics.state.crawler_last_started_at -= run_in_progress_duration
        serialized = statistics.state.model_dump(by_alias=True)

    assert serialized['crawlerRuntimeMillis'] >= run_in_progress_duration.total_seconds() * 1000


async def test_backwards_clock_jump_does_not_regress_runtime() -> None:
    """A backwards wall clock jump during a run does not push the runtime below the accumulated total."""
    async with Statistics.with_default_state() as statistics:
        # Simulate a backwards clock jump by shifting the start timestamp of the run into the future.
        assert statistics.state.crawler_last_started_at
        statistics.state.crawler_last_started_at += timedelta(hours=1)
        runtime = statistics.state.crawler_runtime

    assert runtime == timedelta()


async def test_runtime_stops_growing_after_run_finishes() -> None:
    """The runtime of a finished run stays fixed as time passes."""
    async with Statistics.with_default_state() as statistics:
        pass

    runtime_after_exit = statistics.state.crawler_runtime
    await asyncio.sleep(0.05)

    assert statistics.state.crawler_runtime == runtime_after_exit


async def test_runtime_carries_over_between_runs() -> None:
    """A second run continues accumulating the runtime from the total persisted by the first run."""
    key = 'statistics_restored_runtime'

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key):
        pass

    kvs = await KeyValueStore.open()
    stored_state = await kvs.get_value(key)
    previous_runtime = timedelta(milliseconds=stored_state['crawlerRuntimeMillis'])

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key) as statistics:
        pass

    assert previous_runtime <= statistics.state.crawler_runtime < previous_runtime + timedelta(minutes=1)


async def test_persisted_finished_state_validates_to_same_runtime() -> None:
    """A state persisted after a finished run reports the same runtime when validated back into the model."""
    async with Statistics.with_default_state() as statistics:
        assert statistics.state.crawler_last_started_at
        statistics.state.crawler_last_started_at -= timedelta(seconds=10)

    serialized = statistics.state.model_dump(mode='json', by_alias=True)
    restored = StatisticsState.model_validate(serialized)

    assert abs(restored.crawler_runtime - statistics.state.crawler_runtime) < timedelta(milliseconds=1)


async def test_runtime_restored_from_v1_iso_duration() -> None:
    """A runtime persisted by crawlee v1 as an ISO 8601 duration string is restored on resume."""
    key = 'statistics_v1_runtime'
    previous_runtime = timedelta(seconds=10)

    kvs = await KeyValueStore.open()
    await kvs.set_value(key, {'crawlerRuntimeMillis': 'PT10S'})

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key) as statistics:
        runtime = statistics.state.crawler_runtime

    assert previous_runtime <= runtime < previous_runtime + timedelta(minutes=1)


@pytest.mark.parametrize(
    ('second_id', 'expected_requests_failed'),
    [
        pytest.param('a', 42, id='same-id'),
        pytest.param('b', 0, id='different-id'),
    ],
)
async def test_persistence_by_id(second_id: str, expected_requests_failed: int) -> None:
    """Statistics with the same ID share the persisted state, and statistics with different IDs don't."""
    async with Statistics.with_default_state(persistence_enabled=True, id='a') as statistics:
        statistics.state.requests_failed = 42

    async with Statistics.with_default_state(persistence_enabled=True, id=second_id) as statistics:
        pass

    assert statistics.state.requests_failed == expected_requests_failed


async def test_persist_state_writes_state_in_progress() -> None:
    """`persist_state()` writes the current state while the statistics are still active."""
    key = 'statistics_persist_state'
    kvs = await KeyValueStore.open()

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key) as statistics:
        statistics.state.requests_failed = 42
        await statistics.persist_state()
        persisted = await kvs.get_value(key)

    assert persisted is not None
    assert persisted['requestsFailed'] == 42


async def test_unchanged_state_is_saved_on_every_event(monkeypatch: pytest.MonkeyPatch) -> None:
    """The statistics are saved on every PERSIST_STATE event, since the record includes the time of the save."""
    key = 'statistics_every_event'
    kvs = await KeyValueStore.open()
    event_manager = service_locator.get_event_manager()
    start = datetime(2026, 1, 1, tzinfo=UTC)
    ticks = (start + timedelta(seconds=second) for second in itertools.count())
    monkeypatch.setattr(statistics_models, 'datetime', Mock(now=Mock(side_effect=lambda _tz: next(ticks))))

    async with event_manager, Statistics.with_default_state(persistence_enabled=True, persist_state_key=key):
        set_value = AsyncMock(side_effect=kvs.set_value)
        monkeypatch.setattr(kvs, 'set_value', set_value)

        for _ in range(2):
            event_manager.emit(event=Event.PERSIST_STATE, event_data=EventPersistStateData(is_migrating=False))
            await event_manager.wait_for_all_listeners_to_complete()

        assert set_value.await_count == 2


async def test_persistence_loads_numeric_id() -> None:
    """A persisted state whose `statsId` is a number loads with a string ID."""
    key = 'statistics_foo'
    kvs = await KeyValueStore.open()
    await kvs.set_value(key, {'statsId': 0, 'requestsFailed': 42})

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key) as statistics:
        pass

    assert statistics.state.stats_id == '0'
    assert statistics.state.requests_failed == 42


async def test_persistence_loads_v1_finished_keys() -> None:
    """A persisted state with the v1 `*Finished*` keys loads into the succeeded request statistics."""
    key = 'statistics_v1_finished'
    kvs = await KeyValueStore.open()
    await kvs.set_value(key, {'requestsFinished': 40, 'requestTotalFinishedDurationMillis': 4000, 'requestsFailed': 2})

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key) as statistics:
        pass

    assert statistics.state.requests_succeeded == 40
    assert statistics.state.request_total_succeeded_duration == timedelta(seconds=4)
    assert statistics.state.requests_failed == 2


async def test_persisted_state_uses_succeeded_keys() -> None:
    """The persisted state names the succeeded request statistics with the `*Succeeded*` keys."""
    key = 'statistics_succeeded_keys'
    kvs = await KeyValueStore.open()

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key) as statistics:
        statistics.state.requests_succeeded = 4
        statistics.state.request_total_succeeded_duration = timedelta(seconds=2)
        await statistics.persist_state()
        persisted = await kvs.get_value(key)

    assert persisted is not None
    assert persisted['requestsSucceeded'] == 4
    assert persisted['requestTotalSucceededDurationMillis'] == 2000
    assert persisted['requestAvgSucceededDurationMillis'] == 500
    assert 'requestsSucceededPerMinute' in persisted
    assert 'requestsFinished' not in persisted
    assert 'requestTotalFinishedDurationMillis' not in persisted


def test_per_minute_rates_follow_runtime() -> None:
    """The per-minute rates of the state are computed from the request counts and the crawler runtime."""
    state = StatisticsState(requests_succeeded=10, requests_failed=3, accumulated_runtime=timedelta(minutes=2))

    assert state.requests_succeeded_per_minute == 5
    assert state.requests_failed_per_minute == 1


def test_id_defaults_to_counter() -> None:
    """Statistics without an ID take the next counter value, which an explicit ID or failed construction doesn't use."""
    assert Statistics.with_default_state()._id == '0'
    assert Statistics.with_default_state(id='custom')._id == 'custom'
    with pytest.raises(ValueError, match='A key-value store key must'):
        Statistics.with_default_state(persist_state_key='a/b')
    assert Statistics.with_default_state()._id == '1'


@pytest.mark.parametrize(
    'state_model',
    [
        pytest.param(StatisticsState, id='default'),
        pytest.param(AdaptivePlaywrightCrawlerStatisticState, id='adaptive'),
    ],
)
def test_state_model_matches_constructor(state_model: type[StatisticsState]) -> None:
    """`state_model` returns the state model class the statistics were created with."""
    statistics = Statistics(state_model=state_model)

    assert statistics.state_model is state_model


async def test_reentering_keeps_counters_and_runtime() -> None:
    """Entering the statistics again keeps the counters and the runtime of the previous run."""
    statistics = Statistics.with_default_state()

    async with statistics:
        statistics.state.requests_failed = 42
        assert statistics.state.crawler_last_started_at is not None
        statistics.state.crawler_last_started_at -= timedelta(seconds=5)

    previous_runtime = statistics.state.crawler_runtime

    async with statistics:
        assert statistics.state.requests_failed == 42
        assert statistics.state.accumulated_runtime == previous_runtime
        assert previous_runtime >= timedelta(seconds=5)
