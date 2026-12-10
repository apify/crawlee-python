from __future__ import annotations

import pytest

from crawlee.statistics import Statistics


async def test_discarded_request_not_counted() -> None:
    """A discarded request isn't counted as retried, nor as finished when it's reported so afterwards."""
    async with Statistics.with_default_state() as statistics:
        statistics.record_request_processing_start('request')
        statistics.register_retry('request', retry_count=1)
        statistics.discard_request_record('request')
        statistics.record_request_processing_success('request', retry_count=1)

    assert statistics.state.requests_succeeded == 0
    assert statistics.state.requests_retries == 0
    assert statistics.state.request_retry_histogram == {1: 0}


@pytest.mark.parametrize(
    ('carried_retry_counts', 'expected_histogram'),
    [
        pytest.param([1, 1], {1: 3}, id='same-retry-count'),
        pytest.param([3], {1: 1, 3: 1}, id='different-retry-count'),
    ],
)
async def test_carried_requests_counted_once(
    carried_retry_counts: list[int], expected_histogram: dict[int, int]
) -> None:
    """Requests with retries that these statistics didn't register count once each, next to a registered retry."""
    async with Statistics.with_default_state() as statistics:
        statistics.record_request_processing_start('registered')
        statistics.register_retry('registered', retry_count=1)

        for index, retry_count in enumerate(carried_retry_counts):
            statistics.record_request_processing_start(f'carried-{index}')
            statistics.record_request_processing_success(f'carried-{index}', retry_count=retry_count)

        statistics.record_request_processing_start('registered')
        statistics.record_request_processing_success('registered', retry_count=1)

    assert statistics.state.request_retry_histogram == expected_histogram
    assert statistics.state.requests_retries == len(carried_retry_counts) + 1


async def test_carried_request_keeps_finished_ones() -> None:
    """Another retry of a request with uncounted retries doesn't move a finished request out of its bucket."""
    async with Statistics.with_default_state() as statistics:
        statistics.record_request_processing_start('finished')
        statistics.register_retry('finished', retry_count=1)
        statistics.record_request_processing_success('finished', retry_count=1)

        statistics.record_request_processing_start('carried')
        statistics.register_retry('carried', retry_count=2)
        statistics.record_request_processing_success('carried', retry_count=2)

    assert statistics.state.request_retry_histogram == {1: 1, 2: 1}
    assert statistics.state.requests_retries == 2


@pytest.mark.parametrize(
    ('retry_count', 'expected_histogram'),
    [
        pytest.param(1, {0: 0, 1: 1}, id='not-retried-again'),
        pytest.param(2, {0: 0, 1: 0, 2: 1}, id='retried-again'),
    ],
)
async def test_restored_retries_counted_once(retry_count: int, expected_histogram: dict[int, int]) -> None:
    """A retry that the persisted statistics hold isn't counted again when its request finishes after a restore."""
    key = 'statistics_restored_retries'

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key) as statistics:
        statistics.record_request_processing_start('request')
        statistics.register_retry('request', retry_count=1)

    async with Statistics.with_default_state(persistence_enabled=True, persist_state_key=key) as statistics:
        statistics.record_request_processing_start('request')
        if retry_count > 1:
            statistics.register_retry('request', retry_count=retry_count)
        statistics.record_request_processing_success('request', retry_count=retry_count)

    assert statistics.state.request_retry_histogram == expected_histogram
    assert statistics.state.requests_retries == 1
