from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from crawlee.storage_backends._utils import TimestampThrottle

_START = datetime(2026, 1, 1, tzinfo=UTC)


def _to_write(throttle: TimestampThrottle, seconds: int, call: str) -> tuple[bool, bool]:
    return throttle.to_write(
        _START + timedelta(seconds=seconds),
        modified=call.startswith('modification'),
        with_other_changes=call.endswith('with other changes'),
    )


@pytest.mark.parametrize(
    ('earlier_calls', 'call', 'expected'),
    [
        pytest.param([], (0, 'access'), (True, False), id='first-access'),
        pytest.param([], (0, 'modification'), (True, True), id='first-modification'),
        pytest.param([(0, 'access')], (4, 'access'), (False, False), id='access-within-the-interval'),
        pytest.param([(0, 'access')], (5, 'access'), (True, False), id='access-after-the-interval'),
        pytest.param([(0, 'access')], (1, 'modification'), (True, True), id='modification-after-an-access'),
        pytest.param([(0, 'access')], (-1, 'access'), (True, False), id='access-after-the-clock-was-set-back'),
        pytest.param(
            [(0, 'access'), (3, 'modification')],
            (7, 'access'),
            (False, False),
            id='modification-restarts-the-access-interval',
        ),
        pytest.param([(0, 'modification')], (4, 'modification'), (False, False), id='modification-within-the-interval'),
        pytest.param([(0, 'modification')], (5, 'modification'), (True, True), id='modification-after-the-interval'),
        pytest.param([(0, 'access')], (1, 'access with other changes'), (True, False), id='access-with-other-changes'),
        pytest.param(
            [(0, 'modification')],
            (1, 'modification with other changes'),
            (True, True),
            id='modification-with-other-changes',
        ),
    ],
)
def test_timestamps_throttled_per_interval(
    earlier_calls: list[tuple[int, str]], call: tuple[int, str], expected: tuple[bool, bool]
) -> None:
    """Each timestamp is written at most every 5 s on its own, and always with other metadata changes."""
    throttle = TimestampThrottle()
    for seconds, earlier_call in earlier_calls:
        _to_write(throttle, seconds, earlier_call)

    assert _to_write(throttle, *call) == expected


def test_reset_writes_next_timestamps_at_once() -> None:
    """After `reset`, both timestamps are written at once, also within the interval of the earlier writes."""
    throttle = TimestampThrottle()
    throttle.to_write(_START, modified=True)
    throttle.reset()

    assert throttle.to_write(_START + timedelta(seconds=1), modified=True) == (True, True)
