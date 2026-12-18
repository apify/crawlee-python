from __future__ import annotations

from datetime import timedelta

import pytest

from crawlee._utils.time import format_duration


@pytest.mark.parametrize(
    ('duration', 'expected'),
    [
        pytest.param(None, 'None', id='none'),
        pytest.param(timedelta(seconds=0), '0s', id='zero'),
        pytest.param(timedelta(microseconds=500), '500.0μs', id='microseconds'),
        pytest.param(timedelta(milliseconds=500), '500.0ms', id='milliseconds'),
        pytest.param(timedelta(seconds=59.5), '59.50s', id='seconds'),
        pytest.param(timedelta(seconds=90), '1min 30.0s', id='minutes-and-seconds'),
        pytest.param(timedelta(minutes=2), '2min', id='minutes'),
        pytest.param(timedelta(hours=2), '2h', id='hours'),
        pytest.param(timedelta(hours=2, minutes=1), '2h 1min', id='hours-and-minutes'),
        pytest.param(timedelta(hours=2, minutes=1, seconds=30), '2h 1min 30.0s', id='hours-minutes-and-seconds'),
        # Hours with no full minutes but leftover seconds must keep the minutes
        # segment, otherwise '1h 30.0s' misleadingly reads as 1h30m.
        pytest.param(timedelta(hours=1, seconds=30), '1h 0min 30.0s', id='hours-and-seconds'),
        pytest.param(timedelta(hours=1, seconds=1), '1h 0min 1.0s', id='hours-and-one-second'),
        # A leftover that rounds up to a full unit carries into the next unit.
        pytest.param(timedelta(seconds=119.96), '2min', id='seconds-carry-into-minutes'),
        pytest.param(timedelta(seconds=3599.96), '1h', id='minutes-carry-into-hours'),
        pytest.param(timedelta(hours=1, seconds=59.96), '1h 1min', id='seconds-carry-with-hours'),
        pytest.param(timedelta(seconds=59.996), '1min', id='sub-minute-rounds-to-a-minute'),
        pytest.param(timedelta(seconds=0.99996), '1.00s', id='milliseconds-carry-into-seconds'),
        # A leftover that rounds to 0.0s is dropped, as for an exact minute.
        pytest.param(timedelta(seconds=60.04), '1min', id='rounded-zero-seconds-dropped'),
    ],
)
def test_format_duration(duration: timedelta | None, expected: str) -> None:
    assert format_duration(duration) == expected
