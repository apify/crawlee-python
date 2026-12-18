from __future__ import annotations

import re
from datetime import timedelta

import pytest
from hypothesis import given
from hypothesis import strategies as st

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


FORMATTED_DURATION = re.compile(
    r'(?P<microseconds>\d+\.\d)\u03bcs'
    r'|(?P<milliseconds>\d+\.\d)ms'
    r'|(?P<seconds>\d+\.\d\d)s'
    r'|(?P<min_minutes>\d+)min(?: (?P<min_seconds>\d+\.\d)s)?'
    r'|(?P<hours>\d+)h(?: (?P<h_minutes>\d+)min(?: (?P<h_seconds>\d+\.\d)s)?)?'
)

UNIT_BOUNDARIES = [timedelta(milliseconds=1), timedelta(seconds=1), timedelta(minutes=1), timedelta(hours=1)]

DURATIONS = st.one_of(
    st.timedeltas(min_value=timedelta(microseconds=1), max_value=timedelta(hours=2)),
    st.timedeltas(min_value=timedelta(microseconds=1)),
    st.builds(
        lambda boundary, offset: max(boundary + timedelta(microseconds=offset), timedelta(microseconds=1)),
        st.sampled_from(UNIT_BOUNDARIES),
        st.integers(min_value=-100_000, max_value=100_000),
    ),
)
"""Positive durations, many of them just below or above the boundary between two units."""


def parse_formatted_duration(text: str) -> tuple[float, float]:
    """Parse the output of `format_duration` into seconds and half of the precision it is shown with.

    Fails the test if the text does not match the expected format, or a unit is shown below 1 or at the boundary of the
    next unit.
    """
    match = FORMATTED_DURATION.fullmatch(text)
    assert match is not None, f'unexpected format: {text!r}'
    parts = {name: float(value) for name, value in match.groupdict().items() if value is not None}

    if 'microseconds' in parts:
        assert 1 <= parts['microseconds'] < 1000
        return parts['microseconds'] / 1_000_000, 0.05 / 1_000_000
    if 'milliseconds' in parts:
        assert 1 <= parts['milliseconds'] < 1000
        return parts['milliseconds'] / 1000, 0.05 / 1000
    if 'seconds' in parts:
        assert 1 <= parts['seconds'] < 60
        return parts['seconds'], 0.005

    hours = parts.get('hours', 0)
    minutes = parts.get('min_minutes', parts.get('h_minutes', 0))
    seconds = parts.get('min_seconds', parts.get('h_seconds', 0))
    assert hours >= 1 if 'hours' in parts else minutes >= 1
    assert minutes < 60
    assert seconds < 60
    return hours * 3600 + minutes * 60 + seconds, 0.05


@given(duration=DURATIONS)
def test_format_duration_stays_within_shown_precision(duration: timedelta) -> None:
    """The output uses the largest unit the duration reaches and reads back within half the precision it shows."""
    total_seconds = duration.total_seconds()

    value, tolerance = parse_formatted_duration(format_duration(duration))

    # `total_seconds()` loses sub-second precision for durations of millions of days.
    assert abs(value - total_seconds) <= tolerance + total_seconds * 1e-15 + 1e-12


@given(first=DURATIONS, second=DURATIONS)
def test_format_duration_preserves_order(first: timedelta, second: timedelta) -> None:
    """A longer duration never formats to a smaller value than a shorter one."""
    shorter, longer = sorted([first, second])

    assert parse_formatted_duration(format_duration(shorter))[0] <= parse_formatted_duration(format_duration(longer))[0]
