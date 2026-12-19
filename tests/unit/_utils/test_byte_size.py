from __future__ import annotations

import re
from typing import TYPE_CHECKING

import pytest
from hypothesis import given
from hypothesis import strategies as st

from crawlee._utils.byte_size import ByteSize

if TYPE_CHECKING:
    from collections.abc import Callable


def test_initializations() -> None:
    assert ByteSize(1024).bytes == 1024
    assert ByteSize.from_kb(1).bytes == 1024
    assert ByteSize.from_mb(1).bytes == 1024**2
    assert ByteSize.from_gb(1).bytes == 1024**3
    assert ByteSize.from_tb(1).bytes == 1024**4

    with pytest.raises(ValueError, match=r'ByteSize cannot be negative'):
        ByteSize(-1)


def test_conversions() -> None:
    size = ByteSize.from_mb(2)
    assert size.to_kb() == 2 * 1024
    assert size.to_mb() == 2.0
    assert size.to_gb() == 2 / 1024
    assert size.to_tb() == 2 / (1024**2)


def test_string_representation() -> None:
    assert str(ByteSize(512)) == '512 B'
    assert str(ByteSize(2 * 1024)) == '2.00 KB'
    assert str(ByteSize(3 * 1024**2)) == '3.00 MB'
    assert str(ByteSize(4 * 1024**3)) == '4.00 GB'
    assert str(ByteSize(5 * 1024**4)) == '5.00 TB'


def test_comparisons() -> None:
    size1 = ByteSize(1024)
    size2 = ByteSize(512)

    assert size1 > size2
    assert size1 >= size2
    assert size2 < size1
    assert size2 <= size1
    assert size1 == ByteSize(1024)
    assert size1 != size2


def test_additions() -> None:
    # Addition of ByteSize instances
    size1 = ByteSize(1024)
    size2 = ByteSize(2048)
    assert (size1 + size2).bytes == 3072

    # Addition of ByteSize instance and an int
    with pytest.raises(TypeError):
        _ = size1 + 1024

    # Addition of ByteSize instance and an float
    with pytest.raises(TypeError):
        _ = size2 + 123.45


def test_subtractions() -> None:
    # Direct subtraction of ByteSize instances
    size1 = ByteSize(2048)
    size2 = ByteSize(1024)
    assert (size1 - size2).bytes == 1024

    # Subtraction resulting in a negative value raises ValueError
    with pytest.raises(ValueError, match=r'Resulting ByteSize cannot be negative'):
        _ = size2 - size1

    # Subtraction of ByteSize instance and an int
    with pytest.raises(TypeError):
        _ = size1 - 1024

    # Subtraction of ByteSize instance and an float
    with pytest.raises(TypeError):
        _ = size2 - 123.45


def test_multiplication() -> None:
    # Multiplication of ByteSize by an int
    size = ByteSize(1024)
    result = size * 2
    assert result.bytes == 2048

    # Multiplication of ByteSize by a float
    size_float = ByteSize(1024)
    result_float = size_float * 1.5
    assert result_float.bytes == 1536

    # Test reflected multiplication
    size_reflected = ByteSize(1024)
    reflected_result = 3 * size_reflected
    assert reflected_result.bytes == 3072


def test_divisions() -> None:
    # Division of ByteSize by another ByteSize
    size1 = ByteSize(2048)
    size2 = ByteSize(1024)
    assert (size1 / size2) == 2

    # Division by zero when the divisor is a ByteSize with zero bytes
    with pytest.raises(ZeroDivisionError):
        _ = size1 / ByteSize(0)

    # Division of ByteSize - multiplying by a float
    assert (size1 * 0.5).bytes == 1024


UNITS = [
    pytest.param(ByteSize.from_kb, ByteSize.to_kb, id='kb'),
    pytest.param(ByteSize.from_mb, ByteSize.to_mb, id='mb'),
    pytest.param(ByteSize.from_gb, ByteSize.to_gb, id='gb'),
    pytest.param(ByteSize.from_tb, ByteSize.to_tb, id='tb'),
]

FORMATTED_BYTE_SIZE = re.compile(r'(?P<value>\d+(?:\.\d\d)?) (?P<unit>B|KB|MB|GB|TB)')

BYTES_PER_UNIT = {'B': 1, 'KB': 1024, 'MB': 1024**2, 'GB': 1024**3, 'TB': 1024**4}


@pytest.mark.parametrize(('from_unit', 'to_unit'), UNITS)
@given(size=st.integers(min_value=0, max_value=2**53))
def test_unit_conversion_round_trip(
    from_unit: Callable[[float], ByteSize], to_unit: Callable[[ByteSize], float], size: int
) -> None:
    """Converting a size to a unit and back gives the same number of bytes."""
    byte_size = ByteSize(size)

    assert from_unit(to_unit(byte_size)) == byte_size


@given(first=st.integers(min_value=0), second=st.integers(min_value=0))
def test_comparison_and_arithmetic_follow_bytes(first: int, second: int) -> None:
    """Comparisons, addition, and subtraction of sizes agree with the same operations on their byte counts."""
    first_size, second_size = ByteSize(first), ByteSize(second)

    assert (first_size < second_size) is (first < second)
    assert (first_size <= second_size) is (first <= second)
    assert (first_size == second_size) is (first == second)
    assert (first_size + second_size).bytes == first + second
    assert (first_size + second_size) - second_size == first_size


@given(size=st.integers(min_value=0, max_value=2**60))
def test_string_representation_within_shown_precision(size: int) -> None:
    """The string form uses the largest unit the size reaches and reads back within the two decimal places it shows."""
    match = FORMATTED_BYTE_SIZE.fullmatch(str(ByteSize(size)))
    assert match is not None
    bytes_per_unit = BYTES_PER_UNIT[match['unit']]
    reached_units = [unit for unit, unit_bytes in BYTES_PER_UNIT.items() if unit_bytes <= max(size, 1)]

    assert match['unit'] == reached_units[-1]
    assert abs(float(match['value']) * bytes_per_unit - size) <= 0.005 * bytes_per_unit * (1 + 1e-9)
