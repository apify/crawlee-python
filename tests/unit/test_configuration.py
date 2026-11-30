from __future__ import annotations

import pytest
from pydantic import ValidationError
from pydantic_settings import SettingsConfigDict

from crawlee import service_locator
from crawlee.configuration import Configuration


@pytest.mark.parametrize('invalid_value', [-0.1, 0.0, 1.5])
def test_configuration_rejects_out_of_range_max_used_cpu_ratio(invalid_value: float) -> None:
    with pytest.raises(ValidationError):
        Configuration(max_used_cpu_ratio=invalid_value)


@pytest.mark.parametrize('invalid_value', [-0.1, 0.0, 1.5])
def test_configuration_rejects_out_of_range_max_used_memory_ratio(invalid_value: float) -> None:
    with pytest.raises(ValidationError):
        Configuration(max_used_memory_ratio=invalid_value)


@pytest.mark.parametrize('valid_value', [0.1, 0.9, 1.0])
def test_configuration_accepts_in_range_max_used_cpu_ratio(valid_value: float) -> None:
    assert Configuration(max_used_cpu_ratio=valid_value).max_used_cpu_ratio == valid_value


@pytest.mark.parametrize('valid_value', [0.1, 0.9, 1.0])
def test_configuration_accepts_in_range_max_used_memory_ratio(valid_value: float) -> None:
    assert Configuration(max_used_memory_ratio=valid_value).max_used_memory_ratio == valid_value


def test_global_configuration_works() -> None:
    assert (
        Configuration.get_global_configuration()
        is Configuration.get_global_configuration()
        is service_locator.get_configuration()
        is service_locator.get_configuration()
    )


def test_global_configuration_works_reversed() -> None:
    assert (
        service_locator.get_configuration()
        is service_locator.get_configuration()
        is Configuration.get_global_configuration()
        is Configuration.get_global_configuration()
    )


def test_configuration_rejects_attribute_assignment() -> None:
    """Assigning to a setting raises and leaves the instance unchanged."""
    configuration = Configuration(purge_on_start=True)

    with pytest.raises(ValidationError, match='frozen'):
        configuration.purge_on_start = False  # ty: ignore[invalid-assignment]

    assert configuration.purge_on_start is True


def test_configuration_model_copy_returns_changed_copy() -> None:
    """`model_copy(update=...)` returns a new instance with the value and leaves the original unchanged."""
    configuration = Configuration(purge_on_start=True)

    changed = configuration.model_copy(update={'purge_on_start': False})

    assert changed.purge_on_start is False
    assert configuration.purge_on_start is True


def test_configuration_subclass_with_own_model_config_is_frozen() -> None:
    """A subclass that declares its own `model_config` still rejects attribute assignment."""

    class ExtendedConfiguration(Configuration):
        model_config = SettingsConfigDict(env_prefix='extended_')

        extra_setting: int = 1

    configuration = ExtendedConfiguration()

    with pytest.raises(ValidationError, match='frozen'):
        configuration.extra_setting = 2  # ty: ignore[invalid-assignment]

    assert configuration.extra_setting == 1
