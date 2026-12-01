from __future__ import annotations

import pytest
from pydantic import ValidationError

from crawlee import service_locator
from crawlee.configuration import Configuration


@pytest.mark.parametrize(
    'invalid_value',
    [pytest.param(-0.1, id='negative'), pytest.param(0.0, id='zero'), pytest.param(1.5, id='above-one')],
)
def test_configuration_rejects_out_of_range_max_used_cpu_ratio(invalid_value: float) -> None:
    with pytest.raises(ValidationError):
        Configuration(max_used_cpu_ratio=invalid_value)


@pytest.mark.parametrize(
    'invalid_value',
    [pytest.param(-0.1, id='negative'), pytest.param(0.0, id='zero'), pytest.param(1.5, id='above-one')],
)
def test_configuration_rejects_out_of_range_max_used_memory_ratio(invalid_value: float) -> None:
    with pytest.raises(ValidationError):
        Configuration(max_used_memory_ratio=invalid_value)


@pytest.mark.parametrize(
    'valid_value', [pytest.param(0.1, id='low'), pytest.param(0.9, id='high'), pytest.param(1.0, id='max')]
)
def test_configuration_accepts_in_range_max_used_cpu_ratio(valid_value: float) -> None:
    assert Configuration(max_used_cpu_ratio=valid_value).max_used_cpu_ratio == valid_value


@pytest.mark.parametrize(
    'valid_value', [pytest.param(0.1, id='low'), pytest.param(0.9, id='high'), pytest.param(1.0, id='max')]
)
def test_configuration_accepts_in_range_max_used_memory_ratio(valid_value: float) -> None:
    assert Configuration(max_used_memory_ratio=valid_value).max_used_memory_ratio == valid_value


def test_empty_environment_variables_use_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that empty environment variables fall back to defaults."""
    monkeypatch.delenv('APIFY_HEADLESS', raising=False)
    monkeypatch.delenv('ACTOR_MEMORY_MBYTES', raising=False)
    monkeypatch.delenv('APIFY_MEMORY_MBYTES', raising=False)
    monkeypatch.delenv('APIFY_LOCAL_STORAGE_DIR', raising=False)
    monkeypatch.setenv('CRAWLEE_HEADLESS', '')
    monkeypatch.setenv('CRAWLEE_MEMORY_MBYTES', '')
    monkeypatch.setenv('CRAWLEE_STORAGE_DIR', '')

    config = Configuration()

    assert config.headless is True
    assert config.memory_mbytes is None
    assert config.storage_dir == './storage'


def test_empty_environment_alias_falls_through_to_next_value(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that an empty higher-priority environment variable falls through to the next value."""
    monkeypatch.setenv('APIFY_HEADLESS', '')
    monkeypatch.setenv('CRAWLEE_HEADLESS', 'false')

    assert Configuration().headless is False


def test_empty_constructor_argument_is_kept() -> None:
    """An explicit empty string should not fall back to the default."""
    assert Configuration(storage_dir='').storage_dir == ''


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


def test_configuration_is_immutable() -> None:
    """Assigning to a setting raises a `ValidationError` and leaves the value unchanged."""
    configuration = Configuration(purge_on_start=True)

    with pytest.raises(ValidationError, match='frozen'):
        configuration.purge_on_start = False  # ty: ignore[invalid-assignment]

    assert configuration.purge_on_start is True


def test_configuration_model_copy_updates_setting() -> None:
    """`model_copy(update=...)` returns a new configuration with the setting changed."""
    configuration = Configuration(purge_on_start=True)

    updated = configuration.model_copy(update={'purge_on_start': False})

    assert updated.purge_on_start is False
    assert configuration.purge_on_start is True
