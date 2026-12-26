from __future__ import annotations

import json
import logging
import os
import sys
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest
from pydantic import AliasChoices, Field, ValidationError

from crawlee import service_locator
from crawlee.configuration import Configuration

if TYPE_CHECKING:
    from pathlib import Path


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


def _runs_as_root() -> bool:
    return hasattr(os, 'geteuid') and os.geteuid() == 0


def _write_configuration_file(directory: Path, content: Any) -> None:
    (directory / 'crawlee.json').write_text(json.dumps(content), encoding='utf-8')


@pytest.fixture
def config_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Change into an empty working directory and unset the environment variables that the tests set."""
    for name in (
        'CRAWLEE_STORAGE_DIR',
        'APIFY_LOCAL_STORAGE_DIR',
        'CRAWLEE_HEADLESS',
        'APIFY_HEADLESS',
        'CRAWLEE_MEMORY_MBYTES',
        'APIFY_MEMORY_MBYTES',
        'ACTOR_MEMORY_MBYTES',
        'CRAWLEE_AVAILABLE_MEMORY_RATIO',
        'APIFY_AVAILABLE_MEMORY_RATIO',
        'CRAWLEE_PERSIST_STATE_INTERVAL_MILLIS',
        'APIFY_PERSIST_STATE_INTERVAL_MILLIS',
        'CRAWLEE_LOG_LEVEL',
        'APIFY_LOG_LEVEL',
        'CRAWLEE_INTERNAL_TIMEOUT',
        'CRAWLEE_PURGE_ON_START',
        'APIFY_PURGE_ON_START',
        'CRAWLEE_MAX_USED_CPU_RATIO',
        'APIFY_MAX_USED_CPU_RATIO',
        'CRAWLEE_SYSTEM_INFO_INTERVAL_MILLIS',
        'APIFY_SYSTEM_INFO_INTERVAL_MILLIS',
        'CRAWLEE_DEFAULT_BROWSER_PATH',
        'APIFY_DEFAULT_BROWSER_PATH',
        'CRAWLEE_DISABLE_BROWSER_SANDBOX',
        'APIFY_DISABLE_BROWSER_SANDBOX',
    ):
        monkeypatch.delenv(name, raising=False)

    work_dir = tmp_path / 'work_dir'
    work_dir.mkdir()
    monkeypatch.chdir(work_dir)
    return work_dir


@pytest.mark.parametrize(
    ('field_name', 'env_var', 'cases'),
    [
        pytest.param(
            'storage_dir',
            'CRAWLEE_STORAGE_DIR',
            (('./file', './file'), ('./env', './env'), ('./init', './init')),
            id='str',
        ),
        pytest.param('headless', 'CRAWLEE_HEADLESS', ((False, False), ('true', True), (False, False)), id='bool'),
        pytest.param('memory_mbytes', 'CRAWLEE_MEMORY_MBYTES', ((256, 256), ('512', 512), (1024, 1024)), id='int'),
        pytest.param(
            'available_memory_ratio',
            'CRAWLEE_AVAILABLE_MEMORY_RATIO',
            ((0.3, 0.3), ('0.4', 0.4), (0.5, 0.5)),
            id='float',
        ),
        pytest.param(
            'persist_state_interval',
            'CRAWLEE_PERSIST_STATE_INTERVAL_MILLIS',
            (
                (1000, timedelta(seconds=1)),
                ('2000', timedelta(seconds=2)),
                (timedelta(seconds=3), timedelta(seconds=3)),
            ),
            id='timedelta-millis',
        ),
        pytest.param(
            'internal_timeout',
            'CRAWLEE_INTERNAL_TIMEOUT',
            (
                (10, timedelta(seconds=10)),
                ('PT20S', timedelta(seconds=20)),
                (timedelta(seconds=30), timedelta(seconds=30)),
            ),
            id='timedelta-with-alias',
        ),
        pytest.param(
            'log_level',
            'CRAWLEE_LOG_LEVEL',
            (('debug', 'DEBUG'), ('warning', 'WARNING'), ('ERROR', 'ERROR')),
            id='log-level',
        ),
    ],
)
def test_configuration_file_has_lowest_priority(
    config_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    field_name: str,
    env_var: str,
    cases: tuple[tuple[Any, Any], tuple[str, Any], tuple[Any, Any]],
) -> None:
    """A constructor argument overrides an environment variable, which overrides the file."""
    (file_value, expected_from_file), (env_value, expected_from_env), (init_value, expected_from_init) = cases

    _write_configuration_file(config_dir, {field_name: file_value})
    assert getattr(Configuration(), field_name) == expected_from_file

    monkeypatch.setenv(env_var, env_value)
    assert getattr(Configuration(), field_name) == expected_from_env

    assert getattr(Configuration(**{field_name: init_value}), field_name) == expected_from_init


def test_configuration_file_accepts_aliases(config_dir: Path) -> None:
    """Keys in the file can be aliases of a setting, in any letter case, like the constructor accepts."""
    _write_configuration_file(config_dir, {'APIFY_LOCAL_STORAGE_DIR': './alias_storage', 'Crawlee_Headless': False})

    config = Configuration()

    assert config.storage_dir == './alias_storage'
    assert config.headless is False


def test_configuration_file_prefers_first_alias(config_dir: Path) -> None:
    """When several keys name the same setting, the alias listed first wins over later aliases and the field name."""
    _write_configuration_file(
        config_dir,
        {
            'storage_dir': './by_name',
            'crawlee_storage_dir': './second_alias',
            'apify_local_storage_dir': './first_alias',
        },
    )

    assert Configuration().storage_dir == './first_alias'


def test_empty_environment_variable_falls_through_to_file(config_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An empty environment variable counts as unset, so the value from the file is used."""
    _write_configuration_file(config_dir, {'storage_dir': './file_storage'})
    monkeypatch.setenv('CRAWLEE_STORAGE_DIR', '')

    assert Configuration().storage_dir == './file_storage'


def test_missing_configuration_file_uses_defaults(config_dir: Path) -> None:
    """Without a `crawlee.json` file, the defaults are used."""
    assert not (config_dir / 'crawlee.json').exists()

    config = Configuration()

    assert config.storage_dir == './storage'
    assert config.headless is True
    assert config.memory_mbytes is None
    assert config.persist_state_interval == timedelta(minutes=1)
    assert config.internal_timeout is None


def test_configuration_file_ignores_unknown_keys(config_dir: Path) -> None:
    """Keys that don't name a setting are ignored instead of failing validation."""
    _write_configuration_file(config_dir, {'storage_dir': './file_storage', 'persistStorage': False, 'unknown': 1})

    assert Configuration().storage_dir == './file_storage'


@pytest.mark.parametrize(
    'content',
    [
        pytest.param('{"storage_dir": ', id='malformed-json'),
        pytest.param('["storage_dir"]', id='json-array'),
        pytest.param('', id='empty-file'),
        pytest.param(b'\xff\xfe\x00', id='not-utf-8'),
    ],
)
def test_unusable_configuration_file_is_ignored_with_warning(
    config_dir: Path, caplog: pytest.LogCaptureFixture, content: str | bytes
) -> None:
    """A file that isn't a JSON object is ignored and a warning names it."""
    path = config_dir / 'crawlee.json'
    if isinstance(content, bytes):
        path.write_bytes(content)
    else:
        path.write_text(content, encoding='utf-8')

    with caplog.at_level(logging.WARNING, logger='crawlee.configuration'):
        config = Configuration()

    assert config.storage_dir == './storage'
    assert any(str(path) in record.getMessage() for record in caplog.records)


def test_configuration_file_with_byte_order_mark_is_read(config_dir: Path) -> None:
    """A UTF-8 byte order mark at the start of the file is accepted."""
    (config_dir / 'crawlee.json').write_bytes(b'\xef\xbb\xbf' + json.dumps({'storage_dir': './bom'}).encode())

    assert Configuration().storage_dir == './bom'


def test_configuration_file_with_invalid_value_raises(config_dir: Path) -> None:
    """A value of the wrong type in the file fails validation like the other sources."""
    _write_configuration_file(config_dir, {'max_used_cpu_ratio': 'not-a-number'})

    with pytest.raises(ValidationError):
        Configuration()


@pytest.mark.parametrize(
    ('js_key', 'js_value', 'field_name', 'expected'),
    [
        pytest.param('purgeOnStart', False, 'purge_on_start', False, id='purge-on-start'),
        pytest.param('maxUsedCpuRatio', 0.5, 'max_used_cpu_ratio', 0.5, id='max-used-cpu-ratio'),
        pytest.param('availableMemoryRatio', 0.5, 'available_memory_ratio', 0.5, id='available-memory-ratio'),
        pytest.param('memoryMbytes', 512, 'memory_mbytes', 512, id='memory-mbytes'),
        pytest.param(
            'persistStateIntervalMillis', 5000, 'persist_state_interval', timedelta(seconds=5), id='persist-state'
        ),
        pytest.param('internalTimeoutMillis', 30000, 'internal_timeout', timedelta(seconds=30), id='internal-timeout'),
        pytest.param(
            'internalTimeoutMillis', '30000', 'internal_timeout', timedelta(seconds=30), id='internal-timeout-string'
        ),
        pytest.param('systemInfoIntervalMillis', 2000, 'system_info_interval', timedelta(seconds=2), id='system-info'),
        pytest.param('headless', False, 'headless', False, id='headless'),
        pytest.param('defaultBrowserPath', '/opt/chrome', 'default_browser_path', '/opt/chrome', id='browser-path'),
        pytest.param('disableBrowserSandbox', True, 'disable_browser_sandbox', True, id='disable-browser-sandbox'),
        pytest.param('logLevel', 'DEBUG', 'log_level', 'DEBUG', id='log-level'),
        pytest.param('storageDir', './js_storage', 'storage_dir', './js_storage', id='storage-dir'),
    ],
)
def test_configuration_file_accepts_javascript_keys(
    config_dir: Path, js_key: str, js_value: Any, field_name: str, expected: Any
) -> None:
    """The settings shared with Crawlee for JavaScript are read from its keys, with its units."""
    _write_configuration_file(config_dir, {js_key: js_value})

    assert getattr(Configuration(), field_name) == expected


@pytest.mark.parametrize(
    ('js_level', 'expected'),
    [
        pytest.param(0, 'CRITICAL', id='number-off'),
        pytest.param(1, 'ERROR', id='number-error'),
        pytest.param(2, 'WARNING', id='number-soft-fail'),
        pytest.param(3, 'WARNING', id='number-warning'),
        pytest.param(4, 'INFO', id='number-info'),
        pytest.param(5, 'DEBUG', id='number-debug'),
        pytest.param(6, 'DEBUG', id='number-perf'),
        pytest.param('5', 'DEBUG', id='number-as-string'),
        pytest.param('OFF', 'CRITICAL', id='off'),
        pytest.param('soft_fail', 'WARNING', id='soft-fail'),
        pytest.param('PERF', 'DEBUG', id='perf'),
        pytest.param('warning', 'WARNING', id='lowercase-name'),
    ],
)
def test_configuration_file_converts_javascript_log_level(config_dir: Path, js_level: Any, expected: str) -> None:
    """A `logLevel` number, or a level that only JavaScript has, becomes the nearest Python level."""
    _write_configuration_file(config_dir, {'logLevel': js_level})

    assert Configuration().log_level == expected


@pytest.mark.parametrize(
    ('js_key', 'js_value'),
    [
        pytest.param('logLevel', 'LOUD', id='unknown-log-level'),
        pytest.param('logLevel', 7, id='log-level-number-out-of-range'),
        pytest.param('internalTimeoutMillis', 'soon', id='timeout-not-a-number'),
        pytest.param('persistStateIntervalMillis', 'abc', id='interval-not-a-number'),
        pytest.param('persistStateIntervalMillis', True, id='interval-boolean'),
    ],
)
def test_unconvertible_javascript_value_raises(config_dir: Path, js_key: str, js_value: Any) -> None:
    """A value under a JavaScript key that has no Python equivalent fails validation with an error naming the key."""
    _write_configuration_file(config_dir, {js_key: js_value})

    with pytest.raises(ValidationError, match=js_key):
        Configuration()


@pytest.mark.parametrize(
    ('js_key', 'js_value', 'field_name', 'init_value', 'expected'),
    [
        pytest.param('logLevel', 'LOUD', 'log_level', 'DEBUG', 'DEBUG', id='unknown-log-level'),
        pytest.param(
            'persistStateIntervalMillis',
            'abc',
            'persist_state_interval',
            timedelta(seconds=5),
            timedelta(seconds=5),
            id='interval-not-a-number',
        ),
    ],
)
def test_constructor_argument_overrides_unconvertible_javascript_value(
    config_dir: Path, *, js_key: str, js_value: Any, field_name: str, init_value: Any, expected: Any
) -> None:
    """A value under a JavaScript key that can't be converted is not an error when a constructor argument is used."""
    _write_configuration_file(config_dir, {js_key: js_value})

    config = Configuration(**{field_name: init_value})

    assert getattr(config, field_name) == expected


@pytest.mark.parametrize(
    ('js_key', 'js_value', 'field_name', 'env_var', 'env_value', 'expected'),
    [
        pytest.param('logLevel', 'LOUD', 'log_level', 'CRAWLEE_LOG_LEVEL', 'debug', 'DEBUG', id='unknown-log-level'),
        pytest.param(
            'logLevel', 'LOUD', 'log_level', 'APIFY_LOG_LEVEL', 'debug', 'DEBUG', id='unknown-log-level-other-alias'
        ),
        pytest.param(
            'persistStateIntervalMillis',
            'abc',
            'persist_state_interval',
            'CRAWLEE_PERSIST_STATE_INTERVAL_MILLIS',
            '5000',
            timedelta(seconds=5),
            id='interval-not-a-number',
        ),
        pytest.param(
            'internalTimeoutMillis',
            'soon',
            'internal_timeout',
            'CRAWLEE_INTERNAL_TIMEOUT',
            'PT20S',
            timedelta(seconds=20),
            id='timeout-not-a-number',
        ),
    ],
)
def test_environment_variable_overrides_unconvertible_javascript_value(
    config_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    js_key: str,
    js_value: Any,
    field_name: str,
    env_var: str,
    env_value: str,
    expected: Any,
) -> None:
    """A value under a JavaScript key that can't be converted is not an error when an environment variable is used."""
    _write_configuration_file(config_dir, {js_key: js_value})
    monkeypatch.setenv(env_var, env_value)

    assert getattr(Configuration(), field_name) == expected


def test_empty_environment_variable_does_not_override_unconvertible_javascript_value(
    config_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An empty environment variable sets nothing, so the value under the JavaScript key is used and fails."""
    _write_configuration_file(config_dir, {'logLevel': 'LOUD'})
    monkeypatch.setenv('CRAWLEE_LOG_LEVEL', '')

    with pytest.raises(ValidationError, match='logLevel'):
        Configuration()


def test_unconvertible_javascript_value_raises_when_another_setting_is_overridden(config_dir: Path) -> None:
    """A constructor argument for one setting doesn't hide an invalid value under the JavaScript key of another."""
    _write_configuration_file(config_dir, {'logLevel': 'LOUD'})

    with pytest.raises(ValidationError, match='logLevel'):
        Configuration(storage_dir='./other')


def test_configuration_file_prefers_python_key_to_javascript_key(config_dir: Path) -> None:
    """When the file has both keys of a setting, the Python one wins, so a shared file can differ for Python."""
    _write_configuration_file(config_dir, {'internalTimeoutMillis': 30000, 'internal_timeout': 10})

    config = Configuration()

    assert config.internal_timeout == timedelta(seconds=10)


def test_environment_variable_overrides_javascript_key(config_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A JavaScript key in the file has the same lowest priority as the other keys."""
    _write_configuration_file(config_dir, {'storageDir': './js_storage'})
    monkeypatch.setenv('CRAWLEE_STORAGE_DIR', './env')

    assert Configuration().storage_dir == './env'


@pytest.mark.skipif(sys.platform == 'win32', reason='Windows has no POSIX file permissions')
@pytest.mark.skipif(_runs_as_root(), reason='The superuser reads files regardless of permissions')
def test_configuration_file_without_read_permission_is_ignored_with_warning(
    config_dir: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A file that the process isn't allowed to read is ignored and a warning names it."""
    _write_configuration_file(config_dir, {'storage_dir': './file_storage'})
    path = config_dir / 'crawlee.json'
    path.chmod(0o000)

    with caplog.at_level(logging.WARNING, logger='crawlee.configuration'):
        config = Configuration()

    assert config.storage_dir == './storage'
    assert any(str(path) in record.getMessage() for record in caplog.records)


@pytest.mark.skipif(sys.platform == 'win32', reason='Windows has no POSIX file permissions')
@pytest.mark.skipif(_runs_as_root(), reason='The superuser enters directories regardless of permissions')
def test_inaccessible_working_directory_uses_defaults(config_dir: Path) -> None:
    """Without permission to look into the working directory, the configuration is created from the defaults."""
    _write_configuration_file(config_dir, {'storage_dir': './file_storage'})
    config_dir.chmod(0o000)

    try:
        config = Configuration()
    finally:
        # Lets pytest remove the temporary directory.
        config_dir.chmod(0o700)

    assert config.storage_dir == './storage'


@pytest.mark.skipif(sys.platform == 'win32', reason='Windows does not remove the working directory of a process')
def test_removed_working_directory_uses_defaults(config_dir: Path) -> None:
    """When the working directory no longer exists, the configuration is created from the defaults."""
    config_dir.rmdir()

    assert Configuration().storage_dir == './storage'


def test_configuration_file_follows_working_directory(
    config_dir: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Each instance reads the file in the working directory at the time it is created."""
    _write_configuration_file(config_dir, {'storage_dir': './first'})
    other_dir = tmp_path / 'other_dir'
    other_dir.mkdir()
    _write_configuration_file(other_dir, {'storage_dir': './second'})

    first = Configuration()
    monkeypatch.chdir(other_dir)
    second = Configuration()

    assert first.storage_dir == './first'
    assert second.storage_dir == './second'


def test_global_configuration_reads_file_once(config_dir: Path) -> None:
    """The global configuration reads the file when it is first created and keeps those values."""
    _write_configuration_file(config_dir, {'storage_dir': './global'})

    config = service_locator.get_configuration()
    _write_configuration_file(config_dir, {'storage_dir': './changed'})

    assert config.storage_dir == './global'
    assert service_locator.get_configuration() is config
    assert Configuration.get_global_configuration().storage_dir == './global'


def test_configuration_subclass_reads_its_fields_from_file(config_dir: Path) -> None:
    """A subclass reads its own fields from the file, while the base class ignores them."""

    class CustomConfiguration(Configuration):
        token: str | None = Field(default=None, validation_alias=AliasChoices('token', 'custom_token'))

    _write_configuration_file(config_dir, {'custom_token': 'secret-value', 'storage_dir': './subclass'})

    custom = CustomConfiguration()

    assert custom.token == 'secret-value'
    assert custom.storage_dir == './subclass'
    assert Configuration().storage_dir == './subclass'
