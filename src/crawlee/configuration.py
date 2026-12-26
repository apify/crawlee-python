from __future__ import annotations

import json
from datetime import timedelta
from logging import getLogger
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, get_args

from pydantic import AliasChoices, BeforeValidator, Field, ValidationError
from pydantic_settings import BaseSettings, InitSettingsSource, PydanticBaseSettingsSource, SettingsConfigDict

from crawlee._types import LogLevel
from crawlee._utils.docs import docs_group
from crawlee._utils.models import timedelta_ms

if TYPE_CHECKING:
    from collections.abc import Callable
    from typing import Self

    from pydantic.fields import FieldInfo
    from pydantic_core import InitErrorDetails

__all__ = ['Configuration']

logger = getLogger(__name__)

_CONFIGURATION_FILE_NAME = 'crawlee.json'

_JS_FILE_KEYS = {
    'purge_on_start': 'purgeOnStart',
    'max_used_cpu_ratio': 'maxUsedCpuRatio',
    'available_memory_ratio': 'availableMemoryRatio',
    'memory_mbytes': 'memoryMbytes',
    'persist_state_interval': 'persistStateIntervalMillis',
    'internal_timeout': 'internalTimeoutMillis',
    'system_info_interval': 'systemInfoIntervalMillis',
    'default_browser_path': 'defaultBrowserPath',
    'disable_browser_sandbox': 'disableBrowserSandbox',
    'log_level': 'logLevel',
    'storage_dir': 'storageDir',
}
"""The keys that Crawlee for JavaScript reads from `crawlee.json` for the settings it shares with `Configuration`, by
field name. `headless` has the same name in both."""

_JS_LOG_LEVELS = ('OFF', 'ERROR', 'SOFT_FAIL', 'WARNING', 'INFO', 'DEBUG', 'PERF')
"""The log levels of Crawlee for JavaScript, each at the index that is its number."""

_JS_ONLY_LOG_LEVELS = {'OFF': 'CRITICAL', 'SOFT_FAIL': 'WARNING', 'PERF': 'DEBUG'}
"""The log levels that only Crawlee for JavaScript has, mapped to the nearest `LogLevel` that logs at least as much.
`PERF` logs more than any `LogLevel`, so it maps to the most verbose one."""


@docs_group('Configuration')
class Configuration(BaseSettings):
    """Configuration settings for the Crawlee project.

    This class stores common configurable parameters for Crawlee. Default values are provided for all settings,
    so typically, no adjustments are necessary. However, you may modify settings for specific use cases,
    such as changing the default storage directory, the default storage IDs, the timeout for internal
    operations, and more.

    Settings can also be configured via environment variables, prefixed with `CRAWLEE_`. Empty ones are ignored.

    Settings can also be read from a `crawlee.json` file in the current working directory. Its keys are the same names
    the constructor accepts. Each value is resolved in this order: a constructor argument, an environment variable, the
    `crawlee.json` file, the default value. Keys that don't name a setting are ignored, and a file that can't be read
    or parsed as a JSON object is ignored with a warning.

    The file can be shared with a Crawlee for JavaScript project. The settings both versions have are also read from
    their JavaScript keys, such as `storageDir`, `persistStateIntervalMillis` or `logLevel`, with the values that
    JavaScript gives them: `internalTimeoutMillis` is in milliseconds, and `logLevel` can be a number or a level that
    only JavaScript has, which becomes the nearest level of Python. A value of these keys that can't be converted raises
    a `ValidationError`, unless a constructor argument or an environment variable sets the same setting.

    Instances are immutable, and assigning to a setting raises a `ValidationError`. To change a setting, pass the value
    to the constructor. `model_copy(update=...)` also creates a modified copy, but it takes field names, not aliases,
    and doesn't validate the values.
    """

    # TODO: https://github.com/pydantic/pydantic-settings/issues/706
    # Use `SettingsConfigDict(validate_by_name=True, validate_by_alias=True)` when issue is resolved.
    model_config = SettingsConfigDict(populate_by_name=True, env_ignore_empty=True, frozen=True)

    internal_timeout: Annotated[timedelta | None, Field(alias='crawlee_internal_timeout')] = None
    """Timeout for the internal asynchronous operations."""

    default_browser_path: Annotated[
        str | None,
        Field(
            validation_alias=AliasChoices(
                'apify_default_browser_path',
                'crawlee_default_browser_path',
            )
        ),
    ] = None
    """Specifies the path to the browser executable. Currently primarily for Playwright-based features. This option
    is passed directly to Playwright's `browser_type.launch` method as `executable_path` argument. For more details,
    refer to the Playwright documentation:
    https://playwright.dev/docs/api/class-browsertype#browser-type-launch.
    """

    disable_browser_sandbox: Annotated[
        bool,
        Field(
            validation_alias=AliasChoices(
                'apify_disable_browser_sandbox',
                'crawlee_disable_browser_sandbox',
            )
        ),
    ] = False
    """Disables the sandbox for the browser. Currently primarily for Playwright-based features. This option
    is passed directly to Playwright's `browser_type.launch` method as `chromium_sandbox`. For more details,
    refer to the Playwright documentation:
    https://playwright.dev/docs/api/class-browsertype#browser-type-launch."""

    log_level: Annotated[
        LogLevel,
        Field(
            validation_alias=AliasChoices(
                'apify_log_level',
                'crawlee_log_level',
            )
        ),
        BeforeValidator(lambda value: str(value).upper()),
    ] = 'INFO'
    """The logging level."""

    purge_on_start: Annotated[
        bool,
        Field(
            validation_alias=AliasChoices(
                'apify_purge_on_start',
                'crawlee_purge_on_start',
            )
        ),
    ] = True
    """Whether to purge the storage on the start. This option is utilized by the storage backends."""

    persist_state_interval: Annotated[
        timedelta_ms,
        Field(
            validation_alias=AliasChoices(
                'apify_persist_state_interval_millis',
                'crawlee_persist_state_interval_millis',
            )
        ),
    ] = timedelta(minutes=1)
    """Interval at which `PersistState` events are emitted. This option is utilized by the `EventManager`."""

    system_info_interval: Annotated[
        timedelta_ms,
        Field(
            validation_alias=AliasChoices(
                'apify_system_info_interval_millis',
                'crawlee_system_info_interval_millis',
            )
        ),
    ] = timedelta(seconds=1)
    """Interval at which `SystemInfo` events are emitted. The event represents the current status of the system.
    This option is utilized by the `LocalEventManager`."""

    max_used_cpu_ratio: Annotated[
        float,
        Field(
            validation_alias=AliasChoices(
                'apify_max_used_cpu_ratio',
                'crawlee_max_used_cpu_ratio',
            ),
            gt=0.0,
            le=1.0,
        ),
    ] = 0.95
    """The CPU usage ratio above which a snapshot of the `CpuLoadSignal` counts as overloaded."""

    max_used_memory_ratio: Annotated[
        float,
        Field(
            validation_alias=AliasChoices(
                'apify_max_used_memory_ratio',
                'crawlee_max_used_memory_ratio',
            ),
            gt=0.0,
            le=1.0,
        ),
    ] = 0.9
    """The share of the memory budget above which a snapshot of the `MemoryLoadSignal` counts as overloaded."""

    max_event_loop_delay: Annotated[
        timedelta_ms,
        Field(
            validation_alias=AliasChoices(
                'apify_max_event_loop_delay_millis',
                'crawlee_max_event_loop_delay_millis',
            )
        ),
    ] = timedelta(milliseconds=50)
    """The event loop delay above which a snapshot of the `EventLoopLoadSignal` counts as overloaded."""

    max_client_errors: Annotated[
        int,
        Field(
            validation_alias=AliasChoices(
                'apify_max_client_errors',
                'crawlee_max_client_errors',
            )
        ),
    ] = 3
    """The number of new rate-limit errors (HTTP 429) between two snapshots of the `StorageBackendLoadSignal` above
    which the later snapshot counts as overloaded."""

    memory_mbytes: Annotated[
        int | None,
        Field(
            validation_alias=AliasChoices(
                'actor_memory_mbytes',
                'apify_memory_mbytes',
                'crawlee_memory_mbytes',
            )
        ),
    ] = None
    """The maximum used memory in megabytes. This option is utilized by the `MemoryLoadSignal`."""

    available_memory_ratio: Annotated[
        float,
        Field(
            validation_alias=AliasChoices(
                'apify_available_memory_ratio',
                'crawlee_available_memory_ratio',
            ),
            gt=0.0,
            le=1.0,
        ),
    ] = 0.25
    """The maximum proportion of the memory available to this process to use, which is the memory limit where one
    applies. If `memory_mbytes` is not provided, this ratio is used to calculate the maximum memory. This option is
    utilized by the `MemoryLoadSignal` and supports the dynamic system memory scaling."""

    storage_dir: Annotated[
        str,
        Field(
            validation_alias=AliasChoices(
                'apify_local_storage_dir',
                'crawlee_storage_dir',
            ),
        ),
    ] = './storage'
    """The path to the storage directory. This option is utilized by the storage backends."""

    headless: Annotated[
        bool,
        Field(
            validation_alias=AliasChoices(
                'apify_headless',
                'crawlee_headless',
            )
        ),
    ] = True
    """Whether to run the browser in headless mode. Currently primarily for Playwright-based features. This option
    is passed directly to Playwright's `browser_type.launch` method as `headless`. For more details,
    refer to the Playwright documentation:
    https://playwright.dev/docs/api/class-browsertype#browser-type-launch.
    """

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Add the `crawlee.json` file as the source with the lowest priority."""
        return (
            init_settings,
            env_settings,
            dotenv_settings,
            file_secret_settings,
            _ConfigurationFileSettingsSource(settings_cls),
        )

    @classmethod
    def get_global_configuration(cls) -> Self:
        """Retrieve the global instance of the configuration.

        Within the methods of a crawler, it's the crawler's configuration. Mostly for the backwards compatibility. It is
        recommended to use the `service_locator.get_configuration()` instead.
        """
        # Import here to avoid circular imports.
        from crawlee import service_locator  # noqa: PLC0415

        config = service_locator.get_configuration()

        if not isinstance(config, cls):
            raise TypeError(f'Requested global configuration object of type {cls}, but {config.__class__} was found')

        return config


class _ConfigurationFileSettingsSource(InitSettingsSource):
    """Settings source that reads the `crawlee.json` file from the current working directory.

    The file is read each time a configuration is created, so its location follows the working directory at that
    moment. Only the keys that name a field of the settings class are kept, so the file can hold settings for other
    tools or for subclasses of `Configuration`.
    """

    def __init__(self, settings_cls: type[BaseSettings]) -> None:
        file_data = _read_configuration_file()
        values, self._js_values = _select_field_values(settings_cls, file_data)
        super().__init__(settings_cls, values)

    def __call__(self) -> dict[str, Any]:
        """Return the values of the file, with those under JavaScript keys converted to what their fields expect.

        A value under a JavaScript key is left out when a source of a higher priority sets its field, so it's
        converted, and can fail, only when it would be used.

        Raises:
            ValidationError: If a value under a JavaScript key is used and can't be converted.
        """
        values = dict(super().__call__())
        keys_set_by_other_sources = {key.lower() for key in self.current_state}

        for field_name, js_value in self._js_values.items():
            input_names = _get_input_names(field_name, self.settings_cls.model_fields[field_name])
            is_overridden = any(name.lower() in keys_set_by_other_sources for name in input_names)

            if not is_overridden:
                values[input_names[0]] = _convert_js_value(self.settings_cls, field_name, js_value)

        return values


def _read_configuration_file() -> dict[str, Any]:
    """Read `crawlee.json` from the current working directory and return its top-level object.

    Returns an empty dict when the file doesn't exist or can't be used.
    """
    try:
        path = Path.cwd() / _CONFIGURATION_FILE_NAME
        is_file = path.is_file()
    except OSError:
        # The working directory was removed, or the process has no access to it, so there is no file it could read.
        return {}

    if not is_file:
        return {}

    try:
        # The `utf-8-sig` codec also accepts a leading byte order mark, which some Windows tools write.
        content = path.read_text(encoding='utf-8-sig')
        data = json.loads(content)
    except (OSError, ValueError) as exc:
        logger.warning('Ignoring the configuration file %s, it could not be read as JSON: %s', path, exc)
        return {}

    if not isinstance(data, dict):
        logger.warning('Ignoring the configuration file %s, it does not contain a JSON object.', path)
        return {}

    return data


def _select_field_values(
    settings_cls: type[BaseSettings], data: dict[str, Any]
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return the values in `data` whose keys name a field of the settings class.

    A key names a field when it matches the field name, one of its aliases, or the key that Crawlee for JavaScript
    gives the setting, ignoring letter case. When several keys name the same field, the alias listed first wins, then
    the field name, and the JavaScript key comes last.

    Returns:
        The values under the field names and aliases, and the values under the JavaScript keys. The keys of the first
        dict are the first alias of each field, or its name if it has no alias, so they match regardless of
        `populate_by_name`. The keys of the second dict are field names, and its values are as the file has them.
    """
    values_by_key = {key.lower(): value for key, value in data.items()}
    selected = dict[str, Any]()
    js_values = dict[str, Any]()

    for field_name, field_info in settings_cls.model_fields.items():
        input_names = _get_input_names(field_name, field_info)
        matched_name = next((name for name in input_names if name.lower() in values_by_key), None)

        if matched_name is not None:
            selected[input_names[0]] = values_by_key[matched_name.lower()]
            continue

        js_key = _JS_FILE_KEYS.get(field_name)
        if js_key is not None and js_key.lower() in values_by_key:
            js_values[field_name] = values_by_key[js_key.lower()]

    return selected, js_values


def _convert_js_value(settings_cls: type[BaseSettings], field_name: str, value: Any) -> Any:
    """Convert a value under the JavaScript key of a field to what the field expects.

    Raises:
        ValidationError: If the value can't be converted. Its location is the JavaScript key.
    """
    convert = _JS_FILE_VALUE_CONVERTERS.get(field_name)
    if convert is None:
        return value

    try:
        return convert(value)
    except ValueError as exc:
        error: InitErrorDetails = {
            'type': 'value_error',
            'loc': (_JS_FILE_KEYS[field_name],),
            'input': value,
            'ctx': {'error': exc},
        }
        raise ValidationError.from_exception_data(settings_cls.__name__, [error]) from None


def _get_input_names(field_name: str, field_info: FieldInfo) -> list[str]:
    """Return the string aliases of a field in order of preference, followed by its name."""
    names = list[str]()

    if field_info.alias is not None:
        names.append(field_info.alias)

    validation_alias = field_info.validation_alias
    if isinstance(validation_alias, str):
        names.append(validation_alias)
    elif isinstance(validation_alias, AliasChoices):
        names.extend(choice for choice in validation_alias.choices if isinstance(choice, str))

    names.append(field_name)
    return names


def _convert_js_millis(value: Any) -> timedelta:
    """Convert a number of milliseconds, which may be a string as in Crawlee for JavaScript, to a `timedelta`."""
    # `float()` would read a boolean as 0 or 1.
    number: Any = None if isinstance(value, bool) else value

    try:
        return timedelta(milliseconds=float(number))
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f'{value!r} is not a number of milliseconds') from None


def _convert_js_log_level(value: Any) -> str:
    """Convert a log level of Crawlee for JavaScript, given by its name or number, to the nearest `LogLevel`."""
    level = str(value).upper()

    if level.isdecimal() and int(level) < len(_JS_LOG_LEVELS):
        level = _JS_LOG_LEVELS[int(level)]

    level = _JS_ONLY_LOG_LEVELS.get(level, level)

    if level not in get_args(LogLevel):
        raise ValueError(f'{value!r} is not a log level')

    return level


_JS_FILE_VALUE_CONVERTERS: dict[str, Callable[[Any], Any]] = {
    'persist_state_interval': _convert_js_millis,
    'internal_timeout': _convert_js_millis,
    'system_info_interval': _convert_js_millis,
    'log_level': _convert_js_log_level,
}
"""Converters of the values under the keys of `_JS_FILE_KEYS` whose format differs from what the field takes."""
