from __future__ import annotations

from collections.abc import Callable, Coroutine
from enum import StrEnum
from typing import Annotated, Any, TypeVar

from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel

from crawlee._types import LogLevel
from crawlee._utils.docs import docs_group
from crawlee._utils.models import timedelta_secs
from crawlee._utils.system import CpuInfo, MemoryUsageInfo


@docs_group('Event data')
class Event(StrEnum):
    """Names of all possible events that can be emitted using an `EventManager`."""

    # Core events
    PERSIST_STATE = 'persistState'
    SYSTEM_INFO = 'systemInfo'
    MIGRATING = 'migrating'
    ABORTING = 'aborting'
    EXIT = 'exit'

    # Session pool events
    SESSION_RETIRED = 'sessionRetired'

    # Browser pool events
    BROWSER_LAUNCHED = 'browserLaunched'
    BROWSER_RETIRED = 'browserRetired'
    BROWSER_CLOSED = 'browserClosed'
    PAGE_CREATED = 'pageCreated'
    PAGE_CLOSED = 'pageClosed'

    # State events
    STATUS_MESSAGE = 'statusMessage'


@docs_group('Event data')
class EventPersistStateData(BaseModel):
    """Data for the persist state event."""

    model_config = ConfigDict(alias_generator=to_camel, validate_by_name=True, validate_by_alias=True)

    is_migrating: bool


@docs_group('Event data')
class EventSystemInfoData(BaseModel):
    """Data for the system info event."""

    model_config = ConfigDict(alias_generator=to_camel, validate_by_name=True, validate_by_alias=True)

    cpu_info: CpuInfo
    memory_info: MemoryUsageInfo


@docs_group('Event data')
class EventMigratingData(BaseModel):
    """Data for the migrating event."""

    model_config = ConfigDict(alias_generator=to_camel, validate_by_name=True, validate_by_alias=True)

    # The remaining time in seconds before the migration is forced and the process is killed
    # Optional because it's not present when the event handler is called manually
    time_remaining: Annotated[timedelta_secs | None, Field(alias='timeRemainingSecs')] = None


@docs_group('Event data')
class EventAbortingData(BaseModel):
    """Data for the aborting event."""

    model_config = ConfigDict(validate_by_name=True, validate_by_alias=True)


@docs_group('Event data')
class EventExitData(BaseModel):
    """Data for the exit event."""

    model_config = ConfigDict(validate_by_name=True, validate_by_alias=True)


@docs_group('Event data')
class EventStatusMessageData(BaseModel):
    """Data for the status message event.

    A crawler emits it with each periodic status message and with a terminal summary when its run finishes.
    Integrations such as the Apify SDK can forward the message to their status-reporting backend.
    """

    model_config = ConfigDict(alias_generator=to_camel, validate_by_name=True, validate_by_alias=True)

    crawler_id: str
    """The ID of the crawler that emitted the event."""

    message: str
    """A message describing the current status of the crawler."""

    is_status_message_terminal: bool | None = None
    """Whether this is the final status message of the run."""

    level: LogLevel | None = None
    """The log level the message was logged with, or `None` if it was not logged."""


EventData = (
    EventPersistStateData
    | EventSystemInfoData
    | EventMigratingData
    | EventAbortingData
    | EventExitData
    | EventStatusMessageData
)
"""A helper type for all possible event payloads"""

WrappedListener = Callable[..., Coroutine[Any, Any, None]]

TEvent = TypeVar('TEvent')
EventListener = (
    Callable[
        [TEvent],
        Coroutine[Any, Any, None] | None,
    ]
    | Callable[
        [],
        Coroutine[Any, Any, None] | None,
    ]
)
"""An event listener function - it can be both sync and async and may accept zero or one argument."""
