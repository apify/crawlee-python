from __future__ import annotations

import dataclasses
from collections.abc import MutableMapping
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Annotated, Any

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    GetPydanticSchema,
    PlainSerializer,
    WrapSerializer,
    computed_field,
)
from pydantic.alias_generators import to_camel

from crawlee._types import JsonSerializable
from crawlee._utils.urls import REDACTED_PROXY_PASSWORD, redact_proxy_url
from crawlee.proxy_configuration import ProxyInfo

from ._cookies import CookieParam
from ._session import Session

if TYPE_CHECKING:
    from pydantic import SerializerFunctionWrapHandler


def _serialize_proxy_info(proxy_info: ProxyInfo | None, handler: SerializerFunctionWrapHandler) -> Any:
    """Serialize `proxy_info` with `'**********'` in place of its password, so that the persisted state hides it."""
    if proxy_info is None:
        return handler(proxy_info)

    redacted_url = redact_proxy_url(proxy_info.url)
    redacted_password = REDACTED_PROXY_PASSWORD if proxy_info.password else ''
    return handler(dataclasses.replace(proxy_info, url=redacted_url, password=redacted_password))


class SessionModel(BaseModel):
    """Model for a Session object."""

    model_config = ConfigDict(alias_generator=to_camel, validate_by_name=True, validate_by_alias=True)

    id: str
    max_age: timedelta
    user_data: MutableMapping[str, JsonSerializable]
    max_error_score: float
    error_score_decrement: float
    created_at: datetime
    usage_count: int
    max_usage_count: int
    error_score: float
    retired: bool = False
    cookies: list[CookieParam]
    proxy_info: Annotated[ProxyInfo | None, WrapSerializer(_serialize_proxy_info)] = None


class SessionPoolModel(BaseModel):
    """Model for a SessionPool object."""

    model_config = ConfigDict(alias_generator=to_camel, validate_by_name=True, validate_by_alias=True)

    max_pool_size: int

    sessions: Annotated[
        dict[
            str,
            Annotated[
                Session, GetPydanticSchema(lambda _, handler: handler(Any))
            ],  # handler(Any) is fine - we validate manually in the BeforeValidator
        ],
        PlainSerializer(
            lambda value: [session.get_state().model_dump(by_alias=True) for session in value.values()],
            return_type=list,
        ),
        BeforeValidator(
            lambda value: {
                session.id: session
                for item in value
                if (session := Session.from_model(SessionModel.model_validate(item, by_alias=True)))
            }
        ),
    ]

    @computed_field
    @property
    def session_count(self) -> int:
        """Get the total number of sessions currently maintained in the pool."""
        return len(self.sessions)

    @computed_field
    @property
    def usable_session_count(self) -> int:
        """Get the number of sessions that are currently usable."""
        return len([session for _, session in self.sessions.items() if session.is_usable])

    @computed_field
    @property
    def retired_session_count(self) -> int:
        """Get the number of sessions that are no longer usable."""
        return self.session_count - self.usable_session_count
