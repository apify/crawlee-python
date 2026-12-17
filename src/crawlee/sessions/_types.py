from __future__ import annotations

from typing import TYPE_CHECKING, Protocol, overload

from crawlee._utils.context import CollaboratorInterface
from crawlee._utils.docs import docs_group

if TYPE_CHECKING:
    from crawlee.proxy_configuration import ProxyInfo
    from crawlee.sessions._cookies import SessionCookies


@docs_group('Session management')
class SessionInterface(Protocol):
    """The contract between a crawler and the session it handles a request with.

    A session stands for one identity of the crawler: the cookies it sends and the proxy it uses. `Session` is the
    default implementation.
    """

    @property
    def id(self) -> str:
        """The identifier of the session, unique within its pool."""

    @property
    def cookies(self) -> SessionCookies:
        """The cookies that the requests of the session send and store."""

    @property
    def proxy_info(self) -> ProxyInfo | None:
        """The proxy that the requests of the session go through, or `None` for no proxy."""

    @property
    def is_usable(self) -> bool:
        """Whether the session can handle another request."""

    def mark_good(self) -> None:
        """Record that a request handled with the session succeeded."""

    def mark_bad(self) -> None:
        """Record that a request handled with the session failed for a reason that doesn't prove a block."""

    def retire(self) -> None:
        """Mark the session as blocked, so that it's no longer used."""


@docs_group('Session management')
class SessionPoolInterface(CollaboratorInterface, Protocol):
    """The contract between a crawler and the pool it takes its sessions from.

    `SessionPool` is the default implementation. Anything matching this contract can take its place, such as a pool
    shared between processes. An implementation is an async context manager, and a crawler refuses to run with a passed
    one that isn't entered.
    """

    @property
    def max_pool_size(self) -> int:
        """The maximum number of sessions that the pool creates.

        A crawler that opens its own HTTP client passes it as the `client_cache_size` of the client.
        """

    @overload
    async def get_session(self, session_id: None = None) -> SessionInterface: ...

    @overload
    async def get_session(self, session_id: str) -> SessionInterface | None: ...

    async def get_session(self, session_id: str | None = None) -> SessionInterface | None:
        """Get a session for a request.

        Args:
            session_id: The ID of the session that the request is bound to. Without it, the pool picks the session.

        Returns:
            The session. With `session_id`, `None` if the pool has no usable session with this ID.
        """
