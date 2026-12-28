import asyncio
from datetime import timedelta
from types import TracebackType
from typing import Self, overload

from crawlee.crawlers import HttpCrawler, HttpCrawlingContext
from crawlee.errors import CriticalError
from crawlee.proxy_configuration import ProxyConfiguration
from crawlee.sessions import Session


class FixedSessionPool:
    """Hand out a fixed set of sessions, and never create or remove one."""

    def __init__(self, sessions: list[Session]) -> None:
        self._sessions = {session.id: session for session in sessions}
        self._turn = 0
        self._active = False

    @property
    def active(self) -> bool:
        return self._active

    @property
    def max_pool_size(self) -> int:
        return len(self._sessions)

    async def __aenter__(self) -> Self:
        if self._active:
            raise RuntimeError('The pool is already active.')
        self._active = True
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        if not self._active:
            raise RuntimeError('The pool is not active.')
        self._active = False

    @overload
    async def get_session(self, session_id: None = None) -> Session: ...

    @overload
    async def get_session(self, session_id: str) -> Session | None: ...

    async def get_session(self, session_id: str | None = None) -> Session | None:
        if session_id is not None:
            session = self._sessions.get(session_id)
            return session if session is not None and session.is_usable else None

        usable_sessions = [s for s in self._sessions.values() if s.is_usable]
        if not usable_sessions:
            raise CriticalError('Every session of the pool is retired.')
        self._turn += 1
        return usable_sessions[self._turn % len(usable_sessions)]

    def replace(self, session: Session) -> None:
        """Put a session in place of the one with its ID, such as after a new login."""
        self._sessions[session.id] = session


async def main() -> None:
    proxy_configuration = ProxyConfiguration(
        proxy_urls=[f'http://proxy-{index}.example.com:8000' for index in range(3)],
    )
    sessions = [
        Session(
            id=f'device-{index}',
            proxy_info=await proxy_configuration.new_proxy_info(),
            # A device lasts for the whole crawl, unless a block retires it
            max_usage_count=999_999,
            max_age=timedelta(hours=999_999),
            max_error_score=100,
        )
        for index in range(3)
    ]
    session_pool = FixedSessionPool(sessions)

    crawler = HttpCrawler(session_pool=session_pool)

    @crawler.router.default_handler
    async def handler(context: HttpCrawlingContext) -> None:
        context.log.info('Processing %s on %s', context.request.url, context.session.id)

    async with session_pool:
        await crawler.run(['https://crawlee.dev/'])


if __name__ == '__main__':
    asyncio.run(main())
