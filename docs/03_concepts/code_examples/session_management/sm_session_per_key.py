import asyncio
from types import TracebackType
from typing import Self, overload
from urllib.parse import urlparse

from crawlee import Request
from crawlee.crawlers import HttpCrawler, HttpCrawlingContext
from crawlee.sessions import Session, SessionPool


class SessionPerKeyPool:
    """Create the session of a key, such as a domain, on its first use."""

    def __init__(self, pool: SessionPool) -> None:
        self.pool = pool

    @property
    def active(self) -> bool:
        return self.pool.active

    @property
    def max_pool_size(self) -> int:
        return self.pool.max_pool_size

    async def __aenter__(self) -> Self:
        await self.pool.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        await self.pool.__aexit__(exc_type, exc_value, exc_traceback)

    @overload
    async def get_session(self, session_id: None = None) -> Session: ...

    @overload
    async def get_session(self, session_id: str) -> Session | None: ...

    async def get_session(self, session_id: str | None = None) -> Session | None:
        if session_id is None:
            return await self.pool.get_session()
        try:
            # Creates the session, or replaces one that's no longer usable
            return await self.pool.add_session({'id': session_id})
        except ValueError:
            # The pool already holds a usable session with this ID, or can't build one
            session = await self.pool.get_session(session_id)
            if session is None:
                raise
            return session


async def main() -> None:
    session_pool = SessionPerKeyPool(SessionPool())

    crawler = HttpCrawler(session_pool=session_pool)

    @crawler.router.default_handler
    async def handler(context: HttpCrawlingContext) -> None:
        context.log.info('Processing %s on %s', context.request.url, context.session.id)

    urls = ['https://crawlee.dev/', 'https://apify.com/']
    # Bind every request to the session of its domain
    requests = [Request.from_url(url, session_id=urlparse(url).netloc) for url in urls]

    async with session_pool:
        await crawler.run(requests)


if __name__ == '__main__':
    asyncio.run(main())
