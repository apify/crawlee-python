import asyncio
from contextlib import AsyncExitStack
from types import TracebackType
from typing import Self, overload

from crawlee.crawlers import BasicCrawlingContext, HttpCrawler, HttpCrawlingContext
from crawlee.errors import MissingSessionError, SessionError
from crawlee.proxy_configuration import ProxyConfiguration
from crawlee.sessions import Session, SessionPool


class EscalatingSessionPool:
    """Take sessions from the cheap pool, and the bound ones from the premium pool."""

    def __init__(self, cheap: SessionPool, premium: SessionPool) -> None:
        self.cheap = cheap
        self.premium = premium
        self._exit_stack = AsyncExitStack()

    @property
    def active(self) -> bool:
        return self.cheap.active and self.premium.active

    @property
    def max_pool_size(self) -> int:
        return self.cheap.max_pool_size + self.premium.max_pool_size

    async def __aenter__(self) -> Self:
        # A failed entry of the premium pool exits the cheap one again
        async with AsyncExitStack() as exit_stack:
            await exit_stack.enter_async_context(self.cheap)
            await exit_stack.enter_async_context(self.premium)
            self._exit_stack = exit_stack.pop_all()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        if not self.active:
            raise RuntimeError('The pool is not active.')
        await self._exit_stack.__aexit__(exc_type, exc_value, exc_traceback)

    @overload
    async def get_session(self, session_id: None = None) -> Session: ...

    @overload
    async def get_session(self, session_id: str) -> Session | None: ...

    async def get_session(self, session_id: str | None = None) -> Session | None:
        if session_id is None:
            return await self.cheap.get_session()
        # Only the escalated requests are bound, each to a premium session
        return await self.premium.get_session(session_id)


async def main() -> None:
    session_pool = EscalatingSessionPool(
        cheap=SessionPool(
            id='cheap',
            proxy_configuration=ProxyConfiguration(
                proxy_urls=['http://cheap-proxy.example.com:8000'],
            ),
        ),
        premium=SessionPool(
            id='premium',
            proxy_configuration=ProxyConfiguration(
                proxy_urls=['http://premium-proxy.example.com:8000'],
            ),
        ),
    )

    crawler = HttpCrawler(session_pool=session_pool)

    @crawler.router.default_handler
    async def handler(context: HttpCrawlingContext) -> None:
        context.log.info('Processing %s', context.request.url)

    @crawler.error_handler
    async def escalate(context: BasicCrawlingContext, error: Exception) -> None:
        # A block, or a premium session that's no longer usable
        if isinstance(error, (SessionError, MissingSessionError)):
            # The crawler retires a blocked session only after this handler, so retire
            # it first to keep the premium pool from picking it again
            if isinstance(error, SessionError):
                context.session.retire()
            premium_session = await session_pool.premium.get_session()
            context.request.session_id = premium_session.id

    async with session_pool:
        await crawler.run(['https://crawlee.dev/'])


if __name__ == '__main__':
    asyncio.run(main())
