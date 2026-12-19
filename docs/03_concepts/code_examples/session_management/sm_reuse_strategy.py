import asyncio

from crawlee.crawlers import ParselCrawler, ParselCrawlingContext
from crawlee.sessions import SessionPool


async def main() -> None:
    # Keep using one session until it's no longer usable, for example after a block.
    session_pool = SessionPool(session_reuse_strategy='use-until-failure')

    crawler = ParselCrawler(session_pool=session_pool)

    @crawler.router.default_handler
    async def default_handler(context: ParselCrawlingContext) -> None:
        context.log.info(
            'Processing %s with session %s', context.request.url, context.session.id
        )

    async with session_pool:
        await crawler.run(['https://crawlee.dev/', 'https://crawlee.dev/python/'])


if __name__ == '__main__':
    asyncio.run(main())
