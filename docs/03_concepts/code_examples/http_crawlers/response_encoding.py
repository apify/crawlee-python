import asyncio

from crawlee.crawlers import ParselCrawler, ParselCrawlingContext


async def main() -> None:
    crawler = ParselCrawler(
        # Read the pages that declare no encoding as windows-1251.
        suggest_response_encoding='windows-1251',
        max_requests_per_crawl=10,
    )

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        title = context.selector.css('title::text').get()
        context.log.info('Title of %s: %s', context.request.url, title)

    await crawler.run(['https://crawlee.dev/'])


if __name__ == '__main__':
    asyncio.run(main())
