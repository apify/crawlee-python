import asyncio
from datetime import timedelta

from crawlee.crawlers import ParselCrawler, ParselCrawlingContext


async def main() -> None:
    # Send at most one request per second to each site, its subdomains included.
    crawler = ParselCrawler(
        same_domain_delay=timedelta(seconds=1),
        max_requests_per_crawl=20,
    )

    @crawler.router.default_handler
    async def handler(context: ParselCrawlingContext) -> None:
        context.log.info('Processing %s', context.request.url)
        await context.enqueue_links()

    await crawler.run(['https://crawlee.dev/', 'https://apify.com/'])


if __name__ == '__main__':
    asyncio.run(main())
