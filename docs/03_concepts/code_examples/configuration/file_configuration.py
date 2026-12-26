import asyncio

from crawlee import service_locator
from crawlee.crawlers import ParselCrawler, ParselCrawlingContext


async def main() -> None:
    # The crawler creates the global configuration, which reads `crawlee.json`
    # from the current working directory.
    crawler = ParselCrawler(max_requests_per_crawl=1)

    configuration = service_locator.get_configuration()
    print(f'Storage directory: {configuration.storage_dir}')
    print(f'Purge on start: {configuration.purge_on_start}')

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        context.log.info('Processing %s ...', context.request.url)
        await context.push_data({'title': context.selector.css('title::text').get()})

    await crawler.run(['https://crawlee.dev'])


if __name__ == '__main__':
    asyncio.run(main())
