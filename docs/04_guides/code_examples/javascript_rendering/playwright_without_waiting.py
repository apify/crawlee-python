import asyncio

from crawlee.crawlers import PlaywrightCrawler, PlaywrightCrawlingContext


async def main() -> None:
    crawler = PlaywrightCrawler()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        # Read all quotes right away, without waiting for them to render.
        quotes = await context.page.locator('.quote .text').all_text_contents()
        context.log.info('Found %d quotes', len(quotes))

    await crawler.run(['https://quotes.toscrape.com/js-delayed/'])


if __name__ == '__main__':
    asyncio.run(main())
