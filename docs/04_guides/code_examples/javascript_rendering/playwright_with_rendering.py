import asyncio

from crawlee.crawlers import PlaywrightCrawler, PlaywrightCrawlingContext


async def main() -> None:
    crawler = PlaywrightCrawler()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        # The locator waits until the browser renders the first quote.
        quote = await context.page.locator('.quote .text').first.text_content()
        context.log.info('QUOTE: %s', quote)

    await crawler.run(['https://quotes.toscrape.com/scroll'])


if __name__ == '__main__':
    asyncio.run(main())
