import asyncio

from crawlee.crawlers import PlaywrightCrawler, PlaywrightCrawlingContext


async def main() -> None:
    crawler = PlaywrightCrawler()

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        # Wait until the browser renders the quotes, then read all of them at once.
        await context.page.wait_for_selector('.quote')
        quotes = await context.page.locator('.quote .text').all_text_contents()
        context.log.info('Found %d quotes, the first is: %s', len(quotes), quotes[0])

    await crawler.run(['https://quotes.toscrape.com/js-delayed/'])


if __name__ == '__main__':
    asyncio.run(main())
