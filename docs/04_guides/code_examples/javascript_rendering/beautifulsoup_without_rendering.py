import asyncio

from crawlee.crawlers import BeautifulSoupCrawler, BeautifulSoupCrawlingContext


async def main() -> None:
    crawler = BeautifulSoupCrawler()

    @crawler.router.default_handler
    async def request_handler(context: BeautifulSoupCrawlingContext) -> None:
        # Extract the text of the first quote on the page.
        quote = context.soup.select_one('.quote .text')
        context.log.info('QUOTE: %s', quote.text if quote else None)

    await crawler.run(['https://quotes.toscrape.com/scroll'])


if __name__ == '__main__':
    asyncio.run(main())
