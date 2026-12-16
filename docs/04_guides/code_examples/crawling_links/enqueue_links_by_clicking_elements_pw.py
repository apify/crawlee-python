import asyncio

from crawlee.crawlers import PlaywrightCrawler, PlaywrightCrawlingContext


async def main() -> None:
    crawler = PlaywrightCrawler(
        max_requests_per_crawl=10,  # Limit the max requests per crawl.
    )

    @crawler.router.default_handler
    async def category_handler(context: PlaywrightCrawlingContext) -> None:
        context.log.info('Processing category %s ...', context.request.url)

        # Click the products and enqueue the pages they lead to. The page itself
        # stays open, so this is the last thing to do with it.
        await context.enqueue_links_by_clicking_elements(
            selector='.product-item__title',
            label='PRODUCT',
            limit=5,
        )

    @crawler.router.handler('PRODUCT')
    async def product_handler(context: PlaywrightCrawlingContext) -> None:
        context.log.info('Processing product %s ...', context.request.url)
        await context.push_data(
            {'url': context.request.url, 'title': await context.page.title()}
        )

    await crawler.run(
        ['https://warehouse-theme-metal.myshopify.com/collections/headphones']
    )


if __name__ == '__main__':
    asyncio.run(main())
