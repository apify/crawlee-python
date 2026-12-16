import asyncio

from crawlee.crawlers import PlaywrightCrawler, PlaywrightCrawlingContext


async def main() -> None:
    crawler = PlaywrightCrawler(
        max_requests_per_crawl=10,  # Limit the max requests per crawl.
    )

    @crawler.router.default_handler
    async def collection_handler(context: PlaywrightCrawlingContext) -> None:
        context.log.info('Processing collection %s ...', context.request.url)

        # The sorting options are buttons without a link. Click them and enqueue
        # the pages they lead to. The clicks move and restyle the buttons, so
        # this is the last thing to do with the page.
        await context.enqueue_links_by_clicking_elements(
            selector='#sort-by-selector .value-picker__choice-item',
            label='SORTED',
            limit=5,
        )

    @crawler.router.handler('SORTED')
    async def sorted_handler(context: PlaywrightCrawlingContext) -> None:
        context.log.info('Processing sorted collection %s ...', context.request.url)
        first_product = context.page.locator('.product-item__title').first
        await context.push_data(
            {
                'url': context.request.url,
                'first_product': await first_product.inner_text(),
            }
        )

    await crawler.run(
        ['https://warehouse-theme-metal.myshopify.com/collections/headphones']
    )


if __name__ == '__main__':
    asyncio.run(main())
