import asyncio

from pydantic import BaseModel

from crawlee import Request
from crawlee.crawlers import ParselCrawler, ParselCrawlingContext
from crawlee.router import Router


class ProductUserData(BaseModel):
    category: str
    position: int


async def main() -> None:
    router = Router[ParselCrawlingContext]()

    @router.handler('CATEGORY')
    async def category_handler(context: ParselCrawlingContext) -> None:
        category = context.selector.css('h1::text').get(default='').strip()
        links = await context.extract_links(selector='a.product-item__title')

        # Raises `RequestValidationError` if the data doesn't match `ProductUserData`
        await context.add_requests(
            [
                Request.from_url(
                    link.url,
                    label='PRODUCT',
                    user_data={'category': category, 'position': position},
                )
                for position, link in enumerate(links, start=1)
            ]
        )

    # `product` is `context.request.user_data`, parsed as `ProductUserData`
    @router.handler('PRODUCT', user_data_model=ProductUserData)
    async def product_handler(
        context: ParselCrawlingContext, product: ProductUserData
    ) -> None:
        await context.push_data(
            {
                'url': context.request.url,
                'category': product.category,
                'position': product.position,
            }
        )

    crawler = ParselCrawler(
        request_handler=router,
        max_requests_per_crawl=10,  # Limit the max requests per crawl.
    )

    await crawler.run(
        [
            Request.from_url(
                'https://warehouse-theme-metal.myshopify.com/collections/sales',
                label='CATEGORY',
            ),
        ]
    )


if __name__ == '__main__':
    asyncio.run(main())
