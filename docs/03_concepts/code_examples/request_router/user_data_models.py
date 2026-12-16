import asyncio

from pydantic import BaseModel

from crawlee import Request
from crawlee.crawlers import ParselCrawler, ParselCrawlingContext
from crawlee.router import Router


class CategoryData(BaseModel):
    category: str
    page: int = 1


class ProductData(BaseModel):
    category: str


async def main() -> None:
    router = Router[ParselCrawlingContext]()

    @router.handler('CATEGORY', user_data_model=CategoryData)
    async def category_handler(context: ParselCrawlingContext) -> None:
        # The data matches the model, and `page` has its default value.
        category = context.request.user_data['category']
        page = context.request.user_data['page']
        context.log.info('Category %s, page %s', category, page)

        # Raises `RequestValidationError` if the data doesn't match `ProductData`.
        await context.enqueue_links(
            selector='a[href*="/products/"]',
            label='PRODUCT',
            user_data={'category': category},
        )

    @router.handler('PRODUCT', user_data_model=ProductData)
    async def product_handler(context: ParselCrawlingContext) -> None:
        await context.push_data(
            {
                'url': context.request.url,
                'title': context.selector.css('title::text').get(),
                'category': context.request.user_data['category'],
            }
        )

    crawler = ParselCrawler(
        request_handler=router,
        max_requests_per_crawl=10,  # Limit the max requests per crawl.
    )

    await crawler.run(
        [
            Request.from_url(
                'https://warehouse-theme-metal.myshopify.com/collections/headphones',
                label='CATEGORY',
                user_data={'category': 'headphones'},
            ),
        ]
    )


if __name__ == '__main__':
    asyncio.run(main())
