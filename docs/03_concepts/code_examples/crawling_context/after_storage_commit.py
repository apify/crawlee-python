import asyncio

from crawlee.crawlers import ParselCrawler, ParselCrawlingContext
from crawlee.errors import NonRetryableError


async def main() -> None:
    crawler = ParselCrawler(max_requests_per_crawl=5)

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        state = await context.use_state({'stored_items': 0})

        # Recorded now, stored once the handler succeeds.
        await context.push_data(
            {
                'url': context.request.url,
                'title': context.selector.css('title::text').get(),
            }
        )

        def on_commit(error: Exception | None) -> None:
            # Fail the request without a retry when its item isn't stored.
            if error is not None:
                raise NonRetryableError('The item could not be stored') from error

            # Count the item only once it's stored.
            stored_items = state['stored_items']
            if isinstance(stored_items, int):
                state['stored_items'] = stored_items + 1

        context.after_storage_commit(on_commit)

        await context.enqueue_links()

    await crawler.run(['https://crawlee.dev/'])

    state = await crawler.use_state()
    print(f'Stored items: {state["stored_items"]}')


if __name__ == '__main__':
    asyncio.run(main())
