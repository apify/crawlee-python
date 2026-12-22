import asyncio

from crawlee.crawlers import ParselCrawler, ParselCrawlingContext
from crawlee.storage_backends import MemoryStorageBackend
from crawlee.storages import Dataset


async def main() -> None:
    storage_backend = MemoryStorageBackend()
    crawler = ParselCrawler(storage_backend=storage_backend)

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        # The handler runs within `crawler.run()`, so the dataset opens through the
        # crawler's storage backend.
        dataset = await Dataset.open(name='titles')
        await dataset.push_data({'title': context.selector.css('title::text').get()})

    await crawler.run(['https://crawlee.dev'])

    # Outside the crawler's methods, the global services are active again, so the
    # crawler's storage backend has to be passed explicitly.
    dataset = await Dataset.open(name='titles', storage_backend=storage_backend)
    data = await dataset.get_data()
    print(data.items)


if __name__ == '__main__':
    asyncio.run(main())
