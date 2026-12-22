import asyncio

from crawlee.crawlers import (
    BasicCrawlingContext,
    PlaywrightCrawler,
    PlaywrightCrawlingContext,
)
from crawlee.errors import DownloadStartedError
from crawlee.storages import sanitize_key


async def main() -> None:
    crawler = PlaywrightCrawler(
        max_requests_per_crawl=10,  # Limit the max requests per crawl.
    )

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        context.log.info('Processing %s ...', context.request.url)

        # Click the link of the first source archive, which starts a download.
        async with context.page.expect_download():
            await context.page.locator('a[href$=".tgz"]').first.click()

        # List the files that the page started to download.
        for download in context.list_downloads():
            context.log.info('The page downloads %s', download.suggested_filename)

    # The URL of a file has no page, so the request ends up in the error handlers.
    @crawler.error_handler
    async def error_handler(context: BasicCrawlingContext, error: Exception) -> None:
        if not isinstance(error, DownloadStartedError) or error.download is None:
            return

        # Wait for the download to finish. Skip another attempt if it succeeded.
        if await error.download.failure() is None:
            context.request.no_retry = True

    # This handler runs after the last attempt, so it saves the file.
    @crawler.failed_request_handler
    async def failed_request_handler(
        context: BasicCrawlingContext, error: Exception
    ) -> None:
        if not isinstance(error, DownloadStartedError) or error.download is None:
            return

        if failure := await error.download.failure():
            context.log.warning('Download of %s failed: %s', context.request.url, failure)
            return

        # Save the file to the default key-value store.
        path = await error.download.path()
        kvs = await context.get_key_value_store()
        await kvs.set_value(
            key=sanitize_key(error.download.suggested_filename),
            value=await asyncio.to_thread(path.read_bytes),
        )

    await crawler.run(
        [
            'https://www.python.org/downloads/source/',
            'https://github.com/apify/crawlee-python/archive/refs/tags/v1.0.0.zip',
        ]
    )


if __name__ == '__main__':
    asyncio.run(main())
