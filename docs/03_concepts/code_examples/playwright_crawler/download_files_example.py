import asyncio

from playwright.async_api import Error as PlaywrightError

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

    # The URL of a file has no page, so the request ends up here.
    @crawler.error_handler
    async def error_handler(context: BasicCrawlingContext, error: Exception) -> None:
        if not isinstance(error, DownloadStartedError) or error.download is None:
            return

        # Wait for the download to finish. If it fails, return, so that the request
        # is retried.
        try:
            path = await error.download.path()
        except PlaywrightError as exc:
            context.log.warning('Download of %s failed: %s', context.request.url, exc)
            return

        # Save the file to the default key-value store.
        kvs = await context.get_key_value_store()
        await kvs.set_value(
            key=sanitize_key(error.download.suggested_filename),
            value=await asyncio.to_thread(path.read_bytes),
        )

        # The file is saved, so there is no need for another attempt.
        context.request.no_retry = True

    await crawler.run(
        [
            'https://www.python.org/downloads/source/',
            'https://github.com/apify/crawlee-python/archive/refs/tags/v1.0.0.zip',
        ]
    )


if __name__ == '__main__':
    asyncio.run(main())
