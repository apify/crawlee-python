import asyncio

# Clearcote is an external package. Install it separately.
from clearcote.async_api import launch
from typing_extensions import override

from crawlee.browsers import (
    BrowserPool,
    PlaywrightBrowserController,
    PlaywrightBrowserPlugin,
)
from crawlee.crawlers import PlaywrightCrawler, PlaywrightCrawlingContext


class ClearcotePlugin(PlaywrightBrowserPlugin):
    """Example browser plugin that uses Clearcote's patched Chromium,
    but otherwise keeps the functionality of PlaywrightBrowserPlugin.
    """

    @override
    async def new_browser(self) -> PlaywrightBrowserController:
        if not self._playwright:
            raise RuntimeError('Playwright browser plugin is not initialized.')

        # Clearcote selects its own browser binary.
        launch_options = dict(self._browser_launch_options)
        launch_options.pop('executable_path', None)

        return PlaywrightBrowserController(
            # Crawlee sets the proxy on the browser context, not on the browser.
            browser=await launch(proxy_per_context=True, **launch_options),
            max_open_pages_per_browser=1,
            # Clearcote handles fingerprints and headers at the binary level.
            header_generator=None,
        )


async def main() -> None:
    crawler = PlaywrightCrawler(
        # Limit the crawl to max requests. Remove or increase it for crawling all links.
        max_requests_per_crawl=10,
        # Custom browser pool. Gives users full control over browsers used by the crawler.
        browser_pool=BrowserPool(plugins=[ClearcotePlugin()]),
    )

    # Define the default request handler, which will be called for every request.
    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        context.log.info(f'Processing {context.request.url} ...')

        # Extract the title of each post using Playwright's API.
        titles = await context.page.locator('.athing .titleline > a').all_inner_texts()

        # Push the extracted data to the default dataset.
        await context.push_data([{'title': title} for title in titles])

        # Find a link to the next page and enqueue it if it exists.
        await context.enqueue_links(selector='.morelink')

    # Run the crawler with the initial list of URLs.
    await crawler.run(['https://news.ycombinator.com/'])


if __name__ == '__main__':
    asyncio.run(main())
