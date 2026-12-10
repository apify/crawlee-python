import asyncio

from playwright.async_api import Route

from crawlee.crawlers import (
    PlaywrightCrawler,
    PlaywrightCrawlingContext,
    PlaywrightPreNavCrawlingContext,
)

CUSTOM_HEADERS = {'Authorization': 'Bearer my-token', 'X-Api-Key': 'my-key'}


async def main() -> None:
    crawler = PlaywrightCrawler(browser_type='firefox', max_requests_per_crawl=10)

    @crawler.pre_navigation_hook
    async def set_first_request_headers(context: PlaywrightPreNavCrawlingContext) -> None:
        # Crawlee applies the headers and the method of a request with its own route,
        # which handles the navigation request before the route of this hook.
        if context.request.headers or context.request.method != 'GET':
            raise ValueError('This hook supports only GET requests without headers.')

        page = context.page

        # Firefox adds the page headers to a request when it creates the request.
        await page.set_extra_http_headers(CUSTOM_HEADERS)

        async def remove_page_headers(route: Route) -> None:
            # The paused navigation request already has the headers. The requests created
            # from now on, including its redirects, are sent without them.
            await page.set_extra_http_headers({})
            await route.continue_()

        # The first request of a new page is its navigation request.
        await page.route('**/*', remove_page_headers, times=1)

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        # `/headers` echoes the request headers that the redirect target received.
        context.log.info(await context.response.text())

    await crawler.run(
        [
            # Neither redirect target gets the custom headers, whatever its origin is.
            'https://httpbin.org/redirect-to?url=https://httpbin.org/headers',
            'https://httpbin.org/redirect-to?url=https://www.httpbin.org/headers',
        ]
    )


if __name__ == '__main__':
    asyncio.run(main())
