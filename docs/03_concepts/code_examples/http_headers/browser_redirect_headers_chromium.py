import asyncio
from typing import Any
from urllib.parse import urlsplit

from crawlee.crawlers import (
    PlaywrightCrawler,
    PlaywrightCrawlingContext,
    PlaywrightPreNavCrawlingContext,
)

CUSTOM_HEADERS = {'Authorization': 'Bearer my-token', 'X-Api-Key': 'my-key'}
DEFAULT_PORTS = {'http': 80, 'https': 443}


def get_origin(url: str) -> tuple[str, str | None, int | None]:
    parts = urlsplit(url)
    return parts.scheme, parts.hostname, parts.port or DEFAULT_PORTS.get(parts.scheme)


async def main() -> None:
    crawler = PlaywrightCrawler(browser_type='chromium', max_requests_per_crawl=10)

    @crawler.pre_navigation_hook
    async def set_same_origin_headers(context: PlaywrightPreNavCrawlingContext) -> None:
        # Crawlee applies the headers and the method of a request with its own route,
        # and Playwright then sends the headers of that route to every redirect.
        if context.request.headers or context.request.method != 'GET':
            raise ValueError('This hook supports only GET requests without headers.')

        page = context.page
        request_origin = get_origin(context.request.url)
        cdp_session = await page.context.new_cdp_session(page)

        # Chromium pauses the navigation request and each of its redirects here.
        async def continue_request(event: dict[str, Any]) -> None:
            paused_request = event['request']
            params: dict[str, Any] = {'requestId': event['requestId']}

            # Add the headers only while the navigation stays on the request's origin.
            if get_origin(paused_request['url']) == request_origin:
                headers = {**paused_request['headers'], **CUSTOM_HEADERS}
                params['headers'] = [
                    {'name': name, 'value': value} for name, value in headers.items()
                ]

            await cdp_session.send('Fetch.continueRequest', params)

        cdp_session.on('Fetch.requestPaused', continue_request)
        patterns = [{'resourceType': 'Document'}]
        await cdp_session.send('Fetch.enable', {'patterns': patterns})

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        # `/headers` echoes the request headers that the redirect target received.
        context.log.info(await context.response.text())

    await crawler.run(
        [
            # A redirect on the same origin. Its target gets the custom headers.
            'https://httpbin.org/redirect-to?url=https://httpbin.org/headers',
            # A redirect to another origin. Its target doesn't get them.
            'https://httpbin.org/redirect-to?url=https://www.httpbin.org/headers',
        ]
    )


if __name__ == '__main__':
    asyncio.run(main())
