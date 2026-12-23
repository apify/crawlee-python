import asyncio

from crawlee.http_clients import ImpitHttpClient
from crawlee.utils import RobotsTxtFile


async def main() -> None:
    async with ImpitHttpClient() as http_client:
        # Find and load the robots.txt file of the website
        robots = await RobotsTxtFile.find('https://crawlee.dev/python/', http_client)

        # Check whether the URL may be crawled
        url = 'https://crawlee.dev/python/docs/quick-start'
        print(f'Allowed: {robots.is_allowed(url)}')
        print(f'Crawl delay: {robots.get_crawl_delay()}')

        # Collect the page URLs from the sitemaps listed in the file
        page_urls = await robots.parse_urls_from_sitemaps(
            enqueue_strategy='same-hostname'
        )
        print(f'Pages in sitemaps: {len(page_urls)}')


if __name__ == '__main__':
    asyncio.run(main())
