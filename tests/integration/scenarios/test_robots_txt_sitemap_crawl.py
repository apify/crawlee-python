from __future__ import annotations

from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest

from crawlee._utils.robots import RobotsTxtFile
from crawlee.crawlers import ParselCrawler, ParselCrawlingContext
from crawlee.http_clients import ImpitHttpClient
from crawlee.proxy_configuration import ProxyConfiguration
from crawlee.request_loaders import SitemapRequestLoader

if TYPE_CHECKING:
    from yarl import URL

    from crawlee.proxy_configuration import ProxyInfo


@pytest.mark.parametrize(
    'use_proxy',
    [
        pytest.param(False, id='direct'),
        pytest.param(True, id='through-proxy'),
    ],
)
async def test_crawl_from_robots_txt_sitemap(site_url: URL, request: pytest.FixtureRequest, *, use_proxy: bool) -> None:
    """A crawl from the sitemap in robots.txt visits the allowed pages and skips and reports the disallowed ones."""
    proxy_info: ProxyInfo | None = request.getfixturevalue('proxy') if use_proxy else None
    proxy_configuration = ProxyConfiguration(proxy_urls=[proxy_info.url]) if proxy_info else None

    async with ImpitHttpClient() as http_client:
        robots_txt_file = await RobotsTxtFile.find(str(site_url), http_client, proxy_info=proxy_info)
        sitemap_urls = robots_txt_file.get_sitemaps(enqueue_strategy='same-hostname')
        assert sitemap_urls == [f'{site_url}sitemap.xml']

        async with SitemapRequestLoader(sitemap_urls, http_client, proxy_info=proxy_info) as sitemap_loader:
            crawler = ParselCrawler(
                http_client=http_client,
                request_manager=await sitemap_loader.to_tandem(),
                proxy_configuration=proxy_configuration,
                respect_robots_txt_file=True,
            )
            on_skipped_request = AsyncMock()
            crawler.on_skipped_request(on_skipped_request)

            @crawler.router.default_handler
            async def handler(context: ParselCrawlingContext) -> None:
                await context.push_data({'url': context.request.url})
                await context.enqueue_links()

            stats = await crawler.run()

    data = await crawler.get_data()
    visited_urls = sorted(str(item['url']) for item in data.items)
    allowed_paths = ['', 'about', 'products', 'products/1', 'products/2', 'products/3']
    assert visited_urls == [f'{site_url}{path}' for path in allowed_paths]

    # The disallowed page comes both from the sitemap and from a link on the about page.
    skipped_calls = [awaited_call.args for awaited_call in on_skipped_request.await_args_list]
    skipped_requests = {(skipped_request.url, reason) for skipped_request, reason in skipped_calls}
    assert skipped_requests == {(f'{site_url}private/terms', 'robots_txt')}

    # The broken link from the home page is the only failed request.
    assert stats.requests_succeeded == len(allowed_paths)
    assert stats.requests_failed == 1
