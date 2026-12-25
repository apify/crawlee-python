from __future__ import annotations

from unittest.mock import AsyncMock, Mock

from crawlee.crawlers import FileDownloadCrawler, FileDownloadCrawlingContext
from crawlee.http_clients import HttpResponse, IHttpClient
from crawlee.statistics import Statistics


async def test_error_snapshot_skips_body() -> None:
    """An error before the request handler doesn't read the streamed file for an error snapshot."""
    url = 'https://a.placeholder.com/file.zip'
    response = Mock(spec=HttpResponse, status_code=200, headers={}, url=url, read=AsyncMock(return_value=b'file'))
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.return_value = response
    failed_request_handler = AsyncMock()
    crawler = FileDownloadCrawler(
        stream=True,
        http_client=http_client,
        max_request_retries=0,
        statistics=Statistics.with_default_state(save_error_snapshots=True),
    )
    crawler.post_navigation_hook(AsyncMock(side_effect=RuntimeError('Arbitrary crash for testing purposes')))
    crawler.failed_request_handler(failed_request_handler)

    await crawler.run([url])

    failed_request_handler.assert_awaited_once()
    assert isinstance(failed_request_handler.await_args_list[0].args[0], FileDownloadCrawlingContext)
    response.read.assert_not_awaited()
