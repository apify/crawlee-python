from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING
from unittest.mock import Mock

from yarl import URL

from crawlee.crawlers import PlaywrightCrawler
from crawlee.crawlers._playwright import _playwright_crawler
from crawlee.crawlers._playwright._utils import DownloadCollector
from crawlee.errors import DownloadStartedError
from crawlee.sessions import ISession, SessionPool
from tests.integration.server import generate_file_content

if TYPE_CHECKING:
    import pytest

    from crawlee.crawlers import (
        BasicCrawlingContext,
        PlaywrightCrawlingContext,
        PlaywrightPostNavCrawlingContext,
    )

_FILE_SIZE = 2048


def _file_url(server_url: URL, name: str = 'report.bin') -> str:
    """Get the URL of a file that the browser downloads."""
    content_disposition = f'attachment; filename="{name}"'
    return str((server_url / 'file').with_query(size=_FILE_SIZE, content_disposition=content_disposition))


def _page_url(server_url: URL, body: str) -> str:
    """Get the URL of a page with the given body."""
    return str((server_url / 'echo_content').with_query(content=f'<html><body>{body}</body></html>'))


async def test_list_downloads_in_request_handler(server_url: URL) -> None:
    """Test that the downloads that the request handler starts are listed in order, with their content."""
    crawler = PlaywrightCrawler(max_request_retries=0)
    names = list[list[str]]()
    contents = list[bytes]()
    links = ''.join(f'<a id="{name}" href=\'{_file_url(server_url, name)}\'>{name}</a>' for name in ('first', 'second'))

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        names.append([download.suggested_filename for download in context.list_downloads()])

        for name in ('first', 'second'):
            async with context.page.expect_download():
                await context.page.click(f'#{name}')

        downloads = context.list_downloads()
        names.append([download.suggested_filename for download in downloads])
        contents.extend([(await download.path()).read_bytes() for download in downloads])

    await crawler.run([_page_url(server_url, links)])

    assert names == [[], ['first', 'second']]
    assert contents == [generate_file_content(_FILE_SIZE)] * 2


async def test_list_downloads_started_while_page_loads(server_url: URL) -> None:
    """Test that a download that the page starts on its own is listed in the post-navigation hook and the handler."""
    crawler = PlaywrightCrawler(max_request_retries=0)
    names = dict[str, list[str]]()
    body = f"<iframe src='{_file_url(server_url)}'></iframe>"

    @crawler.post_navigation_hook
    async def hook(context: PlaywrightPostNavCrawlingContext) -> None:
        names['hook'] = [download.suggested_filename for download in context.list_downloads()]

    @crawler.router.default_handler
    async def request_handler(context: PlaywrightCrawlingContext) -> None:
        names['handler'] = [download.suggested_filename for download in context.list_downloads()]

    await crawler.run([_page_url(server_url, body)])

    assert names == {'hook': ['report.bin'], 'handler': ['report.bin']}


async def test_navigation_that_starts_download(server_url: URL) -> None:
    """Test that a request for a file fails with an error that has the download, whose content can be read."""
    crawler = PlaywrightCrawler(max_request_retries=1)
    request_handler = Mock()
    results = list[tuple[str, str, bytes]]()

    @crawler.router.default_handler
    async def handler(context: PlaywrightCrawlingContext) -> None:
        request_handler(context.request.url)

    async def save_download(name: str, error: Exception) -> None:
        assert isinstance(error, DownloadStartedError)
        assert error.download is not None
        path = await error.download.path()
        results.append((name, error.download.suggested_filename, path.read_bytes()))

    @crawler.error_handler
    async def error_handler(_context: BasicCrawlingContext, error: Exception) -> None:
        await save_download('error_handler', error)

    @crawler.failed_request_handler
    async def failed_request_handler(_context: BasicCrawlingContext, error: Exception) -> None:
        await save_download('failed_request_handler', error)

    stats = await crawler.run([_file_url(server_url)])

    content = generate_file_content(_FILE_SIZE)
    assert stats.requests_failed == 1
    assert results == [
        ('error_handler', 'report.bin', content),
        ('failed_request_handler', 'report.bin', content),
    ]
    request_handler.assert_not_called()


async def test_navigation_that_starts_download_does_not_penalize_session(server_url: URL) -> None:
    """Test that a session with the lowest error limit stays usable after navigations that start a download."""
    sessions = list[ISession]()

    async with SessionPool(create_session_settings={'max_error_score': 1}) as session_pool:
        crawler = PlaywrightCrawler(session_pool=session_pool, max_request_retries=2)

        @crawler.router.default_handler
        async def request_handler(_context: PlaywrightCrawlingContext) -> None:
            pass

        @crawler.error_handler
        async def error_handler(context: BasicCrawlingContext, _error: Exception) -> None:
            sessions.append(context.session)

        await crawler.run([_file_url(server_url)])

        assert len(sessions) == 2
        assert all(session.is_usable for session in sessions)


async def test_navigation_that_starts_download_counts_session_use(server_url: URL) -> None:
    """Test that a session that only downloads files is replaced once it reaches its usage limit."""
    session_ids = list[str]()

    async with SessionPool(max_pool_size=1, create_session_settings={'max_usage_count': 1}) as session_pool:
        crawler = PlaywrightCrawler(session_pool=session_pool, max_request_retries=1)

        @crawler.router.default_handler
        async def request_handler(_context: PlaywrightCrawlingContext) -> None:
            pass

        async def record_session(context: BasicCrawlingContext, _error: Exception) -> None:
            session_ids.append(context.session.id)

        crawler.error_handler(record_session)
        crawler.failed_request_handler(record_session)

        await crawler.run([_file_url(server_url)])

    assert len(session_ids) == 2
    assert session_ids[0] != session_ids[1]


async def test_error_response_with_attachment_marks_session_bad(
    server_url: URL, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that an error response with an attachment header, which downloads no file, marks the session as bad."""
    monkeypatch.setattr(_playwright_crawler, '_DOWNLOAD_EVENT_TIMEOUT', timedelta(milliseconds=500))
    sessions = list[ISession]()

    async with SessionPool(create_session_settings={'max_error_score': 1}) as session_pool:
        crawler = PlaywrightCrawler(session_pool=session_pool, max_request_retries=0)

        @crawler.router.default_handler
        async def request_handler(_context: PlaywrightCrawlingContext) -> None:
            pass

        @crawler.failed_request_handler
        async def failed_request_handler(context: BasicCrawlingContext, error: Exception) -> None:
            assert isinstance(error, DownloadStartedError)
            assert error.download is None
            sessions.append(context.session)

        await crawler.run([str(URL(_file_url(server_url)).update_query(status=403))])

        [session] = sessions
        assert not session.is_usable


async def test_navigation_that_starts_download_without_event(server_url: URL, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that the error has no download when the browser does not report it in time."""
    monkeypatch.setattr(_playwright_crawler, '_DOWNLOAD_EVENT_TIMEOUT', timedelta(milliseconds=50))
    # Ignore the download event, but keep the page's other listeners.
    monkeypatch.setattr(DownloadCollector, '_handle_download', Mock())
    crawler = PlaywrightCrawler(max_request_retries=0)
    errors = list[Exception]()

    @crawler.router.default_handler
    async def request_handler(_context: PlaywrightCrawlingContext) -> None:
        pass

    @crawler.failed_request_handler
    async def failed_request_handler(_context: BasicCrawlingContext, error: Exception) -> None:
        errors.append(error)

    await crawler.run([_file_url(server_url)])

    [error] = errors
    assert isinstance(error, DownloadStartedError)
    assert error.download is None
    assert 'Download is starting' in str(error)
