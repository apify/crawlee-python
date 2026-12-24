from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, Mock, call

import pytest

from crawlee.crawlers import FileDownloadCrawler, FileDownloadCrawlingContext
from tests.integration.server import generate_file_content

if TYPE_CHECKING:
    from yarl import URL

    from crawlee.crawlers import HttpCrawlingContext
    from crawlee.http_clients._base import BaseHttpClient

FILE_SIZE = 256 * 1024
CHUNK_SIZE = 16 * 1024


async def test_read_file(server_url: URL, http_client: BaseHttpClient) -> None:
    """The whole file is read into memory."""
    crawler = FileDownloadCrawler(http_client=http_client)
    handler_call = Mock()

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        handler_call(
            content_type=context.http_response.headers.get('content-type'),
            body=await context.http_response.read(),
        )

    stats = await crawler.run([str(server_url.with_path('file').with_query(size=FILE_SIZE))])

    assert stats.requests_failed == 0
    assert stats.requests_succeeded == 1
    handler_call.assert_called_once()
    assert handler_call.call_args.kwargs['content_type'] == 'application/octet-stream'
    assert handler_call.call_args.kwargs['body'] == generate_file_content(FILE_SIZE)


async def test_stream_file(server_url: URL, http_client: BaseHttpClient) -> None:
    """The body is read in chunks, with metadata available before consumption."""
    crawler = FileDownloadCrawler(stream=True, http_client=http_client)
    handler_call = Mock()

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        # Metadata is passed before the body argument, so it is read before the stream is consumed.
        handler_call(
            status_code=context.http_response.status_code,
            content_type=context.http_response.headers.get('content-type'),
            content_length=context.http_response.headers.get('content-length'),
            body=b''.join([chunk async for chunk in context.http_response.read_stream()]),
        )

    stats = await crawler.run([str(server_url.with_path('file').with_query(size=FILE_SIZE, chunk_size=CHUNK_SIZE))])

    assert stats.requests_failed == 0
    assert stats.requests_succeeded == 1
    handler_call.assert_called_once()
    assert handler_call.call_args.kwargs['status_code'] == 200
    assert handler_call.call_args.kwargs['content_type'] == 'application/octet-stream'
    assert handler_call.call_args.kwargs['content_length'] == str(FILE_SIZE)
    assert handler_call.call_args.kwargs['body'] == generate_file_content(FILE_SIZE)


async def test_slow_download(server_url: URL) -> None:
    """Chunked responses with pauses between chunks download fully."""
    crawler = FileDownloadCrawler(stream=True)
    handler_call = Mock()

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        handler_call(body=b''.join([chunk async for chunk in context.http_response.read_stream()]))

    url = server_url.with_path('file').with_query(size=8 * 1024, chunk_size=1024, throttle=0.2)
    stats = await crawler.run([str(url)])

    assert stats.requests_failed == 0
    handler_call.assert_called_once()
    assert handler_call.call_args.kwargs['body'] == generate_file_content(8 * 1024)


async def test_unconsumed_body(server_url: URL, http_client: BaseHttpClient) -> None:
    """A handler that never reads the body finishes cleanly instead of hanging."""
    crawler = FileDownloadCrawler(stream=True, http_client=http_client)
    handler_call = Mock()

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        handler_call(status_code=context.http_response.status_code)

    stats = await crawler.run([str(server_url.with_path('file').with_query(size=FILE_SIZE))])

    assert stats.requests_failed == 0
    assert stats.requests_succeeded == 1
    handler_call.assert_called_once()
    assert handler_call.call_args.kwargs['status_code'] == 200


async def test_partially_consumed_body(server_url: URL, http_client: BaseHttpClient) -> None:
    """A handler that stops reading early finishes without a retry."""
    crawler = FileDownloadCrawler(stream=True, http_client=http_client)
    handler_call = Mock()

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        handler_call()
        async for _ in context.http_response.read_stream():
            break

    stats = await crawler.run([str(server_url.with_path('file').with_query(size=FILE_SIZE, chunk_size=CHUNK_SIZE))])

    assert stats.requests_failed == 0
    assert stats.requests_succeeded == 1
    handler_call.assert_called_once()


async def test_stream_extension_reaches_body(server_url: URL, http_client: BaseHttpClient) -> None:
    """A handler that extends its timeout can stream a body that arrives after both timeouts."""
    crawler = FileDownloadCrawler(
        stream=True,
        http_client=http_client,
        # The handler can extend the budget only after the response headers arrive, so the budget leaves room for a
        # slow connection on a loaded runner. The body takes 4 seconds, which is still longer than both timeouts.
        navigation_timeout=timedelta(seconds=3),
        request_handler_timeout=timedelta(seconds=0.5),
        max_request_retries=0,
    )
    handler_call = Mock()

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        await context.extend_timeout(timedelta(seconds=10))
        handler_call(body=b''.join([chunk async for chunk in context.http_response.read_stream()]))

    # `curl_cffi` returns the response only with the first chunk of the body, so it arrives within the timeout.
    stats = await crawler.run([str((server_url / 'slow_body').with_query(chunks=8, delay=0.5))])

    assert stats.requests_succeeded == 1
    handler_call.assert_called_once_with(body=b'x' * 8)


async def test_stream_body_bounded_by_handler(server_url: URL, http_client: BaseHttpClient) -> None:
    """A streamed body counts towards the request handler timeout, not the navigation timeout."""
    crawler = FileDownloadCrawler(
        stream=True,
        http_client=http_client,
        navigation_timeout=timedelta(seconds=1),
        request_handler_timeout=timedelta(seconds=2),
        max_request_retries=0,
    )
    handler_call = Mock()
    failed_request_handler = AsyncMock()
    crawler.failed_request_handler(failed_request_handler)

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        handler_call(body=b''.join([chunk async for chunk in context.http_response.read_stream()]))

    await crawler.run([str((server_url / 'slow_body').with_query(chunks=8, delay=0.5))])

    handler_call.assert_not_called()
    failed_request_handler.assert_called_once()
    assert 'Request handler timed out' in str(failed_request_handler.call_args.args[1])


async def test_retry_failed_download(server_url: URL, http_client: BaseHttpClient) -> None:
    """A mid-stream failure retries and gets a fresh, complete response."""
    crawler = FileDownloadCrawler(stream=True, http_client=http_client, max_request_retries=1)
    handler_call = Mock()

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        stream = context.http_response.read_stream()
        # Fail mid-stream on the first attempt, then read the full body on the retry.
        if handler_call.call_count == 0:
            await anext(stream)
            handler_call(body=None)
            raise RuntimeError('Simulated handler failure')
        handler_call(body=b''.join([chunk async for chunk in stream]))

    stats = await crawler.run([str(server_url.with_path('file').with_query(size=FILE_SIZE, chunk_size=CHUNK_SIZE))])

    assert stats.requests_failed == 0
    assert stats.requests_succeeded == 1
    assert handler_call.call_count == 2
    assert handler_call.call_args.kwargs['body'] == generate_file_content(FILE_SIZE)


@pytest.mark.parametrize('stream', [pytest.param(False, id='buffered'), pytest.param(True, id='stream')])
async def test_error_status_code(server_url: URL, *, stream: bool) -> None:
    """An error status code fails the request without calling the handler."""
    handler = AsyncMock()
    crawler = FileDownloadCrawler(stream=stream, max_request_retries=0, request_handler=handler)

    stats = await crawler.run([str(server_url / 'status/404')])

    assert stats.requests_failed == 1
    handler.assert_not_called()


@pytest.mark.parametrize(
    'stream',
    [
        pytest.param(False, id='buffered'),
        pytest.param(True, id='stream'),
    ],
)
async def test_loaded_url_after_redirect(server_url: URL, *, stream: bool) -> None:
    """Test that `loaded_url` of a redirected request is the URL the file was downloaded from."""
    crawler = FileDownloadCrawler(stream=stream)
    handler_call = Mock()

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        handler_call(loaded_url=context.request.loaded_url)

    file_url = str(server_url.with_path('file').with_query(size=1024))
    stats = await crawler.run([str(server_url.with_path('redirect').with_query(url=file_url))])

    assert stats.requests_failed == 0
    handler_call.assert_called_once_with(loaded_url=file_url)


@pytest.mark.parametrize(
    'content_type',
    [
        pytest.param('application/pdf', id='pdf'),
        pytest.param('image/png', id='png'),
        pytest.param('video/mp4', id='mp4'),
    ],
)
async def test_any_content_type(server_url: URL, content_type: str) -> None:
    """Any content type is downloaded as-is."""
    crawler = FileDownloadCrawler()
    handler_call = Mock()

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        handler_call(
            content_type=context.http_response.headers.get('content-type'),
            body=await context.http_response.read(),
        )

    stats = await crawler.run([str(server_url.with_path('file').with_query(size=1024, content_type=content_type))])

    assert stats.requests_failed == 0
    handler_call.assert_called_once()
    assert handler_call.call_args.kwargs['content_type'] == content_type
    assert handler_call.call_args.kwargs['body'] == generate_file_content(1024)


async def test_navigation_hooks(server_url: URL) -> None:
    """Navigation hooks run around a streamed request, before the handler."""
    crawler = FileDownloadCrawler(stream=True)
    tracker = Mock()

    @crawler.pre_navigation_hook
    async def pre_nav_hook(_context: object) -> None:
        tracker('pre_navigation')

    @crawler.post_navigation_hook
    async def post_nav_hook(context: HttpCrawlingContext) -> None:
        # The streamed response is already open when post-navigation hooks run.
        tracker('post_navigation', context.http_response.status_code)

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        tracker('handler')
        async for _ in context.http_response.read_stream():
            pass

    stats = await crawler.run([str(server_url.with_path('file').with_query(size=1024))])

    assert stats.requests_failed == 0
    assert tracker.mock_calls == [
        call('pre_navigation'),
        call('post_navigation', 200),
        call('handler'),
    ]


@pytest.mark.parametrize(
    ('content_disposition', 'path', 'expected'),
    [
        pytest.param(None, 'file/report.pdf', 'report.pdf', id='from-url'),
        pytest.param('attachment; filename="report.pdf"', 'file', 'report.pdf', id='from-header'),
        pytest.param(
            "attachment; filename*=UTF-8''..%2F%C5%BElu%C5%A5.pdf",
            'file',
            '\u017elu\u0165.pdf',
            id='from-extended-header',
        ),
        pytest.param(None, 'file/..%2F..%2Fsecret.txt', 'secret.txt', id='url-traversal'),
    ],
)
async def test_suggested_filename(
    server_url: URL, http_client: BaseHttpClient, content_disposition: str | None, path: str, expected: str
) -> None:
    """The context has a safe file name from the `Content-Disposition` header or the URL."""
    crawler = FileDownloadCrawler(stream=True, http_client=http_client)
    handler_call = Mock()

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        handler_call(suggested_filename=context.suggested_filename)

    query = {'size': 1024}
    if content_disposition is not None:
        query['content_disposition'] = content_disposition
    url = server_url.with_path(path, encoded=True).with_query(query)
    stats = await crawler.run([str(url)])

    assert stats.requests_failed == 0
    handler_call.assert_called_once_with(suggested_filename=expected)


async def test_suggested_filename_after_redirect(server_url: URL) -> None:
    """The file name comes from the final URL after redirects."""
    crawler = FileDownloadCrawler()
    handler_call = Mock()

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        handler_call(suggested_filename=context.suggested_filename)

    target_url = server_url.with_path('file/report.pdf').with_query(size=1024)
    stats = await crawler.run([str(server_url.with_path('redirect').with_query(url=str(target_url)))])

    assert stats.requests_failed == 0
    handler_call.assert_called_once_with(suggested_filename='report.pdf')


@pytest.mark.parametrize(
    ('ignore_tls_errors', 'expected_handled'),
    [
        pytest.param(False, False, id='verified'),
        pytest.param(True, True, id='ignored'),
    ],
)
async def test_ignore_tls_errors(
    *, http_client: BaseHttpClient, https_server_url: URL, ignore_tls_errors: bool, expected_handled: bool
) -> None:
    """Test that a self-signed certificate fails the download, unless the crawler has `ignore_tls_errors`."""
    crawler = FileDownloadCrawler(http_client=http_client, ignore_tls_errors=ignore_tls_errors, max_request_retries=0)
    handler_call = Mock()

    @crawler.router.default_handler
    async def request_handler(context: FileDownloadCrawlingContext) -> None:
        handler_call(size=len(await context.http_response.read()))

    stats = await crawler.run([str(https_server_url.with_path('file').with_query(size=FILE_SIZE))])

    assert handler_call.call_args_list == ([call(size=FILE_SIZE)] if expected_handled else [])
    assert stats.requests_failed == int(not expected_handled)
