from __future__ import annotations

import logging
import re
from unittest.mock import Mock

import pytest

from crawlee.errors import HttpStatusCodeError
from crawlee.http_clients._base import HttpResponse
from crawlee.request_loaders import RequestList, requests_from_url
from crawlee.storages import RequestQueue
from tests._utils import PlainHttpClient

LIST_URL = 'https://placeholder.com/urls.txt'


def make_client(body: bytes, status_code: int = 200) -> PlainHttpClient:
    """Create an HTTP client that answers each request with the given response."""
    response = Mock(spec=HttpResponse, status_code=status_code)
    response.read.return_value = body
    response.__aenter__ = HttpResponse.__aenter__
    response.__aexit__ = HttpResponse.__aexit__
    client = PlainHttpClient()
    client.send.return_value = response
    return client


@pytest.mark.parametrize(
    ('body', 'expected'),
    [
        pytest.param(
            b'https://a.placeholder.com\nhttp://b.placeholder.com/x?y=1&z=2#w\n',
            ['https://a.placeholder.com', 'http://b.placeholder.com/x?y=1&z=2#w'],
            id='text',
        ),
        pytest.param(
            b'"name","url"\r\n"a","https://a.placeholder.com/1"\r\n"b","https://b.placeholder.com/2"\r\n',
            ['https://a.placeholder.com/1', 'https://b.placeholder.com/2'],
            id='quoted-csv',
        ),
        pytest.param(
            b'https://a.placeholder.com/1,https://b.placeholder.com/2',
            ['https://a.placeholder.com/1', 'https://b.placeholder.com/2'],
            id='one-line-csv',
        ),
        pytest.param(
            b'https://m.placeholder.com/1 https://placeholder.com?y=1 https://placeholder.xn--p1ai/2',
            ['https://m.placeholder.com/1', 'https://placeholder.com?y=1', 'https://placeholder.xn--p1ai/2'],
            id='unusual-hosts',
        ),
        pytest.param(b'\xef\xbb\xbfhttps://a.placeholder.com', ['https://a.placeholder.com'], id='byte-order-mark'),
        pytest.param(b'\xff https://a.placeholder.com', ['https://a.placeholder.com'], id='invalid-utf-8'),
    ],
)
async def test_extracts_urls(body: bytes, expected: list[str]) -> None:
    """All URLs of the list are extracted in their order, up to the first comma."""
    requests = [request async for request in requests_from_url(LIST_URL, make_client(body))]

    assert [request.url for request in requests] == expected


async def test_extracts_whole_matches_of_custom_regex() -> None:
    """A custom regex selects the URLs line by line, and its groups don't change the extracted URL."""
    client = make_client(b'https://placeholder.com/a/1\nhttps://placeholder.com/b/2\nhttps://placeholder.com/a/3,4\n')
    regex = re.compile(r'https://placeholder\.com/(a)/.+')

    requests = [request async for request in requests_from_url(LIST_URL, client, regex=regex)]

    assert [request.url for request in requests] == ['https://placeholder.com/a/1', 'https://placeholder.com/a/3,4']


async def test_applies_request_options() -> None:
    """The options apply to each request, which gets its own copy of the user data, and not to the download."""
    client = make_client(b'https://placeholder.com/1\nhttps://placeholder.com/1\n')
    user_data = {'nested': {'n': 1}}

    first, second = [
        request
        async for request in requests_from_url(
            LIST_URL,
            client,
            method='POST',
            headers={'x-test': 'value'},
            payload='body',
            label='detail',
            user_data=user_data,
            always_enqueue=True,
        )
    ]

    client.send.assert_awaited_once_with(LIST_URL, proxy_info=None)
    assert first.method == 'POST'
    assert first.headers['x-test'] == 'value'
    assert first.payload == b'body'
    assert first.label == 'detail'
    assert first.unique_key != second.unique_key
    assert first.user_data['nested'] == second.user_data['nested'] == {'n': 1}
    assert first.user_data['nested'] is not second.user_data['nested']
    assert user_data == {'nested': {'n': 1}}


async def test_raises_for_error_status_code() -> None:
    """URLs in the body of an error response aren't extracted."""
    client = make_client(b'https://placeholder.com/help', status_code=404)

    with pytest.raises(HttpStatusCodeError, match=re.escape(LIST_URL)) as exc_info:
        _ = [request async for request in requests_from_url(LIST_URL, client)]

    assert exc_info.value.status_code == 404


async def test_skips_invalid_url(caplog: pytest.LogCaptureFixture) -> None:
    """A match that isn't a valid URL is skipped with a warning, and the rest of the list is still read."""
    client = make_client(b'https://placeholder.com:99999/\nhttps://placeholder.com/1\n')

    with caplog.at_level(logging.WARNING):
        requests = [request async for request in requests_from_url(LIST_URL, client)]

    assert [request.url for request in requests] == ['https://placeholder.com/1']
    assert 'https://placeholder.com:99999/' in caplog.text


async def test_warns_about_list_without_urls(caplog: pytest.LogCaptureFixture) -> None:
    """A list without a URL yields no requests and logs a warning."""
    with caplog.at_level(logging.WARNING):
        requests = [request async for request in requests_from_url(LIST_URL, make_client(b'nothing here'))]

    assert requests == []
    assert 'contains no valid URLs' in caplog.text


async def test_request_list_reads_requests_from_url() -> None:
    """A request list downloads the list on its first use and serves the requests from it."""
    client = make_client(b'https://placeholder.com/1\nhttps://placeholder.com/2\n')
    request_list = RequestList(requests_from_url(LIST_URL, client))
    client.send.assert_not_awaited()

    urls = []
    while request := await request_list.fetch_next_request():
        urls.append(request.url)
        await request_list.mark_request_as_handled(request)

    assert urls == ['https://placeholder.com/1', 'https://placeholder.com/2']


async def test_request_queue_adds_requests_from_url() -> None:
    """The requests can be added to a request queue."""
    rq = await RequestQueue.open()
    client = make_client(b'https://placeholder.com/1\nhttps://placeholder.com/2\n')

    await rq.add_requests([request async for request in requests_from_url(LIST_URL, client)])

    assert await rq.get_total_count() == 2
