from __future__ import annotations

import asyncio
import importlib
import sys
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Literal
from unittest.mock import AsyncMock, Mock, patch

import httpx2
import pytest
from curl_cffi.requests import AsyncSession
from curl_cffi.requests import Response as CurlResponse
from impit import AsyncClient
from pydantic import ValidationError
from yarl import URL

from crawlee import HttpHeaders
from crawlee.http_clients import CurlImpersonateHttpClient, HttpResponse, HttpxHttpClient, ImpitHttpClient
from crawlee.http_clients._base import _is_cross_origin, _redirect_method
from crawlee.http_clients._httpx import _HttpxResponse
from crawlee.http_clients._impit import _ImpitResponse
from crawlee.http_clients._utils import ClientLease
from crawlee.proxy_configuration import ProxyInfo
from crawlee.sessions import Session

if TYPE_CHECKING:
    from collections.abc import Callable

    from crawlee.http_clients import BaseHttpClient


@pytest.mark.parametrize(
    ('optional_module_name', 'import_path'),
    [
        pytest.param('curl_cffi', 'crawlee.http_clients._curl_impersonate', id='curl-impersonate'),
        pytest.param('httpx2', 'crawlee.http_clients._httpx', id='httpx'),
    ],
)
def test_import_error_handled(optional_module_name: str, import_path: str) -> None:
    blocked = {
        mod_name: None
        for mod_name in sys.modules
        if mod_name == optional_module_name or mod_name.startswith(f'{optional_module_name}.')
    }
    with patch.dict('sys.modules', blocked):
        for mod_name in list(sys.modules):
            if mod_name.startswith(import_path):
                sys.modules.pop(mod_name, None)
        with pytest.raises(ImportError):
            importlib.import_module(import_path)


async def test_cookies_of_non_ascii_host_sent_back(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a host with a non-ASCII name is requested in its IDNA form and gets its cookies back."""
    ascii_url = 'http://xn--bcher-kva.example/'
    response = Mock(spec=HttpResponse, status_code=200, headers={}, url=ascii_url, headers_set_cookie=['sid=1'])
    fetch = AsyncMock(return_value=response)
    client = ImpitHttpClient()
    monkeypatch.setattr(client, '_fetch', fetch)
    session = Session()

    await client.send_request('http://b\u00fccher.example/', session=session)
    await client.send_request('http://b\u00fccher.example/', session=session)

    assert fetch.call_args.args[0] == ascii_url
    assert fetch.call_args.kwargs['headers']['cookie'] == 'sid=1'


@pytest.mark.parametrize(
    ('client_class', 'kwarg'),
    [
        pytest.param(ImpitHttpClient, 'cookies', id='impit-cookies'),
        pytest.param(ImpitHttpClient, 'cookie_jar', id='impit-cookie-jar'),
        pytest.param(HttpxHttpClient, 'cookies', id='httpx-cookies'),
        pytest.param(HttpxHttpClient, 'auth', id='httpx-auth'),
        pytest.param(HttpxHttpClient, 'params', id='httpx-params'),
        pytest.param(CurlImpersonateHttpClient, 'cookies', id='curl-cookies'),
        pytest.param(CurlImpersonateHttpClient, 'auth', id='curl-auth'),
        pytest.param(CurlImpersonateHttpClient, 'params', id='curl-params'),
    ],
)
def test_ignored_argument_warns(client_class: type[BaseHttpClient], kwarg: str) -> None:
    """Test that an argument of the underlying library that the client ignores raises a warning."""
    with pytest.warns(UserWarning, match=f'`{kwarg}` argument'):
        client_class(**{kwarg: Mock()})


@pytest.mark.parametrize(
    'client_class',
    [
        pytest.param(ImpitHttpClient, id='impit'),
        pytest.param(HttpxHttpClient, id='httpx'),
        pytest.param(CurlImpersonateHttpClient, id='curl-impersonate'),
    ],
)
def test_verify_argument_warns_with_ignore_tls_errors(
    client_class: type[ImpitHttpClient | HttpxHttpClient | CurlImpersonateHttpClient],
) -> None:
    """Test that the ignored `verify` argument raises a warning that points to `ignore_tls_errors`."""
    with pytest.warns(UserWarning, match='`verify` argument .* is ignored. Use `ignore_tls_errors` instead.'):
        client_class(verify=False)


@pytest.mark.parametrize(
    'create_response',
    [
        pytest.param(lambda response: _ImpitResponse(response, deadline=None), id='impit'),
        pytest.param(
            lambda response: _HttpxResponse(
                response, deadline=None, lease=ClientLease(Mock(spec=httpx2.AsyncClient), Mock())
            ),
            id='httpx',
        ),
    ],
)
async def test_aclose_closes_when_cancelled_while_reading(
    create_response: Callable[[Mock], HttpResponse],
) -> None:
    """Test that `aclose` closes the response of the library when it is cancelled while reading a small body."""
    library_response = Mock(headers={'content-length': '10'})
    library_response.aread = AsyncMock(side_effect=asyncio.CancelledError)
    library_response.aclose = AsyncMock()
    response = create_response(library_response)

    with pytest.raises(asyncio.CancelledError):
        await response.aclose()

    library_response.aclose.assert_awaited_once()


async def test_send_request_rejects_non_http_scheme(http_client: BaseHttpClient) -> None:
    with pytest.raises(ValidationError):
        await http_client.send_request('gopher://127.0.0.1:6379/_PING')


async def test_impit_rejects_backslash_in_authority(monkeypatch: pytest.MonkeyPatch) -> None:
    """A URL with a backslash in its authority, which URL parsers split into different hosts, is never sent."""
    request = AsyncMock()
    monkeypatch.setattr(AsyncClient, 'request', request)

    with pytest.raises(ValueError, match='backslash'):
        await ImpitHttpClient().send_request('https://a.test\\@b.test/')

    request.assert_not_called()


async def test_timeout_covers_redirect_chain(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that every request of a redirect chain gets what is left of the timeout, until it runs out."""
    url = 'https://example.com/'
    redirect = Mock(spec=HttpResponse, status_code=302, headers={'location': '/next'}, url=url, headers_set_cookie=[])
    fetch = AsyncMock(return_value=redirect)
    client = ImpitHttpClient()
    monkeypatch.setattr(client, '_fetch', fetch)
    # The deadline is set at 0, and the requests of the chain start at 0, 4 and 11 seconds.
    monkeypatch.setattr('crawlee.http_clients._base.monotonic', Mock(side_effect=[0, 0, 4, 11]))

    with pytest.raises(TimeoutError):
        await client.send_request(url, timeout=timedelta(seconds=10))

    timeouts = [fetch_call.kwargs['timeout'] for fetch_call in fetch.call_args_list]
    assert timeouts == [timedelta(seconds=10), timedelta(seconds=6)]


@pytest.mark.parametrize(
    'timeout',
    [
        pytest.param('default', id='client-default'),
        pytest.param(None, id='no-timeout'),
    ],
)
async def test_timeout_without_deadline(monkeypatch: pytest.MonkeyPatch, timeout: Literal['default'] | None) -> None:
    """Test that every request of a redirect chain gets the `'default'` or `None` timeout as it is."""
    url = 'https://example.com/'
    redirect = Mock(spec=HttpResponse, status_code=302, headers={'location': '/next'}, url=url, headers_set_cookie=[])
    final = Mock(spec=HttpResponse, status_code=200, headers={}, url=f'{url}next', headers_set_cookie=[])
    fetch = AsyncMock(side_effect=[redirect, final])
    client = ImpitHttpClient()
    monkeypatch.setattr(client, '_fetch', fetch)

    assert await client.send_request(url, timeout=timeout) is final

    assert [fetch_call.kwargs['timeout'] for fetch_call in fetch.call_args_list] == [timeout, timeout]


@pytest.mark.parametrize(
    'timeout',
    [
        pytest.param(10, id='seconds-as-number'),
        pytest.param('Default', id='capitalized-default'),
    ],
)
async def test_invalid_timeout_raises(monkeypatch: pytest.MonkeyPatch, timeout: object) -> None:
    """Test that a `timeout` other than a `timedelta`, `'default'` or `None` raises before any request is sent."""
    fetch = AsyncMock()
    client = ImpitHttpClient()
    monkeypatch.setattr(client, '_fetch', fetch)

    with pytest.raises(TypeError, match='`timeout` must be'):
        await client.send_request('https://example.com/', timeout=timeout)  # ty: ignore[invalid-argument-type]

    fetch.assert_not_called()


async def test_redirect_responses_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that every response of a redirect chain is closed except the returned one."""
    url = 'https://example.com/'
    redirect = Mock(spec=HttpResponse, status_code=302, headers={'location': '/next'}, url=url, headers_set_cookie=[])
    final = Mock(spec=HttpResponse, status_code=200, headers={}, url=f'{url}next', headers_set_cookie=[])
    client = ImpitHttpClient()
    monkeypatch.setattr(client, '_fetch', AsyncMock(side_effect=[redirect, final]))

    response = await client.send_request(url)

    assert response is final
    redirect.aclose.assert_awaited_once()
    final.aclose.assert_not_awaited()


async def test_redirect_response_closed_on_invalid_location(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a redirect response whose `Location` can't be parsed is closed before the error propagates."""
    url = 'https://example.com/'
    location = 'http://[invalid'
    redirect = Mock(spec=HttpResponse, status_code=302, headers={'location': location}, url=url, headers_set_cookie=[])
    client = ImpitHttpClient()
    monkeypatch.setattr(client, '_fetch', AsyncMock(return_value=redirect))

    with pytest.raises(ValueError, match='IPv6'):
        await client.send_request(url)

    redirect.aclose.assert_awaited_once()


@pytest.mark.parametrize(
    'location',
    [
        pytest.param('ftp://files.example.com/data.csv', id='ftp'),
        pytest.param('file:///etc/passwd', id='file'),
        pytest.param('gopher://127.0.0.1:6379/_PING', id='gopher'),
        pytest.param('javascript:alert(1)', id='javascript'),
    ],
)
async def test_redirect_to_non_http_scheme_raises_and_closes_response(
    monkeypatch: pytest.MonkeyPatch, location: str
) -> None:
    """Test that redirecting to a non-HTTP(S) scheme fails and closes the redirect response."""
    url = 'https://example.com/'
    redirect = Mock(spec=HttpResponse, status_code=302, headers={'location': location}, url=url, headers_set_cookie=[])
    fetch = AsyncMock(return_value=redirect)
    client = ImpitHttpClient()
    monkeypatch.setattr(client, '_fetch', fetch)

    with pytest.raises(ValidationError):
        await client.send_request(url)

    redirect.aclose.assert_awaited_once()
    fetch.assert_awaited_once()


async def test_multi_hop_redirect_to_non_http_scheme_raises_and_closes_responses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test that a non-HTTP(S) scheme on a later redirect hop fails and closes every response in the chain."""
    url = 'https://example.com/'
    hop1 = Mock(spec=HttpResponse, status_code=302, headers={'location': '/hop1'}, url=url, headers_set_cookie=[])
    hop2 = Mock(
        spec=HttpResponse,
        status_code=302,
        headers={'location': 'ftp://files.example.com/data.csv'},
        url=f'{url}hop1',
        headers_set_cookie=[],
    )
    fetch = AsyncMock(side_effect=[hop1, hop2])
    client = ImpitHttpClient()
    monkeypatch.setattr(client, '_fetch', fetch)

    with pytest.raises(ValidationError):
        await client.send_request(url)

    hop1.aclose.assert_awaited_once()
    hop2.aclose.assert_awaited_once()
    assert fetch.await_count == 2


async def test_redirect_to_non_http_scheme_returned_when_follow_redirects_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test that `follow_redirects=False` returns a 3xx redirect to a non-HTTP scheme as-is."""
    url = 'https://example.com/'
    redirect = Mock(
        spec=HttpResponse,
        status_code=302,
        headers={'location': 'ftp://files.example.com/data.csv'},
        url=url,
        headers_set_cookie=[],
    )
    client = ImpitHttpClient(follow_redirects=False)
    monkeypatch.setattr(client, '_fetch', AsyncMock(return_value=redirect))

    response = await client.send_request(url)

    assert response is redirect
    redirect.aclose.assert_not_awaited()


def test_see_other_keeps_head() -> None:
    """Test that a `303` redirect of a `HEAD` request is followed with `HEAD`."""
    assert _redirect_method(303, 'HEAD') == 'HEAD'


@pytest.mark.parametrize(
    ('url', 'other', 'expected'),
    [
        pytest.param('http://a.com/x', 'http://a.com/x', False, id='same'),
        pytest.param('http://a.com/x', 'https://a.com/x', True, id='different-scheme'),
        pytest.param('http://a.com/x', 'http://b.com/x', True, id='different-host'),
        pytest.param('http://A.com/x', 'http://a.com/y', False, id='different-host-case'),
        pytest.param('http://a.com/x', 'http://a.com:8080/x', True, id='different-port'),
        pytest.param('http://a.com:80/x', 'http://a.com/y', False, id='explicit-default-port'),
        pytest.param('http://a.com/x', 'http://a.com/y', False, id='different-path'),
    ],
)
def test_is_cross_origin(url: str, other: str, *, expected: bool) -> None:
    """Test that a redirect leaves the origin when the scheme, host or port changes."""
    assert _is_cross_origin(URL(url, encoded=True), URL(other, encoded=True)) is expected


@pytest.mark.parametrize(
    'client_class',
    [
        pytest.param(ImpitHttpClient, id='impit'),
        pytest.param(HttpxHttpClient, id='httpx'),
    ],
)
async def test_clients_cached_per_tls_setting(client_class: type[ImpitHttpClient | HttpxHttpClient]) -> None:
    """Test that the requests ignoring TLS errors get a client of their own, while the others share one."""
    client = client_class()

    async with client:
        verified = client._get_client(None, ignore_tls_errors=False).client
        unverified = client._get_client(None, ignore_tls_errors=True).client

        assert verified is not unverified
        assert client._get_client(None, ignore_tls_errors=False).client is verified
        assert client._get_client(None, ignore_tls_errors=True).client is unverified


@pytest.mark.parametrize(
    ('client_class', 'get_client_kwargs'),
    [
        pytest.param(ImpitHttpClient, {'ignore_tls_errors': False}, id='impit'),
        pytest.param(HttpxHttpClient, {'ignore_tls_errors': False}, id='httpx'),
        pytest.param(CurlImpersonateHttpClient, {}, id='curl-impersonate'),
    ],
)
def test_create_client_gets_prepared_arguments(
    client_class: type[ImpitHttpClient | HttpxHttpClient | CurlImpersonateHttpClient],
    get_client_kwargs: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test that the client of the library comes from `_create_client`, which gets the arguments of the user too."""
    client = client_class(timeout=5)
    create_client = Mock()
    monkeypatch.setattr(client, '_create_client', create_client)

    assert client._get_client(None, **get_client_kwargs).client is create_client.return_value
    assert create_client.call_args.kwargs['timeout'] == 5


@pytest.mark.parametrize(
    'client_class',
    [
        pytest.param(ImpitHttpClient, id='impit'),
        pytest.param(HttpxHttpClient, id='httpx'),
        pytest.param(CurlImpersonateHttpClient, id='curl'),
    ],
)
@pytest.mark.parametrize(
    ('request_flag', 'proxy_flag', 'expected_flag'),
    [
        pytest.param(False, False, False, id='verified'),
        pytest.param(True, False, True, id='request'),
        pytest.param(False, True, True, id='proxy'),
    ],
)
async def test_ignore_tls_errors_reaches_fetch(
    monkeypatch: pytest.MonkeyPatch,
    client_class: type[BaseHttpClient],
    *,
    request_flag: bool,
    proxy_flag: bool,
    expected_flag: bool,
) -> None:
    """Test that `send_request` asks `_fetch` to ignore TLS errors when the call or its proxy sets the flag."""
    url = 'https://example.com/'
    response = Mock(spec=HttpResponse, status_code=200, headers={}, url=url, headers_set_cookie=[])
    fetch = AsyncMock(return_value=response)
    client = client_class()
    monkeypatch.setattr(client, '_fetch', fetch)
    proxy_info = ProxyInfo(
        url='http://proxy.com:8000',
        scheme='http',
        hostname='proxy.com',
        port=8000,
        ignore_tls_errors=proxy_flag,
    )

    await client.send_request(url, proxy_info=proxy_info, ignore_tls_errors=request_flag)

    assert fetch.call_args.kwargs['ignore_tls_errors'] is expected_flag


@pytest.mark.parametrize(
    'client_class',
    [
        pytest.param(ImpitHttpClient, id='impit'),
        pytest.param(HttpxHttpClient, id='httpx'),
        pytest.param(CurlImpersonateHttpClient, id='curl'),
    ],
)
@pytest.mark.parametrize(
    'passed_proxy_info',
    [
        pytest.param(None, id='proxy-of-the-session'),
        pytest.param(
            ProxyInfo(url='http://passed.com:8000', scheme='http', hostname='passed.com', port=8000),
            id='passed-proxy-wins',
        ),
    ],
)
async def test_session_proxy_reaches_fetch(
    monkeypatch: pytest.MonkeyPatch,
    client_class: type[BaseHttpClient],
    passed_proxy_info: ProxyInfo | None,
) -> None:
    """Test that `send_request` goes through the proxy of the session, with its TLS flag, unless a proxy is passed."""
    url = 'https://example.com/'
    response = Mock(spec=HttpResponse, status_code=200, headers={}, url=url, headers_set_cookie=[])
    fetch = AsyncMock(return_value=response)
    client = client_class()
    monkeypatch.setattr(client, '_fetch', fetch)
    session_proxy_info = ProxyInfo(
        url='http://session.com:8000', scheme='http', hostname='session.com', port=8000, ignore_tls_errors=True
    )
    expected_proxy_info = passed_proxy_info or session_proxy_info

    await client.send_request(url, session=Session(proxy_info=session_proxy_info), proxy_info=passed_proxy_info)

    assert fetch.call_args.kwargs['proxy_info'] is expected_proxy_info
    assert fetch.call_args.kwargs['ignore_tls_errors'] is expected_proxy_info.ignore_tls_errors


async def test_enter_during_exit_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """A client can't be entered again until its exit has cleaned it up."""
    http_client = ImpitHttpClient()
    cleanup_started = asyncio.Event()
    release_cleanup = asyncio.Event()

    async def wait_for_release() -> None:
        cleanup_started.set()
        await release_cleanup.wait()

    await http_client.__aenter__()
    monkeypatch.setattr(http_client, 'cleanup', AsyncMock(side_effect=wait_for_release))
    exit_task = asyncio.create_task(http_client.__aexit__(None, None, None))
    await cleanup_started.wait()

    with pytest.raises(RuntimeError, match='already active'):
        await http_client.__aenter__()

    release_cleanup.set()
    await exit_task


async def _fetch(client: HttpxHttpClient | CurlImpersonateHttpClient, *, proxy_info: ProxyInfo | None) -> HttpResponse:
    return await client._fetch(
        'https://example.com/',
        method='GET',
        headers=HttpHeaders(),
        payload=None,
        proxy_info=proxy_info,
        timeout='default',
        ignore_tls_errors=False,
    )


def _httpx_client() -> Mock:
    """Return an `httpx2` client whose requests succeed."""
    response = Mock(spec=httpx2.Response, headers=httpx2.Headers())
    return Mock(spec=httpx2.AsyncClient, send=AsyncMock(return_value=response))


def _curl_session() -> Mock:
    """Return a `curl_cffi` session whose requests succeed."""
    response = Mock(spec=CurlResponse)
    return Mock(spec=AsyncSession, request=AsyncMock(return_value=response))


@pytest.mark.parametrize(
    ('client_class', 'library_client', 'close_method'),
    [
        pytest.param(HttpxHttpClient, _httpx_client, 'aclose', id='httpx'),
        pytest.param(CurlImpersonateHttpClient, _curl_session, 'close', id='curl'),
    ],
)
@pytest.mark.parametrize(
    'close_response',
    [
        pytest.param(True, id='response-closed'),
        pytest.param(False, id='response-gone'),
    ],
)
async def test_evicted_client_closed_after_response(
    monkeypatch: pytest.MonkeyPatch,
    client_class: type[HttpxHttpClient | CurlImpersonateHttpClient],
    library_client: Callable[[], Mock],
    close_method: str,
    *,
    close_response: bool,
) -> None:
    """Test that a library client evicted under an open response is closed after the response is closed or gone."""
    evicted = library_client()
    client = client_class(client_cache_size=1)
    monkeypatch.setattr(client, '_create_client', Mock(side_effect=[evicted, library_client()]))
    proxy_info = ProxyInfo(url='http://proxy.example.com:8000', scheme='http', hostname='proxy.example.com', port=8000)

    response = await _fetch(client, proxy_info=None)
    await _fetch(client, proxy_info=proxy_info)
    await asyncio.sleep(0)
    getattr(evicted, close_method).assert_not_awaited()

    if close_response:
        await response.aclose()
    else:
        del response
    await _fetch(client, proxy_info=proxy_info)
    await asyncio.sleep(0)
    getattr(evicted, close_method).assert_awaited_once()


@pytest.mark.parametrize(
    ('client_class', 'library_client', 'send_method', 'close_method'),
    [
        pytest.param(HttpxHttpClient, _httpx_client, 'send', 'aclose', id='httpx'),
        pytest.param(CurlImpersonateHttpClient, _curl_session, 'request', 'close', id='curl'),
    ],
)
async def test_evicted_client_kept_open_in_flight(
    monkeypatch: pytest.MonkeyPatch,
    client_class: type[HttpxHttpClient | CurlImpersonateHttpClient],
    library_client: Callable[[], Mock],
    send_method: str,
    close_method: str,
) -> None:
    """Test that a library client evicted while its request is in flight isn't closed."""
    evicted = library_client()
    library_send = getattr(evicted, send_method)
    library_response = library_send.return_value
    request_started = asyncio.Event()
    request_released = asyncio.Event()

    async def send(*_args: Any, **_kwargs: Any) -> Mock:
        request_started.set()
        await request_released.wait()
        return library_response

    library_send.side_effect = send
    client = client_class(client_cache_size=1)
    monkeypatch.setattr(client, '_create_client', Mock(side_effect=[evicted, library_client()]))
    proxy_info = ProxyInfo(url='http://proxy.example.com:8000', scheme='http', hostname='proxy.example.com', port=8000)

    in_flight = asyncio.create_task(_fetch(client, proxy_info=None))
    await request_started.wait()
    await _fetch(client, proxy_info=proxy_info)
    await asyncio.sleep(0)
    getattr(evicted, close_method).assert_not_awaited()

    request_released.set()
    await in_flight


async def test_impit_cache_size_limits_clients() -> None:
    """Test that `ImpitHttpClient` keeps at most `client_cache_size` clients of `impit`."""
    client = ImpitHttpClient(client_cache_size=1)

    async with client:
        first = client._get_client(None, ignore_tls_errors=False).client
        client._get_client(None, ignore_tls_errors=True)

        assert client._get_client(None, ignore_tls_errors=False).client is not first
