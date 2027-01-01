from __future__ import annotations

import traceback
from itertools import cycle

import pytest

from crawlee import Request
from crawlee.proxy_configuration import ProxyConfiguration


async def test_returns_proxy_info() -> None:
    """Test that proxy_urls can return contain both string and None."""
    config = ProxyConfiguration(proxy_urls=[None, 'http://proxy.com:1111'])

    proxy_info = await config.new_proxy_info(None, None, None)
    assert proxy_info is None

    proxy_info = await config.new_proxy_info(None, None, None)
    assert proxy_info is not None
    assert proxy_info.url == 'http://proxy.com:1111'
    assert proxy_info.hostname == 'proxy.com'
    assert proxy_info.username == ''
    assert proxy_info.password == ''
    assert proxy_info.port == 1111


@pytest.mark.parametrize(
    'scheme',
    [
        pytest.param('socks4', id='socks4'),
        pytest.param('socks4a', id='socks4a'),
        pytest.param('socks5', id='socks5'),
        pytest.param('socks5h', id='socks5h'),
    ],
)
async def test_returns_proxy_info_for_socks_proxy(scheme: str) -> None:
    """Test that SOCKS proxy URLs are accepted from every source and keep their scheme."""
    url = f'{scheme}://user:pass@proxy.com:1080'
    configs = [
        ProxyConfiguration(proxy_urls=[url]),
        ProxyConfiguration(tiered_proxy_urls=[[url]]),
        ProxyConfiguration(new_url_function=lambda session_id=None, request=None: url),  # noqa: ARG005
    ]

    for config in configs:
        proxy_info = await config.new_proxy_info('session', None, None)

        assert proxy_info is not None
        assert proxy_info.url == url
        assert proxy_info.scheme == scheme
        assert proxy_info.hostname == 'proxy.com'
        assert proxy_info.port == 1080
        assert proxy_info.username == 'user'
        assert proxy_info.password == 'pass'


@pytest.mark.parametrize(
    'url',
    [
        pytest.param('ftp://proxy.com:1111', id='unsupported-scheme'),
        pytest.param('socks5://', id='missing-host'),
        pytest.param('proxy.com:1111', id='missing-scheme'),
        pytest.param('http://{host}:1111', id='http-placeholder-host'),
        pytest.param('socks5://user:pass@${PROXY_HOST}:1080', id='socks-placeholder-host'),
        pytest.param('socks5://%PROXY_HOST%:1080', id='socks-percent-host'),
    ],
)
async def test_throws_on_invalid_proxy_url(url: str) -> None:
    """Test that a URL that can't be a proxy is rejected from every source, and never reaches the HTTP client."""
    with pytest.raises(ValueError):  # noqa: PT011
        ProxyConfiguration(proxy_urls=[url])

    with pytest.raises(ValueError):  # noqa: PT011
        ProxyConfiguration(tiered_proxy_urls=[[url]])

    config = ProxyConfiguration(new_url_function=lambda session_id=None, request=None: url)  # noqa: ARG005
    with pytest.raises(ValueError, match='did not return a valid URL'):
        await config.new_proxy_info(None, None, None)


@pytest.mark.parametrize(
    'url',
    [
        pytest.param('http://user:secret@proxy.com:12*bad', id='bad-port'),
        pytest.param('ftp://user:secret@proxy.com:1111', id='unsupported-scheme'),
        pytest.param('http://user:secret@{host}:1111', id='placeholder-host'),
    ],
)
async def test_invalid_new_url_function_error_hides_credentials(url: str) -> None:
    """Test that the traceback for an invalid URL from `new_url_function` doesn't contain the proxy password."""
    config = ProxyConfiguration(new_url_function=lambda session_id=None, request=None: url)  # noqa: ARG005

    with pytest.raises(ValueError, match='did not return a valid URL') as exc_info:
        await config.new_proxy_info(None, None, None)

    assert 'secret' not in ''.join(traceback.format_exception(exc_info.value, limit=0))


async def test_error_raised_by_new_url_function_is_chained() -> None:
    """Test that an exception raised inside `new_url_function` stays visible as the cause."""

    def new_url_function(session_id: str | None = None, request: Request | None = None) -> str:  # noqa: ARG001
        raise RuntimeError('no proxy left')

    with pytest.raises(ValueError, match='did not return a valid URL') as exc_info:
        await ProxyConfiguration(new_url_function=new_url_function).new_proxy_info(None, None, None)

    assert isinstance(exc_info.value.__cause__, RuntimeError)


@pytest.mark.parametrize(
    'host',
    [
        pytest.param('my_proxy-1.example.com', id='domain'),
        pytest.param('127.0.0.1', id='ipv4'),
        pytest.param('[::1]', id='ipv6'),
        pytest.param('b\u00fccher.example', id='international-domain'),
    ],
)
def test_accepts_valid_proxy_hosts(host: str) -> None:
    """Test that the check of the host doesn't reject hosts that work."""
    for scheme in ('http', 'socks5'):
        ProxyConfiguration(proxy_urls=[f'{scheme}://user:p%40ss@{host}:1080'])


async def test_throws_on_invalid_new_url_function() -> None:
    config = ProxyConfiguration(
        new_url_function=lambda session_id=None, request=None: 'http://proxy.com:1111*invalid_url'  # noqa: ARG005
    )

    with pytest.raises(ValueError):  # noqa: PT011
        await config.new_proxy_info(None, None, None)


async def test_returns_proxy_info_with_new_url_function() -> None:
    """Test that new_url_function can return string and None."""
    proxy_iterator = cycle([None, 'http://proxy.com:1111'])

    config = ProxyConfiguration(new_url_function=lambda session_id=None, request=None: next(proxy_iterator))  # noqa: ARG005

    proxy_info = await config.new_proxy_info(None, None, None)
    assert proxy_info is None

    proxy_info = await config.new_proxy_info(None, None, None)
    assert proxy_info is not None
    assert proxy_info.url == 'http://proxy.com:1111'
    assert proxy_info.hostname == 'proxy.com'
    assert proxy_info.username == ''
    assert proxy_info.password == ''
    assert proxy_info.port == 1111


async def test_returns_proxy_info_with_new_url_function_async() -> None:
    async def new_url(session_id: str | None = None, request: Request | None = None) -> str:  # noqa: ARG001
        return 'http://proxy.com:1111'

    config = ProxyConfiguration(new_url_function=new_url)

    proxy_info = await config.new_proxy_info(None, None, None)

    assert proxy_info is not None
    assert proxy_info.url == 'http://proxy.com:1111'
    assert proxy_info.hostname == 'proxy.com'
    assert proxy_info.username == ''
    assert proxy_info.password == ''
    assert proxy_info.port == 1111


async def test_rotates_proxies() -> None:
    proxy_urls: list[str | None] = ['http://proxy:1111', 'http://proxy:2222', 'http://proxy:3333']
    config = ProxyConfiguration(proxy_urls=proxy_urls)

    info = await config.new_proxy_info(None, None, None)
    assert info is not None
    assert info.url == proxy_urls[0]

    info = await config.new_proxy_info(None, None, None)
    assert info is not None
    assert info.url == proxy_urls[1]

    info = await config.new_proxy_info(None, None, None)
    assert info is not None
    assert info.url == proxy_urls[2]


async def test_rotates_proxies_with_sessions() -> None:
    proxy_urls: list[str | None] = ['http://proxy:1111', 'http://proxy:2222', 'http://proxy:3333']
    request = Request(url='http://some.domain/abc', unique_key='1')
    sessions = [f'session_{i}' for i in range(6)]

    config = ProxyConfiguration(proxy_urls=proxy_urls)

    # A single session should always receive the same proxy
    info = await config.new_proxy_info(sessions[0], None, None)
    assert info is not None
    assert info.url == proxy_urls[0]

    info = await config.new_proxy_info(sessions[0], None, None)
    assert info is not None
    assert info.url == proxy_urls[0]

    info = await config.new_proxy_info(sessions[0], None, None)
    assert info is not None
    assert info.url == proxy_urls[0]

    info = await config.new_proxy_info(sessions[0], request, None)
    assert info is not None
    assert info.url == proxy_urls[0]

    info = await config.new_proxy_info(sessions[0], request, None)
    assert info is not None
    assert info.url == proxy_urls[0]

    # Different sessions should get rotated proxies
    info = await config.new_proxy_info(sessions[1], None, None)
    assert info is not None
    assert info.url == proxy_urls[1]

    info = await config.new_proxy_info(sessions[2], request, None)
    assert info is not None
    assert info.url == proxy_urls[2]

    info = await config.new_proxy_info(sessions[3], None, None)
    assert info is not None
    assert info.url == proxy_urls[0]

    info = await config.new_proxy_info(sessions[4], None, None)
    assert info is not None
    assert info.url == proxy_urls[1]

    info = await config.new_proxy_info(sessions[5], request, None)
    assert info is not None
    assert info.url == proxy_urls[2]

    # Without sessions should get rotated proxies
    info = await config.new_proxy_info(None, None, None)
    assert info is not None
    assert info.url == proxy_urls[0]

    info = await config.new_proxy_info(None, request, None)
    assert info is not None
    assert info.url == proxy_urls[1]

    info = await config.new_proxy_info(None, None, None)
    assert info is not None
    assert info.url == proxy_urls[2]

    info = await config.new_proxy_info(None, None, None)
    assert info is not None
    assert info.url == proxy_urls[0]

    info = await config.new_proxy_info(None, request, None)
    assert info is not None
    assert info.url == proxy_urls[1]


@pytest.mark.parametrize(
    ('url', 'expected_port'),
    [
        # Default ports based on the URL scheme
        pytest.param('http://proxy.com', 80, id='http-default-port'),
        pytest.param('https://proxy.com', 443, id='https-default-port'),
        # Explicit ports specified in the URL
        pytest.param('http://proxy.com:80', 80, id='explicit-default-port'),
        pytest.param('http://proxy.com:1234', 1234, id='explicit-custom-port'),
    ],
)
async def test_sets_port(url: str, expected_port: int) -> None:
    """Test that the port property is set correctly.

    The port is inferred from the URL scheme if it is not specified in the URL.
    """
    config = ProxyConfiguration(proxy_urls=[url])

    info = await config.new_proxy_info(None, None, None)
    assert info is not None
    assert info.port == expected_port
