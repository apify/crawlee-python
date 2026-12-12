from __future__ import annotations

from itertools import cycle

import pytest

from crawlee.proxy_configuration import ProxyConfiguration, ProxyInfo


async def test_returns_proxy_info() -> None:
    """Test that proxy_urls can return contain both string and None."""
    config = ProxyConfiguration(proxy_urls=[None, 'http://proxy.com:1111'])

    proxy_info = await config.new_proxy_info()
    assert proxy_info is None

    proxy_info = await config.new_proxy_info()
    assert proxy_info is not None
    assert proxy_info.url == 'http://proxy.com:1111'
    assert proxy_info.hostname == 'proxy.com'
    assert proxy_info.username == ''
    assert proxy_info.password == ''
    assert proxy_info.port == 1111


async def test_throws_on_invalid_new_url_function() -> None:
    config = ProxyConfiguration(new_url_function=lambda: 'http://proxy.com:1111*invalid_url')

    with pytest.raises(ValueError):  # noqa: PT011
        await config.new_proxy_info()


async def test_returns_proxy_info_with_new_url_function() -> None:
    """Test that new_url_function can return string and None."""
    proxy_iterator = cycle([None, 'http://proxy.com:1111'])

    config = ProxyConfiguration(new_url_function=lambda: next(proxy_iterator))

    proxy_info = await config.new_proxy_info()
    assert proxy_info is None

    proxy_info = await config.new_proxy_info()
    assert proxy_info is not None
    assert proxy_info.url == 'http://proxy.com:1111'
    assert proxy_info.hostname == 'proxy.com'
    assert proxy_info.username == ''
    assert proxy_info.password == ''
    assert proxy_info.port == 1111


async def test_returns_proxy_info_with_new_url_function_async() -> None:
    async def new_url() -> str:
        return 'http://proxy.com:1111'

    config = ProxyConfiguration(new_url_function=new_url)

    proxy_info = await config.new_proxy_info()

    assert proxy_info is not None
    assert proxy_info.url == 'http://proxy.com:1111'
    assert proxy_info.hostname == 'proxy.com'
    assert proxy_info.username == ''
    assert proxy_info.password == ''
    assert proxy_info.port == 1111


async def test_rotates_proxies() -> None:
    proxy_urls: list[str | None] = ['http://proxy:1111', 'http://proxy:2222', 'http://proxy:3333']
    config = ProxyConfiguration(proxy_urls=proxy_urls)

    info = await config.new_proxy_info()
    assert info is not None
    assert info.url == proxy_urls[0]

    info = await config.new_proxy_info()
    assert info is not None
    assert info.url == proxy_urls[1]

    info = await config.new_proxy_info()
    assert info is not None
    assert info.url == proxy_urls[2]


async def test_returns_passed_proxy_info() -> None:
    """Test that a passed `ProxyInfo` is returned unchanged without advancing the rotation."""
    config = ProxyConfiguration(proxy_urls=['http://proxy:1111', 'http://proxy:2222'])
    restored_proxy_info = ProxyInfo(url='http://restored:3333', scheme='http', hostname='restored', port=3333)

    assert await config.new_proxy_info(restored_proxy_info) is restored_proxy_info

    info = await config.new_proxy_info()
    assert info is not None
    assert info.url == 'http://proxy:1111'


async def test_restored_proxy_info_gets_password() -> None:
    """Test that a restored proxy without its password gets it from the matching URL, without advancing the rotation."""
    config = ProxyConfiguration(proxy_urls=['http://user:pw-1@proxy:1111', 'http://user:pw-2@proxy:2222'])
    restored_proxy_info = ProxyInfo(
        url='http://user:**********@proxy:2222',
        scheme='http',
        hostname='proxy',
        port=2222,
        username='user',
        password='**********',
    )

    info = await config.new_proxy_info(restored_proxy_info)
    assert info is not None
    assert info.url == 'http://user:pw-2@proxy:2222'
    assert info.password == 'pw-2'

    info = await config.new_proxy_info()
    assert info is not None
    assert info.url == 'http://user:pw-1@proxy:1111'


async def test_restored_proxy_infos_take_matching_urls_in_turn() -> None:
    """Test that restored proxies matching several URLs that differ only in the password get those URLs in turn."""
    config = ProxyConfiguration(
        proxy_urls=['http://user:pw-1@proxy:1111', 'http://other:pw@proxy:1111', 'http://user:pw-2@proxy:1111']
    )
    restored_proxy_info = ProxyInfo(
        url='http://user:**********@proxy:1111',
        scheme='http',
        hostname='proxy',
        port=1111,
        username='user',
        password='**********',
    )

    urls = []
    for _ in range(3):
        info = await config.new_proxy_info(restored_proxy_info)
        assert info is not None
        urls.append(info.url)

    assert urls == ['http://user:pw-1@proxy:1111', 'http://user:pw-2@proxy:1111', 'http://user:pw-1@proxy:1111']

    info = await config.new_proxy_info()
    assert info is not None
    assert info.url == 'http://user:pw-1@proxy:1111'


@pytest.mark.parametrize(
    ('config', 'expected_url'),
    [
        pytest.param(
            ProxyConfiguration(proxy_urls=['http://first:pw@proxy:1111', 'http://other:pw@proxy:2222']),
            'http://first:pw@proxy:1111',
            id='no-proxy-url-with-the-same-username',
        ),
        pytest.param(
            ProxyConfiguration(new_url_function=lambda: 'http://other:pw@proxy:2222'),
            'http://other:pw@proxy:2222',
            id='new-url-function',
        ),
    ],
)
async def test_restored_proxy_info_unmatched_gets_new(config: ProxyConfiguration, expected_url: str) -> None:
    """Test that a restored proxy without its password is replaced by a new proxy when no URL matches it."""
    restored_proxy_info = ProxyInfo(
        url='http://user:**********@proxy:2222',
        scheme='http',
        hostname='proxy',
        port=2222,
        username='user',
        password='**********',
    )

    info = await config.new_proxy_info(restored_proxy_info)
    assert info is not None
    assert info.url == expected_url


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

    info = await config.new_proxy_info()
    assert info is not None
    assert info.port == expected_port
