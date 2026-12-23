from __future__ import annotations

from datetime import timedelta
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from hypothesis import given
from hypothesis import strategies as st
from yarl import URL

from crawlee._utils.robots import RobotsTxtFile
from crawlee.http_clients import HttpResponse, IHttpClient
from crawlee.proxy_configuration import ProxyInfo
from crawlee.sessions import Session


async def test_extract_same_host_sitemaps_urls() -> None:
    """Sitemap entries on the same host as the robots.txt are returned."""
    content = 'User-agent: *\nSitemap: http://example.com/sitemap_1.xml\nSitemap: http://example.com/sitemap_2.xml\n'
    robots = await RobotsTxtFile.from_content('http://example.com/robots.txt', content)
    assert set(robots.get_sitemaps(enqueue_strategy='same-hostname')) == {
        'http://example.com/sitemap_1.xml',
        'http://example.com/sitemap_2.xml',
    }


async def test_extract_sitemaps_urls_filters_cross_host_and_non_http() -> None:
    """Cross-host and non-http(s) `Sitemap:` directives in robots.txt are silently filtered."""
    content = (
        'User-agent: *\n'
        'Sitemap: http://example.com/legit.xml\n'
        'Sitemap: http://other.test/payload.xml\n'
        'Sitemap: gopher://internal:6379/_PING\n'
        'Sitemap: ftp://example.com/payload.xml\n'
    )
    robots = await RobotsTxtFile.from_content('http://example.com/robots.txt', content)
    assert robots.get_sitemaps(enqueue_strategy='same-hostname') == ['http://example.com/legit.xml']


async def test_get_sitemaps_with_strategy_all_returns_cross_host() -> None:
    """`enqueue_strategy='all'` disables host filtering but still rejects non-http(s) schemes."""
    content = (
        'User-agent: *\n'
        'Sitemap: http://example.com/legit.xml\n'
        'Sitemap: http://other.test/payload.xml\n'
        'Sitemap: gopher://internal:6379/_PING\n'
        'Sitemap: ftp://example.com/payload.xml\n'
    )
    robots = await RobotsTxtFile.from_content('http://example.com/robots.txt', content)
    assert set(robots.get_sitemaps(enqueue_strategy='all')) == {
        'http://example.com/legit.xml',
        'http://other.test/payload.xml',
    }


async def test_get_sitemaps_skips_unparsable_url() -> None:
    """A `Sitemap:` directive with a URL that cannot be parsed does not affect the other directives."""
    content = (
        'User-agent: *\n'
        'Sitemap: http://example.com/sitemap_1.xml\n'
        'Sitemap: http://example.com:99999/sitemap.xml\n'
        'Sitemap: http://example.com/sitemap_2.xml\n'
    )
    robots = await RobotsTxtFile.from_content('http://example.com/robots.txt', content)
    assert robots.get_sitemaps(enqueue_strategy='same-hostname') == [
        'http://example.com/sitemap_1.xml',
        'http://example.com/sitemap_2.xml',
    ]


async def test_parse_from_content() -> None:
    content = """User-agent: *
        Disallow: *deny_all/
        crawl-delay: 10
        User-agent: Googlebot
        Disallow: *deny_googlebot/"""
    robots = await RobotsTxtFile.from_content('http://not-exists.com/robots.txt', content)
    assert robots.is_allowed('http://not-exists.com/something/page.html')
    assert robots.is_allowed('http://not-exists.com/deny_googlebot/page.html')
    assert not robots.is_allowed('http://not-exists.com/deny_googlebot/page.html', 'Googlebot')
    assert not robots.is_allowed('http://not-exists.com/deny_all/page.html')


async def test_get_fractional_crawl_delay() -> None:
    """A fractional `Crawl-delay` value is returned without truncation."""
    content = 'User-agent: *\nCrawl-delay: 0.5\nDisallow: /private/'
    robots = await RobotsTxtFile.from_content('http://example.com/robots.txt', content)
    assert robots.get_crawl_delay() == 0.5


@pytest.mark.parametrize(
    ('robots_url', 'url'),
    [
        pytest.param(
            'https://example.com/robots.txt', 'https://example.com:443/private/page.html', id='https-port-in-url'
        ),
        pytest.param(
            'https://example.com:443/robots.txt', 'https://example.com/private/page.html', id='https-port-in-robots'
        ),
        pytest.param('http://example.com/robots.txt', 'http://example.com:80/private/page.html', id='http-port-in-url'),
    ],
)
async def test_default_port_matches_robots_txt_origin(robots_url: str, url: str) -> None:
    """A URL that spells out the default port follows the robots.txt rules of its origin."""
    robots = await RobotsTxtFile.from_content(robots_url, 'User-agent: *\nDisallow: /private/')
    assert not robots.is_allowed(url)


async def test_non_default_port_is_another_origin() -> None:
    """A URL on a non-default port is not covered by the robots.txt of the default port."""
    robots = await RobotsTxtFile.from_content('https://example.com/robots.txt', 'User-agent: *\nDisallow: /private/')
    assert robots.is_allowed('https://example.com:8443/private/page.html')


async def test_bind_robots_txt_url() -> None:
    content = 'User-agent: *\nDisallow: /'
    robots = await RobotsTxtFile.from_content('http://check.com/robots.txt', content)
    assert not robots.is_allowed('http://check.com/test.html')
    assert robots.is_allowed('http://othercheck.com/robots.txt')


@pytest.mark.parametrize(
    ('content', 'disallowed_path', 'allowed_path'),
    [
        pytest.param(
            b'# Copyright \xa9 2026\nUser-agent: *\nDisallow: /private/\n',
            '/private/page.html',
            '/public/page.html',
            id='byte-in-comment',
        ),
        pytest.param(
            b'User-agent: *\nDisallow: /men\xfc/\n',
            '/men%FC/page.html',
            '/men/page.html',
            id='byte-in-rule-path',
        ),
    ],
)
async def test_load_robots_txt_with_non_utf8_bytes(content: bytes, disallowed_path: str, allowed_path: str) -> None:
    """A byte that is not UTF-8 keeps the rules of the file and the path of the rule it is in."""
    response = MagicMock(status_code=200, read=AsyncMock(return_value=content))
    http_client = Mock(send_request=AsyncMock(return_value=response))

    robots = await RobotsTxtFile.load('https://example.com/robots.txt', http_client)

    assert not robots.is_allowed(f'https://example.com{disallowed_path}')
    assert robots.is_allowed(f'https://example.com{allowed_path}')


PATH_PIECES = ['a', 'b', '/', '-', '_', '~', '%20', '\xe9', '\u4e2d', '*', '$', '?', '=']

ROBOTS_TXT_PATHS = st.lists(st.sampled_from(PATH_PIECES), max_size=8).map(lambda pieces: '/' + ''.join(pieces))

ROBOTS_TXT = st.lists(
    st.builds(
        lambda user_agent, rules: '\n'.join([f'User-agent: {user_agent}', *rules]),
        st.sampled_from(['*', 'crawlee', 'googlebot']),
        st.lists(st.builds('{}: {}'.format, st.sampled_from(['Allow', 'Disallow', 'disallow']), ROBOTS_TXT_PATHS)),
    ),
    max_size=3,
).map('\n'.join)
"""robots.txt files made of `User-agent` groups with `Allow` and `Disallow` rules."""

URL_PATHS = st.lists(st.sampled_from([p for p in PATH_PIECES if p not in {'*', '$'}]), max_size=10).map(
    lambda pieces: '/' + ''.join(pieces)
)

USER_AGENTS = st.sampled_from(['*', 'crawlee', 'other'])


@given(
    body=st.one_of(st.binary(max_size=300), st.text(max_size=300).map(str.encode)),
    bom=st.booleans(),
    path=URL_PATHS,
)
async def test_load_robots_txt_from_arbitrary_bytes(*, body: bytes, bom: bool, path: str) -> None:
    """A robots.txt file of any bytes loads, and its rules, sitemaps, and crawl delay can be read without errors."""
    content = (b'\xef\xbb\xbf' if bom else b'') + body
    response = MagicMock(status_code=200, read=AsyncMock(return_value=content))
    http_client = Mock(send_request=AsyncMock(return_value=response))

    robots = await RobotsTxtFile.load('https://example.com/robots.txt', http_client)

    assert isinstance(robots.is_allowed(f'https://example.com{path}'), bool)
    assert all(URL(sitemap).scheme in {'http', 'https'} for sitemap in robots.get_sitemaps(enqueue_strategy='all'))
    robots.get_crawl_delay()


@given(content=ROBOTS_TXT, bom=st.booleans(), path=URL_PATHS, user_agent=USER_AGENTS)
async def test_loaded_robots_txt_matches_parsed_content(*, content: str, bom: bool, path: str, user_agent: str) -> None:
    """A robots.txt loaded as UTF-8 bytes, with or without a byte order mark, decides like its parsed text."""
    response = MagicMock(
        status_code=200, read=AsyncMock(return_value=(b'\xef\xbb\xbf' if bom else b'') + content.encode())
    )
    http_client = Mock(send_request=AsyncMock(return_value=response))
    url = f'https://example.com{path}'

    loaded = await RobotsTxtFile.load('https://example.com/robots.txt', http_client)
    parsed = await RobotsTxtFile.from_content('https://example.com/robots.txt', content)

    assert loaded.is_allowed(url, user_agent) == parsed.is_allowed(url, user_agent)


@given(
    content=ROBOTS_TXT,
    path=URL_PATHS,
    user_agent=USER_AGENTS,
    scheme_and_port=st.sampled_from([('http', 80), ('https', 443)]),
    port_in_robots_url=st.booleans(),
)
async def test_default_port_does_not_change_decision(
    *, content: str, path: str, user_agent: str, scheme_and_port: tuple[str, int], port_in_robots_url: bool
) -> None:
    """A URL gets the same decision with and without its explicit default port."""
    scheme, port = scheme_and_port
    robots_host = f'example.com:{port}' if port_in_robots_url else 'example.com'
    robots = await RobotsTxtFile.from_content(f'{scheme}://{robots_host}/robots.txt', content)

    assert robots.is_allowed(f'{scheme}://example.com{path}', user_agent) == robots.is_allowed(
        f'{scheme}://example.com:{port}{path}', user_agent
    )


@given(
    prefix=st.text(alphabet='ab/-_~', max_size=6).map(lambda text: '/' + text),
    path=st.text(alphabet='ab/-_~', max_size=10).map(lambda text: '/' + text),
)
async def test_disallow_rule_blocks_exactly_the_paths_it_prefixes(prefix: str, path: str) -> None:
    """A single `Disallow` rule blocks a path if and only if the path starts with the rule's value."""
    robots = await RobotsTxtFile.from_content('https://example.com/robots.txt', f'User-agent: *\nDisallow: {prefix}\n')

    assert robots.is_allowed(f'https://example.com{path}') is not path.startswith(prefix)


@pytest.mark.parametrize(
    'status_code',
    [
        pytest.param(200, id='success'),
        pytest.param(404, id='client-error'),
        pytest.param(500, id='server-error'),
    ],
)
async def test_load_closes_response(status_code: int) -> None:
    """Test that `RobotsTxtFile.load` closes the response, also when the status code leaves the body unread."""
    response = MagicMock(spec=HttpResponse)
    response.status_code = status_code
    response.read = AsyncMock(return_value=b'User-agent: *\nAllow: /')
    http_client = AsyncMock(spec=IHttpClient)
    http_client.send_request.return_value = response

    await RobotsTxtFile.load('http://example.com/robots.txt', http_client)

    response.__aexit__.assert_awaited_once()


async def test_sitemaps_fetched_through_session_proxy() -> None:
    """The sitemaps of a robots.txt file fetched with a session go through the proxy of the session."""
    robots_url = 'https://example.com/robots.txt'
    sitemap_url = 'https://example.com/sitemap.xml'
    robots_response = MagicMock(status_code=200, read=AsyncMock(return_value=f'Sitemap: {sitemap_url}'.encode()))
    sitemap_response = MagicMock(status_code=404)
    http_client = Mock(send_request=AsyncMock(side_effect=[robots_response, sitemap_response]))
    proxy_info = ProxyInfo(url='http://proxy.com:8000', scheme='http', hostname='proxy.com', port=8000)

    robots = await RobotsTxtFile.load(robots_url, http_client, session=Session(proxy_info=proxy_info))
    await robots.parse_sitemaps(enqueue_strategy='same-hostname')

    calls = [(call.args[0], call.kwargs['proxy_info']) for call in http_client.send_request.call_args_list]
    assert calls == [(robots_url, proxy_info), (sitemap_url, proxy_info)]


async def test_find_forwards_timeout_straight_to_send_request() -> None:
    """`RobotsTxtFile.find` passes `timeout` (defaulting to `'default'`) straight to `send_request`."""
    response = MagicMock(spec=HttpResponse)
    response.status_code = 200
    response.read = AsyncMock(return_value=b'User-agent: *\nAllow: /')
    http_client = AsyncMock(spec=IHttpClient)
    http_client.send_request.return_value = response

    await RobotsTxtFile.find('https://example.com/page', http_client)
    http_client.send_request.assert_awaited_once_with(
        'https://example.com/robots.txt', session=None, cookies=None, proxy_info=None, timeout='default'
    )

    http_client.send_request.reset_mock()
    req_timeout = timedelta(seconds=7)
    await RobotsTxtFile.find('https://example.com/page', http_client, timeout=req_timeout)
    http_client.send_request.assert_awaited_once_with(
        'https://example.com/robots.txt', session=None, cookies=None, proxy_info=None, timeout=req_timeout
    )
