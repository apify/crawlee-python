from __future__ import annotations

from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from crawlee.crawlers import AdaptivePlaywrightCrawler, BasicCrawler, HttpCrawler, PlaywrightCrawler
from crawlee.http_clients import HttpResponse, ImpitHttpClient
from crawlee.sessions import SessionPool

if TYPE_CHECKING:
    from collections.abc import Callable


@pytest.mark.parametrize(
    ('create_crawler', 'crawler_options', 'expected_cookies'),
    [
        pytest.param(BasicCrawler, {}, {'user': '1', 'sid': '2'}, id='basic'),
        pytest.param(HttpCrawler, {}, {'user': '1', 'sid': '2'}, id='http'),
        pytest.param(HttpCrawler, {'save_response_cookies': False}, {'user': '1'}, id='http-saving-disabled'),
        pytest.param(PlaywrightCrawler, {}, {'user': '1', 'sid': '2'}, id='playwright'),
        pytest.param(
            PlaywrightCrawler, {'save_response_cookies': False}, {'user': '1'}, id='playwright-saving-disabled'
        ),
        pytest.param(AdaptivePlaywrightCrawler.with_parsel_static_parser, {}, {'user': '1', 'sid': '2'}, id='adaptive'),
        pytest.param(
            AdaptivePlaywrightCrawler.with_parsel_static_parser,
            {'save_response_cookies': False},
            {'user': '1'},
            id='adaptive-saving-disabled',
        ),
    ],
)
async def test_robots_txt_cookies(
    monkeypatch: pytest.MonkeyPatch,
    create_crawler: Callable[..., BasicCrawler],
    crawler_options: dict[str, Any],
    expected_cookies: dict[str, str],
) -> None:
    """A robots.txt request sends the session cookies, and `save_response_cookies` controls saving the new ones."""
    response = MagicMock(
        spec=HttpResponse,
        status_code=200,
        headers={},
        url='https://site.placeholder.com/robots.txt',
        headers_set_cookie=['sid=2'],
        read=AsyncMock(return_value=b'User-agent: *\nDisallow: /private'),
    )
    fetch = AsyncMock(return_value=response)
    monkeypatch.setattr(ImpitHttpClient, '_fetch', fetch)
    session_pool = SessionPool(max_pool_size=1, create_session_settings={'cookies': {'user': '1'}})
    crawler = create_crawler(session_pool=session_pool, respect_robots_txt_file=True, **crawler_options)

    async with session_pool:
        assert await crawler._is_allowed_based_on_robots_txt_file('https://site.placeholder.com/private') is False
        session = await session_pool.get_session()

    assert fetch.call_args.kwargs['headers']['cookie'] == 'user=1'
    assert {cookie['name']: cookie['value'] for cookie in session.cookies.get_cookies_as_dicts()} == expected_cookies
