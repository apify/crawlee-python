from __future__ import annotations

from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from crawlee.browsers import BrowserPool, StagehandBrowserPlugin
from crawlee.crawlers import AdaptivePlaywrightCrawler, BasicCrawler, HttpCrawler, PlaywrightCrawler, StagehandCrawler
from crawlee.http_clients import HttpResponse, ImpitHttpClient
from crawlee.sessions import SessionPool

if TYPE_CHECKING:
    from collections.abc import Callable


@pytest.mark.parametrize(
    ('create_crawler', 'crawler_options', 'expected_ignore_tls_errors'),
    [
        pytest.param(BasicCrawler, {}, False, id='basic'),
        pytest.param(HttpCrawler, {}, False, id='http'),
        pytest.param(HttpCrawler, {'ignore_tls_errors': True}, True, id='http-ignored'),
        pytest.param(PlaywrightCrawler, {}, False, id='playwright'),
        pytest.param(PlaywrightCrawler, {'ignore_tls_errors': True}, True, id='playwright-ignored'),
        pytest.param(
            lambda **options: PlaywrightCrawler(browser_pool=BrowserPool(), **options),
            {'ignore_tls_errors': True},
            True,
            id='playwright-pool-ignored',
        ),
        pytest.param(StagehandCrawler, {}, False, id='stagehand'),
        pytest.param(StagehandCrawler, {'ignore_tls_errors': True}, True, id='stagehand-ignored'),
        pytest.param(
            lambda **options: StagehandCrawler(browser_pool=BrowserPool(plugins=[StagehandBrowserPlugin()]), **options),
            {'ignore_tls_errors': True},
            True,
            id='stagehand-pool-ignored',
        ),
        pytest.param(AdaptivePlaywrightCrawler.with_parsel_static_parser, {}, False, id='adaptive'),
        pytest.param(
            AdaptivePlaywrightCrawler.with_parsel_static_parser,
            {'ignore_tls_errors': True},
            True,
            id='adaptive-ignored',
        ),
    ],
)
async def test_robots_txt_ignore_tls_errors(
    monkeypatch: pytest.MonkeyPatch,
    create_crawler: Callable[..., BasicCrawler],
    crawler_options: dict[str, Any],
    *,
    expected_ignore_tls_errors: bool,
) -> None:
    """A robots.txt request ignores TLS certificate errors only in a crawler with `ignore_tls_errors`."""
    response = MagicMock(
        spec=HttpResponse,
        status_code=200,
        headers={},
        url='https://site.placeholder.com/robots.txt',
        headers_set_cookie=[],
        read=AsyncMock(return_value=b'User-agent: *\nDisallow: /private'),
    )
    fetch = AsyncMock(return_value=response)
    monkeypatch.setattr(ImpitHttpClient, '_fetch', fetch)
    session_pool = SessionPool(max_pool_size=1)
    crawler = create_crawler(session_pool=session_pool, respect_robots_txt_file=True, **crawler_options)

    async with session_pool:
        assert await crawler._is_allowed_based_on_robots_txt_file('https://site.placeholder.com/private') is False

    assert fetch.call_args.kwargs['ignore_tls_errors'] is expected_ignore_tls_errors
