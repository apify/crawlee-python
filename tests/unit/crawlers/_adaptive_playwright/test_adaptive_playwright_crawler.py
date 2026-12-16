from __future__ import annotations

import sys
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, Mock, patch

import pytest

from crawlee._types import HttpHeaders
from crawlee.crawlers import AdaptivePlaywrightCrawler, AdaptivePlaywrightCrawlingContext, RenderingTypePrediction
from crawlee.crawlers._adaptive_playwright._rendering_type_predictor import DefaultRenderingTypePredictor
from crawlee.crawlers._beautifulsoup._beautifulsoup_parser import BeautifulSoupParser
from crawlee.http_clients import HttpCrawlingResult, HttpResponse, ImpitHttpClient

if TYPE_CHECKING:
    from collections.abc import Callable

    from crawlee.crawlers._abstract_http import HttpCrawlerOptions


@pytest.mark.parametrize(
    'optional_module_name',
    [
        pytest.param('playwright', id='playwright'),
        pytest.param('rapidfuzz', id='rapidfuzz'),
        pytest.param('sklearn', id='sklearn'),
    ],
)
@pytest.mark.usefixtures('_restore_crawlers_binding')
def test_import_error_handled(optional_module_name: str) -> None:
    """Verify missing optional adaptive dependencies raise ImportError."""
    # Block the package and all its cached submodules to prevent submodule cache entries
    # from bypassing the blocked top-level package.
    blocked = {
        mod_name: None
        for mod_name in sys.modules
        if mod_name == optional_module_name or mod_name.startswith(f'{optional_module_name}.')
    }

    with patch.dict('sys.modules', blocked):
        for mod_name in list(sys.modules):
            if mod_name == 'crawlee.crawlers' or mod_name.startswith('crawlee.crawlers._adaptive_playwright'):
                sys.modules.pop(mod_name, None)

        with pytest.raises(ImportError):
            from crawlee.crawlers import AdaptivePlaywrightCrawler  # noqa: F401 PLC0415


def test_static_crawler_http_client_lifecycle() -> None:
    """Manage a custom static sub-crawler HTTP client in additional context managers only when distinct."""
    shared_http_client = ImpitHttpClient()
    static_http_client = ImpitHttpClient()

    crawler_with_static_client = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        http_client=shared_http_client,
        static_crawler_specific_kwargs={'http_client': static_http_client},
    )
    assert static_http_client in crawler_with_static_client._additional_context_managers
    assert shared_http_client not in crawler_with_static_client._additional_context_managers

    crawler_with_shared_client = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        http_client=shared_http_client,
    )
    assert shared_http_client not in crawler_with_shared_client._additional_context_managers


@pytest.mark.parametrize(
    'crawler_factory',
    [
        pytest.param(
            lambda static_kwargs, **kwargs: AdaptivePlaywrightCrawler(
                static_parser=BeautifulSoupParser(),
                static_crawler_specific_kwargs=static_kwargs,
                **kwargs,
            ),
            id='init',
        ),
        pytest.param(
            lambda static_kwargs, **kwargs: AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
                static_crawler_specific_kwargs=static_kwargs,
                **kwargs,
            ),
            id='beautifulsoup-factory',
        ),
        pytest.param(
            lambda static_kwargs, **kwargs: AdaptivePlaywrightCrawler.with_parsel_static_parser(
                static_crawler_specific_kwargs=static_kwargs,
                **kwargs,
            ),
            id='parsel-factory',
        ),
    ],
)
async def test_static_crawler_specific_kwargs_applied(
    crawler_factory: Callable[..., AdaptivePlaywrightCrawler[Any, Any, Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Apply static_crawler_specific_kwargs only to the static sub-crawler during execution."""
    shared_http_client = ImpitHttpClient()
    static_http_client = ImpitHttpClient()
    static_navigation_timeout = timedelta(seconds=17)

    response = Mock(spec=HttpResponse)
    response.http_version = 'HTTP/1.1'
    response.status_code = 404
    response.headers = HttpHeaders({})
    response.read = AsyncMock(return_value=b'<h1>Static page</h1>')

    static_crawl_mock = AsyncMock(return_value=HttpCrawlingResult(http_response=response))
    static_cleanup_mock = AsyncMock(wraps=static_http_client.cleanup)
    shared_crawl_mock = AsyncMock(side_effect=AssertionError('Shared HTTP client should not be used for static crawl'))
    monkeypatch.setattr(static_http_client, 'crawl', static_crawl_mock)
    monkeypatch.setattr(static_http_client, 'cleanup', static_cleanup_mock)
    monkeypatch.setattr(shared_http_client, 'crawl', shared_crawl_mock)

    predictor = DefaultRenderingTypePredictor()
    monkeypatch.setattr(
        predictor,
        'predict',
        Mock(return_value=RenderingTypePrediction(rendering_type='static', detection_probability_recommendation=0.0)),
    )

    static_kwargs: HttpCrawlerOptions[Any] = {
        'http_client': static_http_client,
        'navigation_timeout': static_navigation_timeout,
        'ignore_http_error_status_codes': [404],
    }

    crawler = crawler_factory(
        static_kwargs,
        rendering_type_predictor=predictor,
        http_client=shared_http_client,
        ignore_http_error_status_codes=[500],
        playwright_crawler_specific_kwargs={'navigation_timeout': timedelta(seconds=90)},
    )

    assert crawler._ignore_http_error_status_codes == {500}

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        await context.push_data({'url': context.request.url})

    await crawler.run(['https://example.com'])

    static_crawl_mock.assert_awaited_once()
    call_timeout = static_crawl_mock.call_args.kwargs['timeout']
    assert timedelta(0) < call_timeout <= static_navigation_timeout
    shared_crawl_mock.assert_not_awaited()
    static_cleanup_mock.assert_awaited_once()
    assert static_http_client.active is False
    assert crawler.statistics.state.http_only_request_handler_runs == 1
    assert crawler.statistics.state.browser_request_handler_runs == 0
    assert (await crawler.get_data()).items == [{'url': 'https://example.com'}]
