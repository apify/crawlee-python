from __future__ import annotations

import sys
from unittest.mock import patch

import pytest

from crawlee.crawlers import AdaptivePlaywrightCrawler
from crawlee.http_clients import ImpitHttpClient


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
    """Manage a distinct static sub-crawler HTTP client in additional context managers."""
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

    crawler_with_default_client = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser()
    static_default_clients = [
        cm
        for cm in crawler_with_default_client._additional_context_managers
        if isinstance(cm, ImpitHttpClient) and cm is not crawler_with_default_client._http_client
    ]
    assert len(static_default_clients) == 1
