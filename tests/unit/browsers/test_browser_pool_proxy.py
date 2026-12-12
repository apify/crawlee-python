from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from crawlee.browsers import BrowserPool, PlaywrightBrowserPlugin


def _controller() -> MagicMock:
    controller = MagicMock()
    controller.has_free_capacity = True
    controller.AUTOMATION_LIBRARY = 'playwright'
    return controller


@pytest.mark.parametrize(
    ('browser_per_proxy', 'expect_reuse'),
    [
        pytest.param(False, True, id='shared-browser'),
        pytest.param(True, False, id='browser-per-proxy'),
    ],
)
async def test_pick_browser_respects_browser_per_proxy(*, browser_per_proxy: bool, expect_reuse: bool) -> None:
    plugin = PlaywrightBrowserPlugin()
    pool = BrowserPool(plugins=[plugin], browser_per_proxy=browser_per_proxy)
    controller = _controller()
    pool._active_browsers.append(controller)
    pool._browser_proxy_urls[controller] = 'http://proxy-a:8000'

    assert (pool._pick_browser_with_free_capacity(plugin, 'http://proxy-a:8000') is controller) is True
    assert (pool._pick_browser_with_free_capacity(plugin, 'http://proxy-b:8000') is controller) is expect_reuse
    assert (pool._pick_browser_with_free_capacity(plugin, None) is controller) is expect_reuse
