from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
from playwright.async_api import Browser, BrowserContext, Page
from playwright.async_api import Error as PlaywrightError

from crawlee._types import HttpHeaders
from crawlee.browsers import PlaywrightBrowserController, PlaywrightPersistentBrowser
from crawlee.fingerprint_suite import HeaderGenerator
from crawlee.proxy_configuration import ProxyInfo


async def test_memory_leak_on_concurrent_context_creation() -> None:
    """Test that only one browser context is created when multiple pages are opened concurrently."""

    # Prepare mocked browser with relevant methods and attributes
    mocked_browser = AsyncMock()
    mocked_context_launcher = AsyncMock()
    mocked_context = AsyncMock(spec=BrowserContext)

    mocked_context_launcher.return_value = mocked_context
    mocked_context.new_page.return_value = AsyncMock(spec=Page)

    async def delayed_launch_persistent_context(*args: Any, **kwargs: Any) -> Any:
        """Ensure that both calls to create context overlap in time."""
        await asyncio.sleep(5)  # Simulate delay in creation to make sure race condition happens
        return await mocked_context_launcher(*args, **kwargs)

    mocked_browser.launch_persistent_context = delayed_launch_persistent_context

    # Create minimal instance of PlaywrightBrowserController with mocked browser
    controller = PlaywrightBrowserController(
        PlaywrightPersistentBrowser(mocked_browser, None, browser_launch_options={}),
        header_generator=None,
        fingerprint_generator=None,
    )

    # Both calls will try to create browser context at the same time, but only one context should be created.
    await asyncio.gather(controller.new_page(), controller.new_page())

    assert mocked_context_launcher.call_count == 1


@pytest.mark.parametrize(
    'use_incognito_pages',
    [
        pytest.param(True, id='incognito'),
        pytest.param(False, id='persistent'),
    ],
)
@pytest.mark.parametrize(
    ('ignore_tls_errors', 'context_options', 'expected'),
    [
        pytest.param(True, None, True, id='intercepting-proxy'),
        pytest.param(False, None, None, id='regular-proxy'),
        pytest.param(True, {'ignore_https_errors': False}, True, id='overrides-context-option'),
    ],
)
async def test_proxy_ignore_tls_errors_reaches_context(
    *,
    ignore_tls_errors: bool,
    context_options: dict[str, Any] | None,
    expected: bool | None,
    use_incognito_pages: bool,
) -> None:
    """Test that a proxy with `ignore_tls_errors` makes the browser context ignore TLS certificate errors."""
    browser_context = AsyncMock(spec=BrowserContext)
    browser_context.new_page.return_value = Mock(spec=Page)
    browser = AsyncMock(spec=Browser, contexts=[])
    browser.new_context.return_value = browser_context
    controller = PlaywrightBrowserController(browser, use_incognito_pages=use_incognito_pages, header_generator=None)
    proxy_info = ProxyInfo(
        url='http://proxy.example.com:8080',
        scheme='http',
        hostname='proxy.example.com',
        port=8080,
        ignore_tls_errors=ignore_tls_errors,
    )

    await controller.new_page(browser_new_context_options=context_options, proxy_info=proxy_info)

    assert browser.new_context.call_args.kwargs.get('ignore_https_errors') is expected


def _mocked_browser() -> AsyncMock:
    """Return a mocked Chromium browser whose `new_context` creates a context able to open a page."""
    browser = AsyncMock()
    browser.contexts = []
    browser.browser_type.name = 'chromium'
    context = AsyncMock(spec=BrowserContext)
    page = AsyncMock(spec=Page)
    page.context = context
    page.is_closed.return_value = False
    context.new_page.return_value = page
    browser.new_context.return_value = context
    return browser


async def test_context_user_agent_follows_generated_header() -> None:
    """Without a fingerprint, the context gets the generated desktop `User-Agent` header as its user agent."""
    header_generator = Mock(spec=HeaderGenerator)
    header_generator.get_specific_headers.return_value = HttpHeaders({'User-Agent': 'Generated/1.0'})
    browser = _mocked_browser()
    controller = PlaywrightBrowserController(browser, header_generator=header_generator)

    await controller.new_page()

    assert browser.new_context.call_args.kwargs['user_agent'] == 'Generated/1.0'
    assert header_generator.get_specific_headers.call_args.kwargs['device'] == 'desktop'


@pytest.mark.parametrize(
    ('context_options', 'expected_user_agent'),
    [
        pytest.param({'user_agent': 'Mine/1.0'}, 'Mine/1.0', id='explicit-user-agent'),
        pytest.param({'extra_http_headers': {'user-agent': 'Header/1.0'}}, 'Header/1.0', id='lowercase-header'),
    ],
)
async def test_context_user_agent_respects_context_options(
    context_options: dict[str, Any], expected_user_agent: str
) -> None:
    """A `user_agent` or `User-Agent` header passed in `browser_new_context_options` wins over the generated one."""
    browser = _mocked_browser()
    controller = PlaywrightBrowserController(browser)

    await controller.new_page(browser_new_context_options=context_options)

    assert browser.new_context.call_args.kwargs['user_agent'] == expected_user_agent


async def test_persistent_context_keeps_launch_user_agent() -> None:
    """A `user_agent` in the launch options of a persistent browser is not replaced by the generated one."""
    mocked_browser_type = AsyncMock()
    mocked_browser_type.name = 'chromium'
    context = AsyncMock(spec=BrowserContext)
    context.new_page.return_value = AsyncMock(spec=Page)
    mocked_browser_type.launch_persistent_context.return_value = context
    browser = PlaywrightPersistentBrowser(
        mocked_browser_type, None, browser_launch_options={'user_agent': 'Launch/1.0'}
    )
    controller = PlaywrightBrowserController(browser)

    await controller.new_page()

    assert mocked_browser_type.launch_persistent_context.call_args.kwargs['user_agent'] == 'Launch/1.0'


async def test_user_agent_data_follows_generated_client_hints() -> None:
    """In Chromium, `navigator.userAgentData` gets the brands and platform of the generated client hint headers."""
    header_generator = Mock(spec=HeaderGenerator)
    header_generator.get_specific_headers.return_value = HttpHeaders(
        {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/156.0.7392.54 Safari/537.36',
            'sec-ch-ua': '"Chromium";v="156", "Google Chrome";v="156", "Not.A/Brand";v="99"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"Windows"',
        }
    )
    browser = _mocked_browser()
    controller = PlaywrightBrowserController(browser, header_generator=header_generator)

    page = await controller.new_page()

    context = browser.new_context.return_value
    # The `user_agent` option would empty the brands in workers.
    assert 'user_agent' not in browser.new_context.call_args.kwargs
    context.new_cdp_session.assert_awaited_once_with(page)
    method, params = context.new_cdp_session.return_value.send.call_args.args
    assert method == 'Emulation.setUserAgentOverride'
    assert params['userAgent'] == header_generator.get_specific_headers.return_value['User-Agent']
    metadata = params['userAgentMetadata']
    assert metadata['brands'] == [
        {'brand': 'Chromium', 'version': '156'},
        {'brand': 'Google Chrome', 'version': '156'},
        {'brand': 'Not.A/Brand', 'version': '99'},
    ]
    assert metadata['fullVersionList'] == [
        {'brand': 'Chromium', 'version': '156.0.7392.54'},
        {'brand': 'Google Chrome', 'version': '156.0.7392.54'},
        {'brand': 'Not.A/Brand', 'version': '99.0.0.0'},
    ]
    assert metadata['platform'] == 'Windows'
    assert metadata['mobile'] is False


async def test_user_agent_data_unchanged_with_explicit_user_agent() -> None:
    """With a `user_agent` in the context options, `navigator.userAgentData` is left to the browser."""
    browser = _mocked_browser()
    controller = PlaywrightBrowserController(browser)

    await controller.new_page(browser_new_context_options={'user_agent': 'Mine/1.0'})

    browser.new_context.return_value.new_cdp_session.assert_not_called()


async def test_page_closed_during_user_agent_override_is_not_tracked() -> None:
    """A page that closes while its user agent is applied is returned, but doesn't stay in `pages`."""
    browser = _mocked_browser()
    context = browser.new_context.return_value
    page = context.new_page.return_value

    async def close_page(_: Page) -> None:
        page.is_closed.return_value = True
        raise PlaywrightError('Target page, context or browser has been closed')

    context.new_cdp_session.side_effect = close_page
    controller = PlaywrightBrowserController(browser)

    assert await controller.new_page() is page
    assert controller.pages == []
    assert controller.has_free_capacity


async def test_failed_user_agent_override_keeps_open_page() -> None:
    """A page whose user agent can't be applied, but that stays open, is returned and tracked."""
    browser = _mocked_browser()
    context = browser.new_context.return_value
    context.new_cdp_session.side_effect = PlaywrightError('Protocol error')
    controller = PlaywrightBrowserController(browser)

    page = await controller.new_page()

    assert controller.pages == [page]


@pytest.mark.parametrize(
    'close_error',
    [
        pytest.param(PlaywrightError('Target page, context or browser has been closed'), id='closed-browser'),
        pytest.param(PermissionError('Permission denied'), id='failed-har-export'),
    ],
)
async def test_incognito_context_close_error_is_not_raised(close_error: Exception) -> None:
    """Closing an incognito page doesn't raise when its context fails to close."""
    browser = _mocked_browser()
    context = browser.new_context.return_value
    context.close.side_effect = close_error
    controller = PlaywrightBrowserController(browser, use_incognito_pages=True)
    page = await controller.new_page()
    context.new_page.return_value.is_closed.return_value = True

    await page.close()

    context.close.assert_awaited_once_with()


async def test_incognito_page_left_open_keeps_context() -> None:
    """The context of an incognito page that `run_before_unload` leaves open closes with the next page close."""
    browser = _mocked_browser()
    context = browser.new_context.return_value
    original_close = context.new_page.return_value.close
    controller = PlaywrightBrowserController(browser, use_incognito_pages=True)
    page = await controller.new_page()

    await page.close(run_before_unload=True)
    original_close.assert_awaited_once_with(run_before_unload=True)
    context.close.assert_not_awaited()

    context.new_page.return_value.is_closed.return_value = True
    await page.close()
    context.close.assert_awaited_once_with()


@pytest.mark.parametrize(
    ('failing_method', 'error', 'close_error'),
    [
        pytest.param('new_page', PlaywrightError('Page crashed'), None, id='failed-page-stuck-close'),
        pytest.param(
            'new_cdp_session', asyncio.CancelledError(), PermissionError('Denied'), id='cancelled-setup-failed-close'
        ),
    ],
)
async def test_failed_incognito_page_closes_context(
    failing_method: str,
    error: BaseException,
    close_error: Exception | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An incognito page that fails to open closes its context, and a failed or stuck close keeps the error."""
    monkeypatch.setattr(PlaywrightBrowserController, '_CONTEXT_CLOSE_TIMEOUT', timedelta(milliseconds=10))
    browser = _mocked_browser()
    context = browser.new_context.return_value
    getattr(context, failing_method).side_effect = error
    context.close.side_effect = close_error or asyncio.Event().wait
    controller = PlaywrightBrowserController(browser, use_incognito_pages=True)

    with pytest.raises(type(error)):
        await asyncio.wait_for(controller.new_page(), timeout=5)

    context.close.assert_awaited_once_with()
