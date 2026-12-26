from __future__ import annotations

from typing import TYPE_CHECKING, Any

from typing_extensions import TypeVar

from crawlee._utils.docs import docs_group
from crawlee.browsers import BrowserPool
from crawlee.browsers._stagehand_browser_plugin import StagehandBrowserPlugin
from crawlee.crawlers import PlaywrightCrawler
from crawlee.statistics import StatisticsState

from ._stagehand_crawling_context import (
    StagehandCrawlingContext,
    StagehandPostNavCrawlingContext,
    StagehandPreNavCrawlingContext,
)

if TYPE_CHECKING:
    from datetime import timedelta
    from pathlib import Path
    from typing import Unpack

    from crawlee.browsers import StagehandOptions
    from crawlee.crawlers._basic import BasicCrawlerOptions
    from crawlee.crawlers._playwright._types import GotoOptions


TStatisticsState = TypeVar('TStatisticsState', bound=StatisticsState, default=StatisticsState)


@docs_group('Crawlers')
class StagehandCrawler(
    PlaywrightCrawler[
        StagehandPreNavCrawlingContext,
        StagehandPostNavCrawlingContext,
        StagehandCrawlingContext,
        TStatisticsState,
    ]
):
    """A web crawler that integrates Stagehand AI-powered browser automation with Crawlee.

    `StagehandCrawler` builds on top of `PlaywrightCrawler`, inheriting all of its features. It uses
    `StagehandBrowserPlugin` to manage Stagehand sessions. Stagehand creates and manages the browser instance - either
    locally via a bundled Chromium binary, or remotely via Browserbase cloud - and Playwright connects to it via
    the Chrome DevTools Protocol (CDP).

    Because Stagehand relies on CDP, only Chromium is supported. Not all Playwright browser and context configuration
    options are available - browser settings are limited to the subset accepted by Stagehand's `BrowserLaunchOptions`
    (such as `headless`, `args`, `viewport`, `proxy`, `locale`, and `executable_path`). Full browser fingerprinting
    (canvas, WebGL, screen properties) and incognito pages are not supported; fingerprint-consistent HTTP headers
    (`User-Agent`, `Accept`, `sec-ch-ua`) are still injected automatically.

    Each page in the crawling context is a `StagehandPage`, which extends the standard Playwright `Page` with the
    following AI methods:

    - `page.act(**kwargs)` - perform an action on the page using natural language
    - `page.extract(**kwargs)` - extract structured data from the page with AI
    - `page.observe(**kwargs)` - get AI-suggested actions available on the page
    - `page.execute(**kwargs)` - run an autonomous multi-step agent

    Stagehand configuration (model, API key, environment) is provided via `stagehand_options`.
    By default, the crawler runs locally using the `openai/gpt-5.4-nano` model.

    ### Usage

    ```python
    import asyncio
    from crawlee.crawlers import StagehandCrawler, StagehandCrawlingContext
    from crawlee.browsers import StagehandOptions

    crawler = StagehandCrawler(
        stagehand_options=StagehandOptions(
            model_api_key='sk-...',
            model='openai/gpt-5.4-nano',
        ),
    )

    @crawler.router.default_handler
    async def handler(context: StagehandCrawlingContext) -> None:
        context.log.info('Processing %s ...', context.request.url)

        # Use standard Playwright methods alongside AI methods.
        await context.page.act(input='Click the accept cookies button if present')

        data = await context.page.extract(instruction='Get the article title and author')

        await context.push_data(data)

    asyncio.run(crawler.run(['https://example.com']))
    ```
    """

    _PRE_NAV_CONTEXT_CLASS = StagehandPreNavCrawlingContext
    _POST_NAV_CONTEXT_CLASS = StagehandPostNavCrawlingContext
    _CRAWLING_CONTEXT_CLASS = StagehandCrawlingContext

    def __init__(
        self,
        *,
        stagehand_options: StagehandOptions | None = None,
        browser_pool: BrowserPool | None = None,
        user_data_dir: str | Path | None = None,
        headless: bool | None = None,
        browser_launch_options: dict[str, Any] | None = None,
        browser_new_context_options: dict[str, Any] | None = None,
        goto_options: GotoOptions | None = None,
        navigation_timeout: timedelta | None = None,
        save_response_cookies: bool = True,
        ignore_tls_errors: bool = False,
        **kwargs: Unpack[BasicCrawlerOptions[StagehandCrawlingContext, TStatisticsState]],
    ) -> None:
        """Initialize a new instance.

        Args:
            stagehand_options: Stagehand-specific configuration (model, API key, env, etc.).
                Cannot be specified if `browser_pool` is provided.
            browser_pool: A pre-configured `BrowserPool`. All plugins must be instances of `StagehandBrowserPlugin`.
                If omitted, a pool is created automatically from the other browser arguments. Keep a pool passed in
                open with `async with` until every crawler using it has finished.
            user_data_dir: Path to a user data directory, which stores browser session data like cookies and
                local storage. Cannot be specified if `browser_pool` is provided.
            headless: Whether to run the browser in headless mode. Defaults to the value from the crawler's
                `Configuration`. Cannot be specified if `browser_pool` is provided.
            browser_launch_options: Keyword arguments for browser launch passed to Stagehand's `BrowserLaunchOptions`
                (a subset of Playwright's launch options). Supported keys include `args`, `executable_path`, `proxy`,
                `viewport`, `locale`, and others. Cannot be specified if `browser_pool` is provided.
            browser_new_context_options: Keyword arguments for browser context creation, merged with
                `browser_launch_options`. Options that map to `BrowserLaunchOptions` take effect on the first page;
                subsequent pages reuse the existing session context. Cannot be specified if `browser_pool` is provided.
            goto_options: Additional options passed to Stagehand's `Page.goto()`. The `timeout` option is not
                supported - use `navigation_timeout` instead.
            navigation_timeout: Timeout for the navigation phase (from opening the page to calling the request handler).
            Defaults to one minute.
            save_response_cookies: Whether to save the cookies of the page and the robots.txt responses to the session.
            ignore_tls_errors: Whether the browser ignores TLS certificate errors of the pages, by setting
                `ignore_https_errors` in Stagehand's `BrowserLaunchOptions`. The certificates are verified by default.
                The option applies to the robots.txt requests too, and to `context.send_request`, unless the crawler
                has another `http_client` than the default `PlaywrightHttpClient`. With a `browser_pool`, the option
                covers only these requests of the crawler, and the pages follow `ignore_https_errors` in the launch
                options of the pool's plugins. Cannot be specified with `env='BROWSERBASE'`, where Stagehand doesn't
                apply the launch options.
            kwargs: Additional keyword arguments forwarded to `BasicCrawler`.
        """
        if browser_pool is not None:
            self._validate_browser_pool(browser_pool)
            if any(
                param is not None
                for param in (
                    stagehand_options,
                    user_data_dir,
                    headless,
                    browser_launch_options,
                    browser_new_context_options,
                )
            ):
                raise ValueError(
                    'Cannot specify `stagehand_options`, `user_data_dir`, `headless`, '
                    '`browser_launch_options`, `browser_new_context_options` when `browser_pool` is provided.'
                )

        def build_browser_pool() -> BrowserPool:
            launch_options = dict(browser_launch_options or {})
            if headless is not None:
                launch_options['headless'] = headless
            if ignore_tls_errors:
                launch_options['ignore_https_errors'] = True

            return BrowserPool(
                plugins=[
                    StagehandBrowserPlugin(
                        stagehand_options=stagehand_options,
                        user_data_dir=user_data_dir,
                        browser_launch_options=launch_options or None,
                        browser_new_context_options=browser_new_context_options,
                    )
                ]
            )

        # A subclass can pass `super().__init__()` another configuration than the one the crawler has, and the default
        # browser pool must read that one.
        if (configuration := kwargs.get('configuration')) is not None:
            self._service_locator.set_init_configuration(configuration)

        browser_pool = self._own_or_borrow(browser_pool, build_browser_pool)

        if ignore_tls_errors:
            for plugin in browser_pool.plugins:
                if isinstance(plugin, StagehandBrowserPlugin) and plugin.stagehand_options.env != 'LOCAL':
                    raise ValueError(
                        "Cannot specify `ignore_tls_errors` with `env='BROWSERBASE'` in the Stagehand options. The "
                        'browser launch options, which carry `ignore_https_errors`, apply only to a local browser.'
                    )

        super().__init__(
            browser_pool=browser_pool,
            goto_options=goto_options,
            navigation_timeout=navigation_timeout,
            save_response_cookies=save_response_cookies,
            ignore_tls_errors=ignore_tls_errors,
            **kwargs,
        )

    @staticmethod
    def _validate_browser_pool(pool: BrowserPool) -> None:
        invalid = next(
            (
                plugin
                for plugin in pool.plugins
                if plugin.AUTOMATION_LIBRARY != StagehandBrowserPlugin.AUTOMATION_LIBRARY
            ),
            None,
        )
        if invalid:
            raise ValueError(
                f'All BrowserPool plugins must be StagehandBrowserPlugin instances. Invalid plugins: {invalid}'
            )
