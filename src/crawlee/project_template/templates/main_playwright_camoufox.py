# % extends 'main.py'

# % block import
from camoufox import AsyncNewBrowser
from typing_extensions import override

from crawlee._utils.context import ensure_context
from crawlee.browsers import PlaywrightBrowserPlugin, PlaywrightBrowserController, BrowserPool
from crawlee.crawlers import PlaywrightCrawler
from crawlee.errors import BrowserLaunchError
# % endblock

# % block http_client_import
# % endblock

# % block pre_main
class CamoufoxPlugin(PlaywrightBrowserPlugin):
    """Example browser plugin that uses Camoufox Browser, but otherwise keeps the functionality of
    PlaywrightBrowserPlugin."""

    @ensure_context
    @override
    async def new_browser(self) -> PlaywrightBrowserController:
        if not self._playwright:
            raise RuntimeError('Playwright browser plugin is not initialized.')

        try:
            browser = await AsyncNewBrowser(self._playwright, headless=True)
        except Exception as exc:
            # End the crawl, since no other request would get a browser either.
            raise BrowserLaunchError('Failed to launch Camoufox') from exc

        return PlaywrightBrowserController(
            browser=browser,
            max_open_pages_per_browser=1,  #  Increase, if camoufox can handle it in your usecase.
            header_generator=None,  #  This turns off the crawlee header_generation. Camoufox has its own.
        )
# % endblock

# % block context_manager
BrowserPool(plugins=[CamoufoxPlugin()]) as browser_pool
# % endblock

# % block instantiation
crawler = PlaywrightCrawler(
    max_requests_per_crawl=10,
    request_handler=router,
    browser_pool=browser_pool,
)
# % endblock
