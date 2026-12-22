from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from parsel import Selector
from playwright.async_api import async_playwright

from crawlee.crawlers._playwright._snapshot import get_page_html

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from playwright.async_api import Page

PAGE = """
<html>
<body>
  <p id="light">Light DOM</p>
  <div id="host"></div>
  <iframe id="frame" srcdoc="<p id='in-frame'>Inside iframe</p>"></iframe>
  <iframe id="frame-gt" srcdoc="<p id='in-frame-gt'>a &gt; b</p><a title='x > y'>link</a>"></iframe>
  <script>
    const shadow = document.getElementById('host').attachShadow({ mode: 'open' });
    shadow.innerHTML = `
      <p id="in-shadow">Inside shadow root</p>
      <div id="nested-host"></div>
      <iframe id="shadow-frame" srcdoc="<p id='in-shadow-frame'>Inside iframe in shadow root</p>"></iframe>`;
    shadow.getElementById('nested-host').attachShadow({ mode: 'open' }).innerHTML =
      '<p id="in-nested-shadow">Inside nested shadow root</p>';
  </script>
</body>
</html>
"""


@pytest.fixture
async def page() -> AsyncIterator[Page]:
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        page = await browser.new_page()
        await page.set_content(PAGE)
        for frame in page.frames[1:]:
            await frame.wait_for_load_state()
        yield page
        await browser.close()


async def test_includes_shadow_roots_and_iframes(page: Page) -> None:
    selector = Selector(await get_page_html(page))

    assert selector.css('#light::text').get() == 'Light DOM'
    assert selector.css('#host > #in-shadow::text').get() == 'Inside shadow root'
    assert selector.css('#nested-host > #in-nested-shadow::text').get() == 'Inside nested shadow root'
    assert selector.css('.crawlee-iframe-replacement > #in-frame::text').get() == 'Inside iframe'
    assert selector.css('.crawlee-iframe-replacement > #in-frame-gt::text').get() == 'a > b'
    assert selector.css('.crawlee-iframe-replacement > #in-shadow-frame::text').get() == (
        'Inside iframe in shadow root'
    )
    assert selector.css('iframe').get() is None
    assert selector.css('[data-crawlee-iframe-id]').get() is None


async def test_ignore_shadow_roots(page: Page) -> None:
    selector = Selector(await get_page_html(page, ignore_shadow_roots=True))

    assert selector.css('#in-shadow').get() is None
    assert selector.css('#in-shadow-frame').get() is None
    assert selector.css('.crawlee-iframe-replacement > #in-frame::text').get() == 'Inside iframe'


async def test_ignore_iframes(page: Page) -> None:
    selector = Selector(await get_page_html(page, ignore_iframes=True))

    assert selector.css('#host > #in-shadow::text').get() == 'Inside shadow root'
    assert selector.css('.crawlee-iframe-replacement').get() is None
    assert selector.css('iframe#frame').get() is not None
    assert selector.css('iframe#shadow-frame').get() is not None


async def test_ignore_both_matches_page_content(page: Page) -> None:
    assert await get_page_html(page, ignore_shadow_roots=True, ignore_iframes=True) == await page.content()


async def test_page_is_left_unchanged(page: Page) -> None:
    before = await page.content()
    await get_page_html(page)

    assert await page.content() == before
    assert await page.evaluate("document.querySelectorAll('[data-crawlee-iframe-id]').length") == 0
    assert await page.evaluate("document.getElementById('host').children.length") == 0
