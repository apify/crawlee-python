from __future__ import annotations

import asyncio
import logging
import time
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest
from bs4 import BeautifulSoup
from parsel import Selector
from playwright.async_api import Frame, async_playwright

from crawlee.crawlers._playwright._snapshot import PageSnapshot, take_page_snapshot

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

PARAGRAPH_PAGE = """
<html>
<body>
  <p id="paragraph">before <iframe srcdoc="<div id='in-frame'>Inside iframe</div>"></iframe> after</p>
</body>
</html>
"""

LOGGER = logging.getLogger('test_snapshot')

TIMEOUT = timedelta(seconds=5)


async def _parse_with_parsel(text: str) -> Selector:
    return Selector(text)


async def _parse_with_lxml_soup(text: str) -> BeautifulSoup:
    return BeautifulSoup(text, 'lxml')


async def _parse_with_html_parser_soup(text: str) -> BeautifulSoup:
    return BeautifulSoup(text, 'html.parser')


async def _parse_with_html5lib_soup(text: str) -> BeautifulSoup:
    return BeautifulSoup(text, 'html5lib')


async def _parse_as_text(text: str) -> str:
    return text


async def _snapshot(page: Page, **kwargs: Any) -> PageSnapshot:
    return await take_page_snapshot(page, logger=LOGGER, timeout=TIMEOUT, **kwargs)


async def _load(page: Page, content: str) -> None:
    await page.set_content(content)
    for frame in page.frames[1:]:
        await frame.wait_for_load_state()


@pytest.fixture
async def page() -> AsyncIterator[Page]:
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        page = await browser.new_page()
        await _load(page, PAGE)
        yield page
        await browser.close()


async def test_includes_shadow_roots_and_iframes(page: Page) -> None:
    """Test that the snapshot holds the content of open shadow roots and iframes."""
    selector = await (await _snapshot(page)).parse(_parse_with_parsel)

    assert selector.css('#light::text').get() == 'Light DOM'
    assert selector.css('#host > #in-shadow::text').get() == 'Inside shadow root'
    assert selector.css('#nested-host > #in-nested-shadow::text').get() == 'Inside nested shadow root'
    assert selector.css('.crawlee-iframe-replacement > #in-frame::text').get() == 'Inside iframe'
    assert selector.css('.crawlee-iframe-replacement > #in-frame-gt::text').get() == 'a > b'
    assert selector.css('.crawlee-iframe-replacement > #in-shadow-frame::text').get() == (
        'Inside iframe in shadow root'
    )
    assert selector.css('iframe').get() is None
    assert 'data-crawlee-iframe' not in selector.get()


async def test_includes_iframes_with_beautifulsoup(page: Page) -> None:
    """Test that the iframes are replaced in a `BeautifulSoup` parse result too."""
    soup = await (await _snapshot(page)).parse(_parse_with_lxml_soup)

    assert soup.select_one('.crawlee-iframe-replacement > #in-frame').get_text() == 'Inside iframe'
    assert soup.select_one('#host > #in-shadow').get_text() == 'Inside shadow root'
    assert soup.select('iframe') == []


async def test_ignore_shadow_roots(page: Page) -> None:
    """Test that `ignore_shadow_roots` leaves out shadow roots and the iframes in them."""
    selector = await (await _snapshot(page, ignore_shadow_roots=True)).parse(_parse_with_parsel)

    assert selector.css('#in-shadow').get() is None
    assert selector.css('#in-shadow-frame').get() is None
    assert selector.css('.crawlee-iframe-replacement > #in-frame::text').get() == 'Inside iframe'


async def test_ignore_iframes(page: Page) -> None:
    """Test that `ignore_iframes` leaves the iframes as they are."""
    selector = await (await _snapshot(page, ignore_iframes=True)).parse(_parse_with_parsel)

    assert selector.css('#host > #in-shadow::text').get() == 'Inside shadow root'
    assert selector.css('.crawlee-iframe-replacement').get() is None
    assert selector.css('iframe#frame').get() is not None
    assert selector.css('iframe#shadow-frame').get() is not None


async def test_ignore_both_matches_page_content(page: Page) -> None:
    """Test that the snapshot equals `page.content()` when both options are on."""
    snapshot = await _snapshot(page, ignore_shadow_roots=True, ignore_iframes=True)

    assert snapshot.html == await page.content()
    assert snapshot.iframe_contents == {}


async def test_page_is_left_unchanged(page: Page) -> None:
    """Test that taking the snapshot doesn't change the page."""
    before = await page.content()
    await _snapshot(page)

    assert await page.content() == before
    assert 'data-crawlee-iframe' not in await page.content()
    assert await page.evaluate("document.getElementById('host').children.length") == 0


@pytest.mark.parametrize(
    'parse_text',
    [
        pytest.param(_parse_with_parsel, id='parsel'),
        pytest.param(_parse_with_lxml_soup, id='beautifulsoup-lxml'),
        pytest.param(_parse_with_html_parser_soup, id='beautifulsoup-html.parser'),
    ],
)
async def test_iframe_in_paragraph_keeps_paragraph(page: Page, parse_text: Any) -> None:
    """Test that the text after an iframe in a paragraph stays in the paragraph."""
    await _load(page, PARAGRAPH_PAGE)
    parsed = await (await _snapshot(page)).parse(parse_text)

    if isinstance(parsed, Selector):
        assert parsed.css('#paragraph > .crawlee-iframe-replacement > #in-frame::text').get() == 'Inside iframe'
        assert parsed.css('#paragraph::text').getall()[-1].strip() == 'after'
    else:
        assert parsed.select_one('#paragraph > .crawlee-iframe-replacement > #in-frame').get_text() == 'Inside iframe'
        assert list(parsed.select_one('#paragraph').strings)[-1].strip() == 'after'


async def test_noscript_matches_page_content(page: Page) -> None:
    """Test that the content of `<noscript>` comes out as in `page.content()`, without escaping."""
    await _load(page, '<html><body><noscript><img src="/a.jpg"></noscript><div id="host"></div></body></html>')
    await page.evaluate(
        """document.getElementById('host').attachShadow({ mode: 'open' }).innerHTML =
            '<noscript><img src="/b.jpg"></noscript>'"""
    )
    snapshot = await _snapshot(page)
    selector = await snapshot.parse(_parse_with_parsel)

    assert selector.css('body > noscript img::attr(src)').get() == '/a.jpg'
    assert selector.css('#host > noscript img::attr(src)').get() == '/b.jpg'
    assert '&lt;img' not in snapshot.html
    assert (await _snapshot(page, ignore_shadow_roots=True, ignore_iframes=True)).html == await page.content()


@pytest.mark.parametrize(
    'parse_text',
    [
        pytest.param(_parse_with_parsel, id='parsel'),
        pytest.param(_parse_with_lxml_soup, id='beautifulsoup-lxml'),
        pytest.param(_parse_with_html_parser_soup, id='beautifulsoup-html.parser'),
        pytest.param(_parse_with_html5lib_soup, id='beautifulsoup-html5lib'),
    ],
)
@pytest.mark.parametrize(
    ('body', 'expected'),
    [
        pytest.param('<script>var a = 1;</script>', ['script'], id='only-script'),
        pytest.param('<noscript></div></noscript><p>one</p>', ['noscript', 'p'], id='stray-div-end-tag'),
        pytest.param('<noscript></body></noscript><p>one</p>', ['noscript', 'p'], id='stray-body-end-tag'),
        pytest.param(
            '<p>one</p><noscript><body><b>n</b></noscript><p>two</p>', ['p', 'noscript', 'p'], id='stray-body-tag'
        ),
        pytest.param('<noscript></body></noscript>one <b>two</b> three', ['noscript', 'b'], id='text-after-body'),
    ],
)
async def test_iframe_content_stays_in_replacement(page: Page, parse_text: Any, body: str, expected: list[str]) -> None:
    """Test that the whole body of an iframe ends up in the replacement, and the page after it stays as it is."""
    await _load(page, f'<html><body><iframe srcdoc="<body>{body}</body>"></iframe><p id=after>After</p></body></html>')
    snapshot = await _snapshot(page)
    parsed = await snapshot.parse(parse_text)
    expected_text = await parse_text(f'<html><body>{snapshot.iframe_contents["0"]}</body></html>')

    if isinstance(parsed, Selector):
        children = [element.root.tag for element in parsed.css('.crawlee-iframe-replacement > *')]
        text = ''.join(parsed.css('.crawlee-iframe-replacement ::text').getall())
        assert text == ''.join(expected_text.css('html ::text').getall())
        assert parsed.css('#after::text').get() == 'After'
        assert len(parsed.css('html')) == 1
        assert len(parsed.css('body')) == 1
    else:
        children = [element.name for element in parsed.select('.crawlee-iframe-replacement > *')]
        assert parsed.select_one('.crawlee-iframe-replacement').get_text() == expected_text.get_text()
        assert parsed.select_one('#after').get_text() == 'After'
        assert len(parsed.select('html')) == 1
    assert children == expected


async def test_iframe_with_trusted_types_is_read(page: Page) -> None:
    """Test that the content of an iframe whose document enforces Trusted Types is read."""
    csp = "<meta http-equiv=&quot;Content-Security-Policy&quot; content=&quot;require-trusted-types-for 'script'&quot;>"
    body = '<body><noscript><p>n</p></noscript><p id=in-frame>Inside</p></body>'
    await _load(page, f'<html><body><iframe srcdoc="{csp}{body}"></iframe></body></html>')
    assert 'TrustedHTML' in await page.frames[1].evaluate(
        "() => { try { document.body.innerHTML = '<p></p>'; return ''; } catch (error) { return error.message; } }"
    )
    selector = await (await _snapshot(page)).parse(_parse_with_parsel)

    assert selector.css('.crawlee-iframe-replacement > #in-frame::text').get() == 'Inside'
    assert selector.css('.crawlee-iframe-replacement > noscript').get() is not None
    assert selector.css('iframe').get() is None


async def test_other_parse_results_get_the_replaced_html(page: Page) -> None:
    """Test that a parser with a result that can't be changed gets the HTML with the iframes replaced."""
    text = await (await _snapshot(page)).parse(_parse_as_text)

    assert '<div class="crawlee-iframe-replacement"><p id="in-frame">Inside iframe</p></div>' in text
    assert text.count('<div class="crawlee-iframe-replacement">') == 3
    assert 'data-crawlee-iframe' not in text


def test_replaced_html_with_greater_than_in_attribute() -> None:
    """Test that an iframe is replaced when an attribute value holds a `>`, which older browsers don't escape."""
    snapshot = PageSnapshot(
        html='<p><iframe title="a > b" data-mark="0"></iframe><iframe data-mark="1" title="c > d"></iframe></p>',
        iframe_attribute='data-mark',
        iframe_contents={'0': 'zero', '1': 'one'},
    )

    assert snapshot.html_with_iframe_contents() == (
        '<p><div class="crawlee-iframe-replacement">zero</div><div class="crawlee-iframe-replacement">one</div></p>'
    )


async def test_iframe_without_body(page: Page) -> None:
    """Test that an iframe with an SVG document gives its root element, without waiting for a `body`."""
    svg = "<svg xmlns='http://www.w3.org/2000/svg'><circle id='circle' r='1'/></svg>"
    await _load(page, f'<html><body><iframe src="data:image/svg+xml,{svg}"></iframe></body></html>')
    started = time.monotonic()
    selector = await (await _snapshot(page)).parse(_parse_with_parsel)

    assert time.monotonic() - started < 2
    assert selector.css('.crawlee-iframe-replacement circle').get() is not None


async def test_unresponsive_iframe_is_left_as_it_is(
    page: Page, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that an iframe that doesn't respond within the timeout stays as a tag, and the others are still read."""
    original_evaluate = Frame.evaluate

    async def evaluate(frame: Frame, expression: str, arg: Any = None) -> Any:
        if 'in-frame-gt' in await frame.content():
            await asyncio.sleep(60)
        return await original_evaluate(frame, expression, arg)

    monkeypatch.setattr(Frame, 'evaluate', evaluate)
    started = time.monotonic()
    with caplog.at_level(logging.WARNING, logger=LOGGER.name):
        snapshot = await take_page_snapshot(page, logger=LOGGER, timeout=timedelta(seconds=1))
    selector = await snapshot.parse(_parse_with_parsel)

    assert time.monotonic() - started < 5
    assert selector.css('.crawlee-iframe-replacement > #in-frame::text').get() == 'Inside iframe'
    assert selector.css('iframe#frame-gt').get() is not None
    assert 'data-crawlee-iframe' not in selector.get()
    assert [record.message for record in caplog.records] == ['Failed to extract iframe content: TimeoutError()']


async def test_failing_iframe_is_left_as_it_is(
    page: Page, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that an iframe whose content can't be read stays as a tag, and a warning goes to the given logger."""

    async def evaluate(_frame: Frame, _expression: str, _arg: Any = None) -> Any:
        raise RuntimeError('Frame was detached')

    monkeypatch.setattr(Frame, 'evaluate', evaluate)
    with caplog.at_level(logging.WARNING, logger=LOGGER.name):
        selector = await (await _snapshot(page)).parse(_parse_with_parsel)

    assert selector.css('#host > #in-shadow::text').get() == 'Inside shadow root'
    assert selector.css('.crawlee-iframe-replacement').get() is None
    assert len(selector.css('iframe')) == 3
    assert {record.name for record in caplog.records} == {LOGGER.name}
    assert len(caplog.records) == 3
