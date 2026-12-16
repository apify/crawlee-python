from __future__ import annotations

from dataclasses import fields
from unittest.mock import AsyncMock, Mock

from crawlee.crawlers import AdaptivePlaywrightCrawlingContext, PlaywrightCrawlingContext
from crawlee.crawlers._parsel._parsel_parser import ParselParser


async def test_browser_parsed_content_uses_rendered_dom() -> None:
    """Browser HTML mode parses the rendered page while preserving the original HTTP response."""
    source = b'<h1>Initial</h1>'
    page = Mock(evaluate=AsyncMock(return_value=None), content=AsyncMock(return_value='<h1>Rendered</h1>'))
    response = Mock(status=200, headers={'content-type': 'text/html'}, body=AsyncMock(return_value=source))
    kwargs = {field.name: Mock() for field in fields(PlaywrightCrawlingContext)}
    kwargs.update(page=page, response=response)
    context = PlaywrightCrawlingContext(**kwargs)

    adaptive = await AdaptivePlaywrightCrawlingContext.from_playwright_crawling_context(context, ParselParser())

    assert adaptive.parsed_content.css('h1::text').get() == 'Rendered'
    assert await adaptive.http_response.read() == source


async def test_browser_parsed_content_keeps_non_html_response() -> None:
    """Non-HTML responses keep the static parser result and do not read the browser DOM."""
    source = b'{"name": "value"}'
    page = Mock(evaluate=AsyncMock(return_value=None), content=AsyncMock(return_value='<html></html>'))
    response = Mock(status=200, headers={'content-type': 'application/json'}, body=AsyncMock(return_value=source))
    kwargs = {field.name: Mock() for field in fields(PlaywrightCrawlingContext)}
    kwargs.update(page=page, response=response)
    context = PlaywrightCrawlingContext(**kwargs)

    adaptive = await AdaptivePlaywrightCrawlingContext.from_playwright_crawling_context(context, ParselParser())

    assert adaptive.parsed_content.type == 'json'
    assert adaptive.parsed_content.get() == {'name': 'value'}
    page.content.assert_not_awaited()
