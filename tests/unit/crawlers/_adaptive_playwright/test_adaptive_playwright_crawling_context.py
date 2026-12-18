from __future__ import annotations

from dataclasses import fields
from unittest.mock import AsyncMock, Mock

import pytest

from crawlee.crawlers import AdaptivePlaywrightCrawlingContext, PlaywrightCrawlingContext
from crawlee.crawlers._parsel._parsel_parser import ParselParser


@pytest.mark.parametrize(
    ('content_type', 'source', 'expected_type'),
    [
        pytest.param('Text/HTML; charset=utf-8', b'<h1>Initial</h1>', 'html', id='rendered-html'),
        pytest.param('application/json', b'{"name": "value"}', 'json', id='json'),
        pytest.param('text/html', b'  {"name": "value"}', 'json', id='json-served-as-html'),
    ],
)
async def test_browser_parsed_content(content_type: str, source: bytes, expected_type: str) -> None:
    """Only HTML documents should use the rendered DOM."""
    page = Mock(evaluate=AsyncMock(return_value=None), content=AsyncMock(return_value='<h1>Rendered</h1>'))
    response = Mock(
        status=200,
        headers={'content-type': content_type},
        headers_array=AsyncMock(return_value=[]),
        body=AsyncMock(return_value=source),
    )
    kwargs = {field.name: Mock() for field in fields(PlaywrightCrawlingContext)}
    kwargs.update(page=page, response=response)
    context = PlaywrightCrawlingContext(**kwargs)

    adaptive = await AdaptivePlaywrightCrawlingContext.from_playwright_crawling_context(context, ParselParser())

    assert adaptive.parsed_content.type == expected_type
    if expected_type == 'html':
        assert adaptive.parsed_content.css('h1::text').get() == 'Rendered'
        page.content.assert_awaited_once()
    else:
        assert adaptive.parsed_content.get() == {'name': 'value'}
        page.content.assert_not_awaited()
    assert await adaptive.http_response.read() == source
