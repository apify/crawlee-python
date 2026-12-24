from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Literal

from bs4 import BeautifulSoup, Tag
from typing_extensions import override

from crawlee._utils.docs import docs_group
from crawlee._utils.html import decode_html_body, get_html_encoding
from crawlee.crawlers._abstract_http import AbstractHttpParser

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from crawlee.http_clients import HttpResponse


@docs_group('HTTP parsers')
class BeautifulSoupParser(AbstractHttpParser[BeautifulSoup, Tag]):
    """Parser for parsing HTTP response using `BeautifulSoup`."""

    def __init__(self, parser: BeautifulSoupParserType = 'lxml') -> None:
        self._parser = parser

    @override
    async def parse(self, response: HttpResponse) -> BeautifulSoup:
        body = await response.read()
        content_type = response.headers.get('content-type')
        return await asyncio.to_thread(self._parse_body, body, content_type)

    @override
    async def parse_with_encoding(self, response: HttpResponse, encoding: str) -> BeautifulSoup:
        body = await response.read()
        content_type = response.headers.get('content-type')
        return await asyncio.to_thread(self._parse_body, body, content_type, encoding)

    @override
    async def parse_text(self, text: str) -> BeautifulSoup:
        return await asyncio.to_thread(BeautifulSoup, text, features=self._parser)

    @override
    def is_matching_selector(self, parsed_content: Tag, selector: str) -> bool:
        return parsed_content.select_one(selector) is not None

    @override
    async def select(self, parsed_content: Tag, selector: str) -> Sequence[Tag]:
        return tuple(match for match in parsed_content.select(selector))

    @override
    def find_links(self, parsed_content: Tag, selector: str, *, attribute: str) -> Iterable[str]:
        link: Tag
        urls: list[str] = []
        for link in parsed_content.select(selector):
            url = link.attrs.get(attribute)
            if url:
                urls.append(url.strip())
        return urls

    def _parse_body(self, body: bytes, content_type: str | None, encoding: str | None = None) -> BeautifulSoup:
        encoding = get_html_encoding(body, content_type, forced=encoding)
        if encoding is None:
            return BeautifulSoup(body, features=self._parser)
        return BeautifulSoup(decode_html_body(body, encoding), features=self._parser)


BeautifulSoupParserType = Literal['html.parser', 'lxml', 'xml', 'html5lib']
