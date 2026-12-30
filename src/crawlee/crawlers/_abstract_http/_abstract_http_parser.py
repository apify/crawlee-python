from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Generic

from crawlee._utils.blocked import RETRY_CSS_SELECTORS
from crawlee._utils.docs import docs_group
from crawlee._utils.html import get_declared_html_encoding
from crawlee.crawlers._types import BlockedInfo

from ._http_crawling_context import TParseResult, TSelectResult
from ._utf8_http_response import Utf8HttpResponse

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from crawlee.http_clients import HttpResponse


@docs_group('HTTP parsers')
class AbstractHttpParser(ABC, Generic[TParseResult, TSelectResult]):
    """Parser used for parsing HTTP response and inspecting parsed result to find links or detect blocking."""

    @abstractmethod
    async def parse(self, response: HttpResponse) -> TParseResult:
        """Parse HTTP response.

        Args:
            response: HTTP response to be parsed.

        Returns:
            Parsed HTTP response.
        """

    async def parse_with_encoding(self, response: HttpResponse, encoding: str) -> TParseResult:
        """Parse HTTP response whose body has the given encoding, regardless of the encoding it declares.

        The default implementation calls `parse` with the body converted to UTF-8, and with a `Content-Type` header that
        declares it. Override this method if your parser doesn't decode the body.

        Args:
            response: HTTP response to be parsed.
            encoding: Python codec to decode the response body with.

        Returns:
            Parsed HTTP response.
        """
        return await self.parse(await Utf8HttpResponse.from_response(response, encoding))

    @abstractmethod
    async def parse_text(self, text: str) -> TParseResult:
        """Parse text containing html.

        Args:
            text: String containing html.

        Returns:
            Parsed text.
        """

    @abstractmethod
    async def select(self, parsed_content: TParseResult, selector: str) -> Sequence[TSelectResult]:
        """Use css selector to select page element and return it.

        Args:
            parsed_content: Content where the page element will be located.
            selector: Css selector used to locate desired html element.

        Returns:
            Selected element.
        """

    def is_blocked(self, parsed_content: TParseResult) -> BlockedInfo:
        """Detect if blocked and return BlockedInfo with additional information.

        Default implementation that expects `is_matching_selector` abstract method to be implemented.
        Override this method if your parser has different way of blockage detection.

        Args:
            parsed_content: Parsed HTTP response. Result of `parse` method.

        Returns:
            `BlockedInfo` object that contains non-empty string description of reason if blockage was detected. Empty
            string in reason signifies no blockage detected.
        """
        reason = ''
        if parsed_content is not None:
            matched_selectors = [
                selector for selector in RETRY_CSS_SELECTORS if self.is_matching_selector(parsed_content, selector)
            ]

            if matched_selectors:
                reason = (
                    f'Assuming the session is blocked - HTTP response matched the following selectors: '
                    f'{"; ".join(matched_selectors)}'
                )

        return BlockedInfo(reason=reason)

    @abstractmethod
    def is_matching_selector(self, parsed_content: TParseResult, selector: str) -> bool:
        """Find if selector has match in parsed content.

        Args:
            parsed_content: Parsed HTTP response. Result of `parse` method.
            selector: String used to define matching pattern.

        Returns:
            True if selector has match in parsed content.
        """

    @abstractmethod
    def find_links(self, parsed_content: TParseResult, selector: str, *, attribute: str) -> Iterable[str]:
        """Find all links in result using selector.

        Args:
            parsed_content: Parsed HTTP response. Result of `parse` method.
            selector: String used to define matching pattern for finding links.
            attribute: Which node attribute to extract the links from.

        Returns:
            Iterable of strings that contain found links.
        """


async def parse_http_response(
    parser: AbstractHttpParser[TParseResult, TSelectResult],
    response: HttpResponse,
    *,
    suggested_encoding: str | None = None,
    forced_encoding: str | None = None,
) -> TParseResult:
    """Parse HTTP response with the encoding options of the crawler applied.

    Args:
        parser: The parser to use.
        response: HTTP response to be parsed.
        suggested_encoding: The Python codec for a page that declares no encoding.
        forced_encoding: The Python codec for the page, whatever encoding it declares.

    Returns:
        Parsed HTTP response.
    """
    encoding = forced_encoding
    if encoding is None and suggested_encoding is not None:
        declared_encoding = get_declared_html_encoding(await response.read(), response.headers.get('content-type'))
        encoding = None if declared_encoding else suggested_encoding

    if encoding is None:
        return await parser.parse(response)
    return await parser.parse_with_encoding(response, encoding)
