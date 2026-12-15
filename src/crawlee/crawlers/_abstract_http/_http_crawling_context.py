from __future__ import annotations

from dataclasses import dataclass, fields
from typing import Generic

from typing_extensions import Self, TypeVar

from crawlee._types import BasicCrawlingContext, EnqueueLinksFunction, ExtractLinksFunction, PageSnapshot
from crawlee._utils.docs import docs_group
from crawlee._utils.html import decode_html_body, get_declared_html_encoding
from crawlee.http_clients import HttpCrawlingResult, HttpResponse

TParseResult = TypeVar('TParseResult')
TSelectResult = TypeVar('TSelectResult')

_MARKUP_MEDIA_TYPES = frozenset({'text/html', 'text/xml', 'application/xhtml+xml', 'application/xml'})


@dataclass(frozen=True)
@docs_group('Crawling contexts')
class HttpCrawlingContext(BasicCrawlingContext, HttpCrawlingResult):
    """The crawling context used by the `AbstractHttpCrawler`."""

    @classmethod
    def from_basic_crawling_context(cls, context: BasicCrawlingContext, http_response: HttpResponse) -> Self:
        """Initialize a new instance from an existing `BasicCrawlingContext`."""
        context_kwargs = {field.name: getattr(context, field.name) for field in fields(context)}
        return cls(http_response=http_response, **context_kwargs)

    async def get_snapshot(self) -> PageSnapshot:
        """Get snapshot of crawled page.

        The HTML is decoded with the charset the page declares. An HTML or XML page that declares none is decoded as
        UTF-8 with undecodable bytes replaced. Any other body is kept only if it is valid UTF-8, so a binary body gives
        a snapshot with no HTML.
        """
        body = await self.http_response.read()
        content_type = self.http_response.headers.get('content-type')
        encoding = get_declared_html_encoding(body, content_type)
        if encoding is not None:
            return PageSnapshot(html=decode_html_body(body, encoding))
        media_type = (content_type or '').split(';')[0].strip().lower()
        if media_type in _MARKUP_MEDIA_TYPES:
            return PageSnapshot(html=decode_html_body(body, 'utf-8'))
        try:
            return PageSnapshot(html=body.decode('utf-8'))
        except UnicodeDecodeError:
            return PageSnapshot()


@dataclass(frozen=True)
@docs_group('Crawling contexts')
class ParsedHttpCrawlingContext(HttpCrawlingContext, Generic[TParseResult]):
    """The crawling context used by `AbstractHttpCrawler`.

    It provides access to key objects as well as utility functions for handling crawling tasks.
    """

    parsed_content: TParseResult
    enqueue_links: EnqueueLinksFunction
    extract_links: ExtractLinksFunction

    @classmethod
    def from_http_crawling_context(
        cls,
        context: HttpCrawlingContext,
        parsed_content: TParseResult,
        enqueue_links: EnqueueLinksFunction,
        extract_links: ExtractLinksFunction,
    ) -> Self:
        """Initialize a new instance from an existing `HttpCrawlingContext`."""
        context_kwargs = {field.name: getattr(context, field.name) for field in fields(context)}
        return cls(
            parsed_content=parsed_content, enqueue_links=enqueue_links, extract_links=extract_links, **context_kwargs
        )
