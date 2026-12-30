from __future__ import annotations

from dataclasses import dataclass, field, fields
from typing import TYPE_CHECKING, Generic, Self, TypeVar

from crawlee._types import BasicCrawlingContext, EnqueueLinksFunction, ExtractLinksFunction, PageSnapshot
from crawlee._utils.docs import docs_group
from crawlee._utils.html import decode_html_body, get_html_encoding
from crawlee._utils.http import parse_content_type_media_type

if TYPE_CHECKING:
    from crawlee.http_clients import HttpResponse

TParseResult = TypeVar('TParseResult')
TSelectResult = TypeVar('TSelectResult')

_MARKUP_MEDIA_TYPES = frozenset({'text/html', 'text/xml', 'application/xhtml+xml', 'application/xml'})


@dataclass(frozen=True)
@docs_group('Crawling contexts')
class HttpCrawlingContext(BasicCrawlingContext):
    """The crawling context used by the `AbstractHttpCrawler`."""

    http_response: HttpResponse
    """The HTTP response received from the server."""

    _suggested_encoding: str | None = field(default=None, kw_only=True, repr=False)
    _forced_encoding: str | None = field(default=None, kw_only=True, repr=False)

    @classmethod
    def from_basic_crawling_context(
        cls,
        context: BasicCrawlingContext,
        http_response: HttpResponse,
        *,
        suggested_encoding: str | None = None,
        forced_encoding: str | None = None,
    ) -> Self:
        """Initialize a new instance from an existing `BasicCrawlingContext`.

        Args:
            context: The context to extend.
            http_response: The HTTP response received from the server.
            suggested_encoding: The Python codec for a page that declares no encoding.
            forced_encoding: The Python codec for the page, whatever encoding it declares.
        """
        context_kwargs = {field.name: getattr(context, field.name) for field in fields(context)}
        return cls(
            http_response=http_response,
            _suggested_encoding=suggested_encoding,
            _forced_encoding=forced_encoding,
            **context_kwargs,
        )

    async def get_snapshot(self) -> PageSnapshot:
        """Get snapshot of crawled page.

        An HTML or XML page is decoded with the charset it declares, or as UTF-8 with undecodable bytes replaced when
        it declares none. The `force_response_encoding` and `suggest_response_encoding` options of the crawler take
        precedence over the declared charset and over UTF-8, respectively. With one of them set, a body of another
        `text/*` type or with no `Content-Type` is decoded in the same way. Any other body is kept only if it is valid
        UTF-8, so a binary body gives a snapshot with no HTML, even when its `Content-Type` declares a charset.
        """
        body = await self.http_response.read()
        content_type = self.http_response.headers.get('content-type')
        media_type = parse_content_type_media_type(content_type)
        has_encoding_option = bool(self._suggested_encoding or self._forced_encoding)
        may_be_text = not media_type or media_type.startswith('text/')
        if media_type in _MARKUP_MEDIA_TYPES or (has_encoding_option and may_be_text):
            encoding = get_html_encoding(
                body, content_type, suggested=self._suggested_encoding, forced=self._forced_encoding
            )
            return PageSnapshot(html=decode_html_body(body, encoding or 'utf-8'))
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
