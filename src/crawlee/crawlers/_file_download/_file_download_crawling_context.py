from __future__ import annotations

from dataclasses import dataclass, fields
from typing import Self

from typing_extensions import override

from crawlee._types import PageSnapshot
from crawlee._utils.docs import docs_group
from crawlee.crawlers._abstract_http._http_crawling_context import HttpCrawlingContext

from ._filename import get_suggested_filename


@dataclass(frozen=True)
@docs_group('Crawling contexts')
class FileDownloadCrawlingContext(HttpCrawlingContext):
    """The crawling context used by the `FileDownloadCrawler`."""

    suggested_filename: str | None
    """A file name for the downloaded file, safe to use as a single path component.

    It comes from the `Content-Disposition` response header, or from the last path segment of the final URL after
    redirects. It is `None` when neither gives a usable name. Different responses can get the same name, so writing
    each file under this name can overwrite earlier downloads.
    """

    @classmethod
    def from_http_crawling_context(cls, context: HttpCrawlingContext) -> Self:
        """Initialize a new instance from an existing `HttpCrawlingContext`."""
        context_kwargs = {field.name: getattr(context, field.name) for field in fields(context)}
        suggested_filename = get_suggested_filename(
            content_disposition=context.http_response.headers.get('content-disposition'),
            url=context.request.loaded_url or context.request.url,
        )
        return cls(suggested_filename=suggested_filename, **context_kwargs)

    @override
    async def get_snapshot(self) -> PageSnapshot:
        # Downloaded files are binary and streamed bodies cannot be re-read, so there is no page to snapshot.
        return PageSnapshot()
