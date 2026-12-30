from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from typing_extensions import override

from crawlee._types import HttpHeaders
from crawlee._utils.html import decode_html_body
from crawlee._utils.http import parse_content_type_media_type
from crawlee.http_clients import HttpResponse

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


class Utf8HttpResponse(HttpResponse):
    """A view of an HTTP response with the body converted to UTF-8 and declared as such in the `Content-Type` header.

    It leaves the original response unchanged.
    """

    def __init__(self, response: HttpResponse, body: bytes) -> None:
        self._response = response
        self._body = body
        # The charset needs some media type, and this one says no more about the body than a missing header.
        media_type = parse_content_type_media_type(response.headers.get('content-type')) or 'application/octet-stream'
        self._headers = HttpHeaders({**response.headers, 'content-type': f'{media_type}; charset=utf-8'})

    @classmethod
    async def from_response(cls, response: HttpResponse, encoding: str) -> Utf8HttpResponse:
        """Convert the body of the response from the given encoding.

        Args:
            response: The response to convert.
            encoding: The Python codec to decode its body with.
        """
        body = await response.read()
        return cls(response, await asyncio.to_thread(_convert_to_utf8, body, encoding))

    @property
    @override
    def url(self) -> str:
        return self._response.url

    @property
    @override
    def http_version(self) -> str:
        return self._response.http_version

    @property
    @override
    def status_code(self) -> int:
        return self._response.status_code

    @property
    @override
    def headers(self) -> HttpHeaders:
        return self._headers

    @property
    @override
    def headers_set_cookie(self) -> list[str]:
        return self._response.headers_set_cookie

    @override
    async def read(self) -> bytes:
        return self._body

    @override
    async def read_stream(self) -> AsyncIterator[bytes]:
        yield self._body

    @override
    async def aclose(self) -> None:
        await self._response.aclose()


def _convert_to_utf8(body: bytes, encoding: str) -> bytes:
    # Some Python codecs decode to lone surrogates, which UTF-8 can't encode.
    return decode_html_body(body, encoding).encode('utf-8', 'replace')
