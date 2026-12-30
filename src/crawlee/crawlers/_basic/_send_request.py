from __future__ import annotations

import base64
import json as json_module
from typing import TYPE_CHECKING, TypedDict
from urllib.parse import urlencode

from yarl import URL

from crawlee._types import HttpHeaders
from crawlee.http_clients._base import _CROSS_ORIGIN_HEADERS, _REQUEST_BODY_HEADERS, _is_cross_origin

if TYPE_CHECKING:
    from collections.abc import Mapping

    from crawlee._request import CrawlingRequest
    from crawlee._types import HttpMethod, HttpPayload, JsonSerializable
    from crawlee.sessions import SessionCookies


class _HttpClientArguments(TypedDict):
    url: str
    method: HttpMethod
    headers: HttpHeaders
    payload: HttpPayload | None


def prepare_send_request_arguments(
    request: CrawlingRequest,
    *,
    url: str | None,
    method: HttpMethod | None,
    payload: HttpPayload | None,
    json: JsonSerializable,
    form: Mapping[str, str] | None,
    params: Mapping[str, str | int | float] | None,
    headers: HttpHeaders | dict[str, str] | None,
    auth: tuple[str, str] | None,
    cookies: SessionCookies | None,
) -> _HttpClientArguments:
    """Combine the arguments of `context.send_request` with the crawled request they default to."""
    if sum(body is not None for body in (payload, json, form)) > 1:
        raise ValueError('At most one of `payload`, `json` and `form` can be specified.')

    if url is None:
        url = request.url

    if method is None:
        method = request.method

    content_type = None
    if json is not None:
        payload = json_module.dumps(json).encode()
        content_type = 'application/json'
    elif form is not None:
        payload = urlencode(form).encode()
        content_type = 'application/x-www-form-urlencoded'
    elif payload is None and method not in {'GET', 'HEAD'}:
        payload = request.payload

    # The body headers of the crawled request don't fit another body, and its credentials and `Host` another origin.
    dropped_headers: set[str] = set()
    if payload != request.payload:
        dropped_headers |= _REQUEST_BODY_HEADERS
    if _is_cross_origin(URL(request.url), URL(url)):
        dropped_headers |= _CROSS_ORIGIN_HEADERS
    if cookies is not None:
        # A `Cookie` header wins over `cookies` in the HTTP client.
        dropped_headers.add('cookie')

    combined_headers = {key: value for key, value in request.headers.items() if key not in dropped_headers}
    if content_type is not None:
        combined_headers['content-type'] = content_type
    combined_headers |= HttpHeaders(headers or {})
    if auth is not None:
        combined_headers['authorization'] = f'Basic {base64.b64encode(":".join(auth).encode()).decode()}'

    if params is not None:
        url = str(URL(url, encoded=True).with_query(params))

    return {'url': url, 'method': method, 'headers': HttpHeaders(combined_headers), 'payload': payload}
