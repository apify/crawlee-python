from __future__ import annotations

import re
from copy import deepcopy
from logging import getLogger
from typing import TYPE_CHECKING

from crawlee._request import Request
from crawlee._utils.docs import docs_group
from crawlee._utils.urls import validate_http_url
from crawlee._utils.web import is_status_code_successful
from crawlee.errors import HttpStatusCodeError

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Mapping

    from crawlee._types import HttpHeaders, HttpMethod, HttpPayload, JsonSerializable
    from crawlee.http_clients._types import IHttpClient
    from crawlee.proxy_configuration import ProxyInfo

logger = getLogger(__name__)

_URL_NO_COMMAS_REGEX = re.compile(
    r'https?://(www\.)?([^\W_][-\w@:%._+~#=]{0,254}[^\W_]|[^\W_])'
    r'\.(xn--[a-z0-9-]{1,59}|[a-z]{2,63}|[^\W\d_]{2,63})(:\d{1,5})?'
    r"(/[-\w@:%+.~#?&/=()'*]*|[?#][-\w@:%+.~#?&/=()'*]+)?",
    re.IGNORECASE,
)
"""Match a URL up to the first comma, so that the URLs of a CSV file aren't merged."""


@docs_group('Functions')
async def requests_from_url(
    url: str,
    http_client: IHttpClient,
    *,
    regex: re.Pattern[str] | None = None,
    proxy_info: ProxyInfo | None = None,
    method: HttpMethod = 'GET',
    headers: HttpHeaders | dict[str, str] | None = None,
    payload: HttpPayload | str | None = None,
    label: str | None = None,
    user_data: Mapping[str, JsonSerializable] | None = None,
    always_enqueue: bool = False,
) -> AsyncGenerator[Request]:
    """Download a list of URLs, such as a text file or a Google Sheets CSV export, and yield a request for each URL.

    The list is downloaded with a `GET` request once the iteration starts. The request options apply to the yielded
    requests, not to the download.

    ### Usage

    ```python
    from crawlee.http_clients import ImpitHttpClient
    from crawlee.request_loaders import RequestList, requests_from_url

    request_list = RequestList(requests_from_url('https://example.com/urls.txt', ImpitHttpClient()))
    ```

    Args:
        url: The URL of the list.
        http_client: The HTTP client to use for downloading the list.
        regex: The pattern of the URLs to extract, matched against each line of the list. Each whole match is a URL. By
            default, all HTTP and HTTPS URLs are extracted, each up to the first comma.
        proxy_info: The proxy to use for downloading the list.
        method: The HTTP method of the requests.
        headers: The HTTP headers of the requests.
        payload: The body of the requests.
        label: The label of the requests.
        user_data: The user data of the requests. Each request gets its own copy.
        always_enqueue: Give each request a unique key of its own, so that a URL listed more than once is crawled each
            time.

    Raises:
        HttpStatusCodeError: If the response to the download isn't successful.

    Yields:
        The requests, in the order of the list. A match that isn't a valid HTTP or HTTPS URL is skipped with a warning.
    """
    async with await http_client.send_request(url, proxy_info=proxy_info) as response:
        if not is_status_code_successful(response.status_code):
            raise HttpStatusCodeError(f'Failed to download the list of URLs from {url}', response.status_code)
        text = (await response.read()).decode('utf-8-sig', errors='replace')

    pattern = _URL_NO_COMMAS_REGEX if regex is None else regex
    found = False

    for line in text.splitlines():
        for match in pattern.finditer(line):
            try:
                validate_http_url(match.group())
            except ValueError:
                logger.warning('Skipping an invalid URL in the list from %s: %s', url, match.group())
                continue

            found = True
            yield Request.from_url(
                match.group(),
                method=method,
                headers=headers,
                payload=payload,
                label=label,
                user_data=deepcopy(user_data),
                always_enqueue=always_enqueue,
            )

    if not found:
        logger.warning('The list from %s contains no valid URLs.', url)
