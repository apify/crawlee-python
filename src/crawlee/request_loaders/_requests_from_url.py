from __future__ import annotations

import re
import unicodedata
from functools import cache
from logging import getLogger
from typing import TYPE_CHECKING

from crawlee._request import Request
from crawlee._utils.docs import docs_group
from crawlee._utils.urls import validate_http_url
from crawlee._utils.web import is_status_code_successful
from crawlee.errors import HttpStatusCodeError

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Mapping

    from crawlee._types import EnqueueStrategy, HttpHeaders, HttpMethod, HttpPayload, JsonSerializable
    from crawlee.http_clients._types import IHttpClient
    from crawlee.proxy_configuration import ProxyInfo

logger = getLogger(__name__)


@cache
def _get_url_no_commas_regex() -> re.Pattern[str]:
    """Get the pattern that matches a URL up to the first comma, so that the URLs of a CSV file aren't merged."""
    # `\w` leaves out the combining marks, which many scripts, such as Devanagari, write their vowels with. They are all
    # in the first two Unicode planes, except for some variation selectors.
    marks = ''.join(char for char in map(chr, range(0x300, 0x20000)) if unicodedata.category(char).startswith('M'))
    path = rf"[-\w{marks}@:%+.~#?&/=()'*]"
    return re.compile(
        rf'https?://(www\.)?([^\W_][-\w{marks}@:%._+~#=]{{0,254}}(?:[^\W_]|[{marks}])|[^\W_])'
        rf'\.(xn--[a-z0-9-]{{1,59}}|[a-z]{{2,63}}|(?:[^\W\d_]|[{marks}]){{2,63}})(:\d{{1,5}})?'
        rf'(/{path}*|[?#]{path}+)?',
        re.IGNORECASE,
    )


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
    session_id: str | None = None,
    keep_url_fragment: bool = False,
    use_extended_unique_key: bool = False,
    always_enqueue: bool = False,
    user_data: Mapping[str, JsonSerializable] | None = None,
    no_retry: bool = False,
    enqueue_strategy: EnqueueStrategy | None = None,
    max_retries: int | None = None,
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
        session_id: The ID of the session that the requests are bound to.
        keep_url_fragment: Include the URL fragment in the unique keys, so that URLs that differ only in the fragment
            are separate requests.
        use_extended_unique_key: Include the HTTP method, the session ID and the payload in the unique keys.
        always_enqueue: Give each request a random unique key, so that a URL listed more than once is crawled each time.
            Use this instead of the `keep_duplicate_urls` option of `RequestList`, which applies only to URL strings.
            The keys differ in each run, so a `RequestList` with a `persist_state_key` also needs
            a `persist_requests_key` to resume.
        user_data: The user data of the requests. Each request gets its own copy.
        no_retry: Don't retry the requests when they fail.
        enqueue_strategy: The enqueue strategy of the requests.
        max_retries: The maximum number of retries of each request. Overrides the `max_request_retries` option of
            the crawler.

    Raises:
        HttpStatusCodeError: If the response to the download isn't successful.

    Yields:
        The requests, in the order of the list. A match that isn't a valid HTTP or HTTPS URL is skipped with a warning.
    """
    async with await http_client.send_request(url, proxy_info=proxy_info) as response:
        if not is_status_code_successful(response.status_code):
            raise HttpStatusCodeError(f'Failed to download the list of URLs from {url}', response.status_code)
        text = (await response.read()).decode('utf-8-sig', errors='replace')

    pattern = _get_url_no_commas_regex() if regex is None else regex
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
                session_id=session_id,
                keep_url_fragment=keep_url_fragment,
                use_extended_unique_key=use_extended_unique_key,
                always_enqueue=always_enqueue,
                user_data=user_data,
                no_retry=no_retry,
                enqueue_strategy=enqueue_strategy,
                max_retries=max_retries,
            )

    if not found:
        logger.warning('The list from %s contains no valid URLs.', url)
