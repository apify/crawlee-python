from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any
from unittest import mock

import pytest

from crawlee import (
    ConcurrencySettings,
    CrawlingRequest,
    Glob,
    HttpHeaders,
    Request,
    RequestTransformAction,
    SkippedReason,
)
from crawlee.crawlers import ParselCrawler, ParselCrawlingContext
from crawlee.storages import RequestQueue

if TYPE_CHECKING:
    from yarl import URL

    from crawlee._request import RequestOptions
    from crawlee.crawlers import BasicCrawlingContext
    from crawlee.http_clients._base import BaseHttpClient


async def test_basic(server_url: URL, http_client: BaseHttpClient) -> None:
    crawler = ParselCrawler(http_client=http_client)
    handler = mock.AsyncMock()

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        links = context.selector.css('a::attr(href)').getall()
        await handler(links)

    await crawler.run([str(server_url / 'start_enqueue')])

    assert handler.called

    # The handler should find four links
    assert len(handler.call_args[0][0]) == 4


async def test_enqueue_links(redirect_server_url: URL, server_url: URL, http_client: BaseHttpClient) -> None:
    redirect_target = str(server_url / 'start_enqueue')
    redirect_url = str(redirect_server_url.with_path('redirect').with_query(url=redirect_target))
    requests = [redirect_url]

    crawler = ParselCrawler(http_client=http_client)
    visit = mock.Mock()

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        url = str(context.request.url)
        visit(url)
        await context.enqueue_links()

    await crawler.run(requests)

    expected_visit_calls = [
        mock.call(redirect_url),
        mock.call(str(server_url / 'sub_index')),
        mock.call(str(server_url / 'page_1')),
        mock.call(str(server_url / 'page_2')),
        mock.call(str(server_url / 'page_3')),
        mock.call(str(server_url / 'page_4')),
        mock.call(str(server_url / 'base_page')),
        mock.call(str(server_url / 'base_subpath/page_5')),
    ]
    assert visit.mock_calls[0] == expected_visit_calls[0]
    visit.assert_has_calls(expected_visit_calls, any_order=True)


async def test_enqueue_non_href_links(redirect_server_url: URL, server_url: URL, http_client: BaseHttpClient) -> None:
    redirect_target = str(server_url / 'start_enqueue_non_href')
    redirect_url = str(redirect_server_url.with_path('redirect').with_query(url=redirect_target))
    requests = [redirect_url]

    crawler = ParselCrawler(http_client=http_client)
    visit = mock.Mock()

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        visit(context.request.url)
        await context.enqueue_links(selector='img', attribute='src')

    await crawler.run(requests)

    expected_visit_calls = [
        mock.call(redirect_url),
        mock.call(str(server_url / 'base_subpath/image_1')),
        mock.call(str(server_url / 'image_2')),
    ]
    visit.assert_has_calls(expected_visit_calls, any_order=True)


async def test_enqueue_links_with_incompatible_kwargs_raises_error(server_url: URL) -> None:
    """Call `enqueue_links` with arguments that can't be used together."""
    crawler = ParselCrawler(max_request_retries=1)
    exceptions = []

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        # The overloads reject this combination statically, so build the call dynamically to reach the runtime guard.
        kwargs: dict[str, Any] = {'requests': [Request.from_url(str(server_url / 'start_enqueue'))], 'selector': 'a'}
        try:
            await context.enqueue_links(**kwargs)
        except Exception as e:
            exceptions.append(e)

    await crawler.run([str(server_url)])

    assert len(exceptions) == 1
    assert type(exceptions[0]) is ValueError


async def test_enqueue_links_selector(server_url: URL, http_client: BaseHttpClient) -> None:
    crawler = ParselCrawler(http_client=http_client)
    visit = mock.Mock()

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        visit(context.request.url)
        await context.enqueue_links(selector='a.foo')

    await crawler.run([str(server_url / 'start_enqueue')])

    expected_visit_calls = [
        mock.call(str(server_url / 'start_enqueue')),
        mock.call(str(server_url / 'sub_index')),
    ]
    visit.assert_has_calls(expected_visit_calls, any_order=True)


async def test_enqueue_links_with_max_crawl(server_url: URL, http_client: BaseHttpClient) -> None:
    start_urls = [str(server_url / 'start_enqueue')]
    processed_urls = []

    # Set max_concurrency to 1 to ensure testing max_requests_per_crawl accurately
    crawler = ParselCrawler(
        concurrency_settings=ConcurrencySettings(desired_concurrency=1, max_concurrency=1),
        max_requests_per_crawl=3,
        http_client=http_client,
    )

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        await context.enqueue_links()
        processed_urls.append(context.request.url)

    stats = await crawler.run(start_urls)

    # Verify that only 3 out of the possible 5 requests were made
    assert len(processed_urls) == 3
    assert stats.requests_total == 3
    assert stats.requests_succeeded == 3


async def test_enqueue_links_with_transform_request_function(server_url: URL, http_client: BaseHttpClient) -> None:
    crawler = ParselCrawler(http_client=http_client)
    visit = mock.Mock()
    headers = []

    def test_transform_request_function(
        request_options: RequestOptions,
    ) -> RequestOptions | RequestTransformAction:
        if 'page_3' in request_options['url']:
            return 'skip'

        request_options['headers'] = HttpHeaders({'transform-header': 'my-header'})
        return request_options

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        visit(context.request.url)
        headers.append(context.request.headers)
        await context.enqueue_links(transform_request_function=test_transform_request_function, label='test')

    await crawler.run([str(server_url / 'start_enqueue')])

    # url /page_3 should not be visited
    expected_visit_calls = [
        mock.call(str(server_url / 'start_enqueue')),
        mock.call(str(server_url / 'sub_index')),
        mock.call(str(server_url / 'page_1')),
        mock.call(str(server_url / 'page_2')),
        mock.call(str(server_url / 'page_4')),
        mock.call(str(server_url / 'base_page')),
        mock.call(str(server_url / 'base_subpath/page_5')),
    ]
    visit.assert_has_calls(expected_visit_calls, any_order=True)

    # all urls added to `enqueue_links` must have a custom header
    assert headers[1]['transform-header'] == 'my-header'
    assert headers[2]['transform-header'] == 'my-header'
    assert headers[3]['transform-header'] == 'my-header'


async def test_handle_blocked_request(server_url: URL, http_client: BaseHttpClient) -> None:
    crawler = ParselCrawler(max_request_retries=0, http_client=http_client)

    stats = await crawler.run([str(server_url / 'incapsula')])
    assert stats.requests_failed == 1


async def test_handle_blocked_status_code(server_url: URL, http_client: BaseHttpClient) -> None:
    crawler = ParselCrawler(max_request_retries=0, http_client=http_client)

    # Patch internal calls and run crawler
    with (
        mock.patch.object(
            crawler._statistics,
            'record_request_processing_failure',
            wraps=crawler._statistics.record_request_processing_failure,
        ) as record_request_processing_failure,
        mock.patch.object(
            crawler._statistics.error_tracker, 'add', wraps=crawler._statistics.error_tracker.add
        ) as error_tracker_add,
    ):
        stats = await crawler.run([str(server_url / 'status/403')])

    assert stats.requests_failed == 1
    assert record_request_processing_failure.called
    assert error_tracker_add.called
    assert crawler._statistics.error_tracker.total == 1


async def test_json(server_url: URL, http_client: BaseHttpClient) -> None:
    crawler = ParselCrawler(http_client=http_client)
    handler = mock.AsyncMock()

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        result = context.selector.jmespath('hello').getall()
        await handler(result)

    await crawler.run([str(server_url / 'json')])

    assert handler.called

    assert handler.call_args[0][0] == ['world']


async def test_xml(server_url: URL, http_client: BaseHttpClient) -> None:
    crawler = ParselCrawler(http_client=http_client)
    handler = mock.AsyncMock()

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        result = context.selector.css('hello').getall()
        await handler(result)

    await crawler.run([str(server_url / 'xml')])

    assert handler.called

    assert handler.call_args[0][0] == ['<hello>world</hello>']


async def test_respect_robots_txt(server_url: URL, http_client: BaseHttpClient) -> None:
    crawler = ParselCrawler(http_client=http_client, respect_robots_txt_file=True)
    visit = mock.Mock()

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        visit(context.request.url)
        await context.enqueue_links()

    await crawler.run([str(server_url / 'start_enqueue')])

    expected_visit_calls = [
        mock.call(str(server_url / 'start_enqueue')),
        mock.call(str(server_url / 'sub_index')),
        mock.call(str(server_url / 'base_page')),
        mock.call(str(server_url / 'base_subpath/page_5')),
    ]
    visit.assert_has_calls(expected_visit_calls, any_order=True)


async def test_respect_robots_txt_with_problematic_links(
    server_url: URL,
    no_robots_server_url: URL,
    unreachable_url: str,
    http_client: BaseHttpClient,
) -> None:
    """Test checks the crawler behavior with links that may cause problems when attempting to retrieve robots.txt."""
    no_robots_url = str(no_robots_server_url / 'page')
    start_url = str(
        (server_url / 'problematic_links').with_query(unreachable_url=unreachable_url, no_robots_url=no_robots_url)
    )
    visit = mock.Mock()
    fail = mock.Mock()
    crawler = ParselCrawler(
        http_client=http_client,
        respect_robots_txt_file=True,
        max_request_retries=0,
    )

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        visit(context.request.url)
        await context.enqueue_links(strategy='all')

    @crawler.failed_request_handler
    async def error_handler(context: BasicCrawlingContext, _error: Exception) -> None:
        fail(context.request.url)

    await crawler.run([start_url])

    # Email must be skipped.
    # An origin without robots.txt is still crawled, an unavailable file means unrestricted crawling.
    expected_visit_calls = [
        mock.call(start_url),
        mock.call(no_robots_url),
    ]
    visit.assert_has_calls(expected_visit_calls, any_order=True)

    # The unreachable URL cannot be connected to.
    expected_fail_calls = [
        mock.call(unreachable_url),
    ]
    fail.assert_has_calls(expected_fail_calls, any_order=True)


async def test_on_skipped_request(server_url: URL, http_client: BaseHttpClient) -> None:
    """Links disallowed by robots.txt reach the skipped request callback as requests with their label and user data."""
    crawler = ParselCrawler(http_client=http_client, respect_robots_txt_file=True)
    skip = mock.Mock()

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        await context.enqueue_links(label='DETAIL', user_data={'source': 'start'})

    @crawler.on_skipped_request
    async def skipped_hook(request: Request, reason: SkippedReason) -> None:
        skip(request.url, request.label, request.user_data.get('source'), reason)

    await crawler.run([str(server_url / 'start_enqueue')])

    expected_skip_calls = [
        mock.call(str(server_url / 'page_1'), 'DETAIL', 'start', 'robots_txt'),
        mock.call(str(server_url / 'page_2'), 'DETAIL', 'start', 'robots_txt'),
        mock.call(str(server_url / 'page_3'), 'DETAIL', 'start', 'robots_txt'),
        mock.call(str(server_url / 'page_4'), 'DETAIL', 'start', 'robots_txt'),
    ]
    skip.assert_has_calls(expected_skip_calls, any_order=True)


async def test_on_skipped_request_writes_stay(server_url: URL, http_client: BaseHttpClient) -> None:
    """Storage writes of the skipped request callback stay when the request that found the links fails."""
    crawler = ParselCrawler(http_client=http_client, respect_robots_txt_file=True, max_request_retries=0)

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        await context.enqueue_links()
        raise RuntimeError('Request handler failed')

    @crawler.on_skipped_request
    async def skipped_hook(request: Request, _reason: SkippedReason) -> None:
        dataset = await crawler.get_dataset()
        await dataset.push_data({'url': request.url})

    await crawler.run([str(server_url / 'start_enqueue')])

    data = await crawler.get_data()
    stored_urls = sorted(str(item['url']) for item in data.items)
    assert stored_urls == [str(server_url / f'page_{index}') for index in range(1, 5)]


async def test_navigation_hook_writes_dropped(server_url: URL, http_client: BaseHttpClient) -> None:
    """Storage writes of a pre-navigation hook are stored when the request succeeds and dropped when it fails."""
    crawler = ParselCrawler(http_client=http_client, max_request_retries=0)
    succeeding_url = str(server_url / 'page_1')
    failing_url = str(server_url / 'page_2')

    @crawler.pre_navigation_hook
    async def pre_nav_hook(context: BasicCrawlingContext) -> None:
        await context.push_data({'url': context.request.url})

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        if context.request.url == failing_url:
            raise RuntimeError('Request handler failed')

    await crawler.run([succeeding_url, failing_url])

    assert (await crawler.get_data()).items == [{'url': succeeding_url}]


async def test_enqueue_links_in_failed_handler(server_url: URL, http_client: BaseHttpClient) -> None:
    """`enqueue_links` in the failed request handler adds the links of the failed page."""
    crawler = ParselCrawler(http_client=http_client, max_request_retries=0)
    start_url = str(server_url / 'start_enqueue')
    visit = mock.Mock()

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        visit(context.request.url)
        if context.request.url == start_url:
            raise RuntimeError('Request handler failed')

    @crawler.failed_request_handler
    async def failed_handler(context: BasicCrawlingContext, _error: Exception) -> None:
        assert isinstance(context, ParselCrawlingContext)
        await context.enqueue_links()

    await crawler.run([start_url])

    visit.assert_has_calls(
        [mock.call(str(server_url / 'sub_index')), mock.call(str(server_url / 'page_1'))], any_order=True
    )


async def test_extract_links(server_url: URL, http_client: BaseHttpClient) -> None:
    crawler = ParselCrawler(http_client=http_client)
    extracted_links: list[str] = []

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        links = await context.extract_links(exclude=[Glob(f'{server_url}sub_index')])
        extracted_links.extend(request.url for request in links)

    await crawler.run([str(server_url / 'start_enqueue')])

    assert len(extracted_links) == 1
    assert extracted_links[0] == str(server_url / 'page_1')


@pytest.mark.parametrize(
    ('base', 'expected_path'),
    [
        pytest.param('{origin}/abs/', '/abs/page', id='absolute-base'),
        pytest.param('/sub/', '/sub/page', id='relative-base'),
        pytest.param('http://[bad', '/page', id='invalid-base'),
        pytest.param('mailto:a@b.c', '/page', id='non-hierarchical-base'),
    ],
)
async def test_extract_links_base_href(
    server_url: URL, http_client: BaseHttpClient, base: str, expected_path: str
) -> None:
    """Links are resolved against `<base href>`, a relative one against the page URL, and an invalid one is ignored."""
    crawler = ParselCrawler(http_client=http_client)
    handler = mock.AsyncMock()

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        links = await context.extract_links()
        await handler([request.url for request in links])

    page = f'<head><base href="{base.format(origin=server_url.origin())}"></head><body><a href="page">Page</a></body>'
    await crawler.run([str((server_url / 'echo_content').with_query(content=page))])

    handler.assert_awaited_once_with([str(server_url.with_path(expected_path))])


async def test_extract_form_requests(server_url: URL, http_client: BaseHttpClient) -> None:
    """A form request built in the handler submits the form fields with the `Referer` of the page."""
    crawler = ParselCrawler(http_client=http_client)
    responses: list[dict[str, Any]] = []
    page = '<form method="post" action="/post"><input type="hidden" name="token" value="t"><input name="q"></form>'

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        requests = await context.extract_form_requests(fields={'q': 'x'}, label='result')
        await context.add_requests(requests)

    @crawler.router.handler('result')
    async def result_handler(context: ParselCrawlingContext) -> None:
        responses.append(json.loads(await context.http_response.read()))

    await crawler.run([str((server_url / 'echo_content').with_query(content=page))])

    [response] = responses
    assert response['form'] == {'token': 't', 'q': 'x'}
    assert response['headers']['referer'].startswith(str(server_url / 'echo_content'))


async def test_extract_non_href_links(server_url: URL, http_client: BaseHttpClient) -> None:
    crawler = ParselCrawler(http_client=http_client)
    extracted_links: list[str] = []

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        links = await context.extract_links(selector='li', attribute='data-href')
        extracted_links.extend(request.url for request in links)

    await crawler.run([str(server_url / 'non_href_links')])

    assert len(extracted_links) == 1
    assert extracted_links[0] == str(server_url / 'page_2')


@pytest.mark.parametrize(
    ('queue_name', 'queue_alias', 'by_id'),
    [
        pytest.param('named-queue', None, False, id='with-rq-name'),
        pytest.param(None, 'alias-queue', False, id='with-rq-alias'),
        pytest.param('id-queue', None, True, id='with-rq-id'),
    ],
)
async def test_enqueue_links_with_rq_param(
    server_url: URL, http_client: BaseHttpClient, queue_name: str | None, queue_alias: str | None, *, by_id: bool
) -> None:
    crawler = ParselCrawler(http_client=http_client)
    rq = await RequestQueue.open(name=queue_name, alias=queue_alias)
    if by_id:
        queue_name = None
        queue_id = rq.id
    else:
        queue_id = None
    visit_urls: set[str] = set()

    @crawler.router.default_handler
    async def handler(context: ParselCrawlingContext) -> None:
        visit_urls.add(context.request.url)
        await context.enqueue_links(rq_id=queue_id, rq_name=queue_name, rq_alias=queue_alias)

    await crawler.run([str(server_url / 'start_enqueue')])

    requests_from_queue: list[str] = []
    while request := await rq.fetch_next_request():
        requests_from_queue.append(request.url)

    assert set(requests_from_queue) == {str(server_url / 'page_1'), str(server_url / 'sub_index')}
    assert visit_urls == {str(server_url / 'start_enqueue')}

    await rq.drop()


@pytest.mark.parametrize(
    ('queue_name', 'queue_alias', 'by_id'),
    [
        pytest.param('named-queue', None, False, id='with-rq-name'),
        pytest.param(None, 'alias-queue', False, id='with-rq-alias'),
        pytest.param('id-queue', None, True, id='with-rq-id'),
    ],
)
async def test_enqueue_links_requests_with_rq_param(
    server_url: URL, http_client: BaseHttpClient, queue_name: str | None, queue_alias: str | None, *, by_id: bool
) -> None:
    crawler = ParselCrawler(http_client=http_client)
    rq = await RequestQueue.open(name=queue_name, alias=queue_alias)
    if by_id:
        queue_name = None
        queue_id = rq.id
    else:
        queue_id = None
    visit_urls: set[str] = set()

    check_requests: list[str] = [
        'https://a.placeholder.com',
        'https://b.placeholder.com',
        'https://c.placeholder.com',
    ]

    @crawler.router.default_handler
    async def handler(context: ParselCrawlingContext) -> None:
        visit_urls.add(context.request.url)
        await context.enqueue_links(
            requests=check_requests, rq_id=queue_id, rq_name=queue_name, rq_alias=queue_alias, strategy='all'
        )

    await crawler.run([str(server_url / 'start_enqueue')])

    requests_from_queue: list[str] = []
    while request := await rq.fetch_next_request():
        requests_from_queue.append(request.url)

    assert set(requests_from_queue) == set(check_requests)
    assert visit_urls == {str(server_url / 'start_enqueue')}

    await rq.drop()


@pytest.mark.parametrize(
    ('queue_id', 'queue_name', 'queue_alias'),
    [
        pytest.param('named-queue', 'alias-queue', None, id='rq-name-and-rq-alias'),
        pytest.param('named-queue', None, 'id-queue', id='rq-name-and-rq-id'),
        pytest.param(None, 'alias-queue', 'id-queue', id='rq-alias-and-rq-id'),
        pytest.param('named-queue', 'alias-queue', 'id-queue', id='rq-name-and-rq-alias-and-rq-id'),
    ],
)
async def test_enqueue_links_error_with_multi_params(
    server_url: URL, http_client: BaseHttpClient, queue_id: str | None, queue_name: str | None, queue_alias: str | None
) -> None:
    crawler = ParselCrawler(http_client=http_client)

    @crawler.router.default_handler
    async def handler(context: ParselCrawlingContext) -> None:
        with pytest.raises(ValueError, match='Cannot use both `rq_name` and `rq_alias`'):
            await context.enqueue_links(rq_id=queue_id, rq_name=queue_name, rq_alias=queue_alias)

    await crawler.run([str(server_url / 'start_enqueue')])


async def test_enqueue_links_with_limit(server_url: URL, http_client: BaseHttpClient) -> None:
    start_url = str(server_url / 'sub_index')
    requests = [start_url]

    crawler = ParselCrawler(http_client=http_client)
    visit = mock.Mock()

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        visit(context.request.url)
        await context.enqueue_links(limit=1)

    await crawler.run(requests)

    # Only one link should be enqueued from sub_index due to the limit
    expected_visit_calls = [
        mock.call(start_url),
        mock.call(str(server_url / 'page_3')),
    ]
    visit.assert_has_calls(expected_visit_calls, any_order=True)


async def test_enqueue_links_limit_applied_after_transform(server_url: URL, http_client: BaseHttpClient) -> None:
    """Requests skipped by `transform_request_function` don't count towards the `limit` of `enqueue_links`."""
    crawler = ParselCrawler(http_client=http_client)
    visit = mock.Mock()

    def skip_page_3(request_options: RequestOptions) -> RequestOptions | RequestTransformAction:
        if request_options['url'].endswith('/page_3'):
            return 'skip'
        return 'unchanged'

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        await context.enqueue_links(limit=1, transform_request_function=skip_page_3, label='child')

    @crawler.router.handler('child')
    async def child_handler(context: ParselCrawlingContext) -> None:
        visit(context.request.url)

    await crawler.run([str(server_url / 'sub_index')])

    visited = {call.args[0] for call in visit.call_args_list}
    assert visited == {str(server_url / 'page_2')}


async def test_enqueue_links_transform_after_filters(server_url: URL) -> None:
    """A request changed by `transform_request_function` isn't filtered again and keeps the strategy it got there."""
    crawler = ParselCrawler()

    def to_api_request(request_options: RequestOptions) -> RequestOptions:
        request_options['url'] = request_options['url'].replace(str(server_url), 'https://api.placeholder.com/')
        request_options['enqueue_strategy'] = 'same-domain'
        return request_options

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        await context.enqueue_links(
            include=[Glob(f'{server_url}page_1')],
            exclude=[Glob('https://api.placeholder.com/*')],
            transform_request_function=to_api_request,
            rq_alias='links',
        )

    await crawler.run([str(server_url / 'start_enqueue')])

    rq = await RequestQueue.open(alias='links')
    request = await rq.fetch_next_request()
    assert request is not None
    assert request.url == 'https://api.placeholder.com/page_1'
    assert CrawlingRequest.from_request(request).enqueue_strategy == 'same-domain'
    assert await rq.get_total_count() == 1


async def test_enqueue_links_transform_new_options(server_url: URL) -> None:
    """Returned options without an enqueue strategy stay as they are, and the request gets the one of the call."""
    crawler = ParselCrawler()
    new_options: RequestOptions = {'url': 'https://api.placeholder.com/', 'label': 'new'}
    transform = mock.Mock(return_value=new_options)

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        await context.enqueue_links(transform_request_function=transform, strategy='same-origin', rq_alias='links')

    await crawler.run([str(server_url / 'start_enqueue')])

    rq = await RequestQueue.open(alias='links')
    request = await rq.fetch_next_request()
    assert request is not None
    assert request.label == 'new'
    assert CrawlingRequest.from_request(request).enqueue_strategy == 'same-origin'
    assert 'enqueue_strategy' not in new_options


async def test_enqueue_links_transform_returns_none(server_url: URL) -> None:
    """A link is skipped when `transform_request_function` returns `None` for it."""
    crawler = ParselCrawler()

    def skip_page_1(request_options: RequestOptions) -> RequestOptions | None:
        return None if request_options['url'].endswith('/page_1') else request_options

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        await context.enqueue_links(transform_request_function=skip_page_1, rq_alias='links')

    await crawler.run([str(server_url / 'start_enqueue')])

    rq = await RequestQueue.open(alias='links')
    request = await rq.fetch_next_request()
    assert request is not None
    assert request.url == str(server_url / 'sub_index')
    assert await rq.get_total_count() == 1


@pytest.mark.parametrize(
    ('head', 'expected_url'),
    [
        pytest.param('', 'https://other.placeholder.com/dir/page', id='no-base-href'),
        pytest.param('<base href="sub/">', 'https://other.placeholder.com/dir/sub/page', id='relative-base-href'),
        pytest.param(
            '<base href="https://other.placeholder.com ">',
            'https://other.placeholder.com/page',
            id='base-href-with-whitespace',
        ),
        pytest.param('<base href="mailto:a@b.c">', 'https://other.placeholder.com/dir/page', id='invalid-base-href'),
    ],
)
async def test_enqueue_links_base_url(server_url: URL, head: str, expected_url: str) -> None:
    """Relative links are resolved against `base_url`, and the default strategy keeps only the links to its host."""
    crawler = ParselCrawler()

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        await context.enqueue_links(base_url='https://other.placeholder.com/dir/', rq_alias='links')

    page = f'<head>{head}</head><body><a href="page">Page</a><a href="{server_url}page_1">Page 1</a></body>'
    await crawler.run([str((server_url / 'echo_content').with_query(content=page))])

    rq = await RequestQueue.open(alias='links')
    request = await rq.fetch_next_request()
    assert request is not None
    assert request.url == expected_url
    assert await rq.get_total_count() == 1


async def test_enqueue_links_empty_requests(server_url: URL) -> None:
    """`enqueue_links` with an empty `requests` doesn't enqueue the links of the page and rejects options for them."""
    crawler = ParselCrawler()
    visit = mock.Mock()

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        visit(context.request.url)
        await context.enqueue_links(requests=[])
        with pytest.raises(ValueError, match='You cannot provide `selector`'):
            await context.enqueue_links(requests=[], label='page')  # ty: ignore[no-matching-overload]

    await crawler.run([str(server_url / 'start_enqueue')])

    visit.assert_called_once_with(str(server_url / 'start_enqueue'))
