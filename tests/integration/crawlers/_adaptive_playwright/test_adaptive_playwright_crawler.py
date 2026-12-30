from __future__ import annotations

import asyncio
from base64 import b64encode
from contextlib import suppress
from dataclasses import dataclass
from datetime import timedelta
from itertools import cycle
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock, Mock, call, patch

import impit
import pytest
from bs4 import Tag
from parsel import Selector
from typing_extensions import override

from crawlee import ConcurrencySettings, Request
from crawlee._utils.robots import RobotsTxtFile
from crawlee._utils.time import SharedTimeout
from crawlee.crawlers import (
    AdaptivePlaywrightCrawler,
    AdaptivePlaywrightCrawlingContext,
    AdaptivePlaywrightPostNavCrawlingContext,
    AdaptivePlaywrightPreNavCrawlingContext,
    BasicCrawler,
    PlaywrightCrawler,
    RenderingType,
    RenderingTypePrediction,
    RenderingTypePredictor,
)
from crawlee.crawlers._adaptive_playwright._adaptive_playwright_crawler_statistics import (
    AdaptivePlaywrightCrawlerStatisticState,
)
from crawlee.crawlers._adaptive_playwright._adaptive_playwright_crawling_context import AdaptiveContextError
from crawlee.crawlers._adaptive_playwright._rendering_type_predictor import DefaultRenderingTypePredictor
from crawlee.crawlers._beautifulsoup._beautifulsoup_parser import BeautifulSoupParser
from crawlee.errors import (
    CriticalError,
    HttpClientStatusCodeError,
    MissingRouteError,
    ProxyError,
    RequestThrottledError,
)
from crawlee.http_clients import HttpResponse, IHttpClient, ImpitHttpClient
from crawlee.sessions import Session, SessionPool
from crawlee.statistics import Statistics
from crawlee.storage_backends import SqlStorageBackend
from crawlee.storages import KeyValueStore, RequestQueue
from tests._utils import open_throttler_held_until_reclaim

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Iterator
    from pathlib import Path

    from yarl import URL

    from crawlee._types import BasicCrawlingContext, SkippedReason
    from crawlee.crawlers._adaptive_playwright._adaptive_playwright_crawler import _StaticCrawlerAdditionalOptions


_H1_TEXT = 'Static'


_H2_TEXT = 'Only in browser'


_H3_CHANGED_TEXT = 'Changed by JS'


_INJECTED_JS_DELAY_MS = 100


# Generous wait for the JS-injected element. Resolves as soon as it appears, so it stays robust on
# slow CI without slowing the happy path.
_ELEMENT_WAIT_TIMEOUT = timedelta(milliseconds=50 * _INJECTED_JS_DELAY_MS)


_PAGE_CONTENT_STATIC = f"""
<h1>{_H1_TEXT}</h1>
<h3>Initial text</h3>
<script>
    setTimeout(function() {{
    let h2 = document.createElement("h2");
    h2.innerText = "{_H2_TEXT}";
    document.getElementsByTagName("body")[0].append(h2);
    document.getElementsByTagName("h3")[0].textContent="{_H3_CHANGED_TEXT}";
    }}, {_INJECTED_JS_DELAY_MS});

</script>
"""


@pytest.fixture
def test_urls(server_url: URL) -> list[str]:
    """Example pages used in the test are mocked for static requests."""
    return [
        str(server_url.with_path('echo_content').with_query(content=_PAGE_CONTENT_STATIC)),
        str(server_url.with_path('echo_content').with_query(id='test2', content=_PAGE_CONTENT_STATIC)),
    ]


@pytest.fixture
async def key_value_store() -> AsyncGenerator[KeyValueStore, None]:
    kvs = await KeyValueStore.open()
    yield kvs
    await kvs.drop()


class _SimpleRenderingTypePredictor(RenderingTypePredictor):
    """Simplified predictor for tests.

    Predictions are memoized per URL, so a request that gets retried keeps the rendering type it was first assigned
    instead of consuming the next value from the iterators.
    """

    def __init__(
        self,
        rendering_types: Iterator[RenderingType] | None = None,
        detection_probability_recommendation: Iterator[float] | None = None,
    ) -> None:
        super().__init__()

        default_rendering_types: list[RenderingType] = ['static']
        self._rendering_types = rendering_types or cycle(default_rendering_types)
        self._detection_probability_recommendation = detection_probability_recommendation or cycle([1])
        self._predictions = dict[str, RenderingTypePrediction]()

    @override
    def predict(self, request: Request) -> RenderingTypePrediction:
        if request.url not in self._predictions:
            self._predictions[request.url] = RenderingTypePrediction(
                next(self._rendering_types), next(self._detection_probability_recommendation)
            )
        return self._predictions[request.url]

    @override
    def store_result(self, request: Request, rendering_type: RenderingType) -> None:
        pass

    @property
    @override
    def active(self) -> bool:
        # Lets the tests pass the predictor without entering it.
        return True


@dataclass(frozen=True)
class TestInput:
    __test__ = False

    expected_pw_count: int
    expected_static_count: int
    rendering_types: Iterator[RenderingType]
    detection_probability_recommendation: Iterator[float]


@pytest.mark.parametrize(
    'test_input',
    [
        pytest.param(
            TestInput(
                expected_pw_count=0,
                expected_static_count=2,
                # Lack of ty support, see https://github.com/astral-sh/ty/issues/2348.
                rendering_types=cycle(['static']),
                detection_probability_recommendation=cycle([0]),
            ),
            id='static-only',
        ),
        pytest.param(
            TestInput(
                expected_pw_count=2,
                expected_static_count=0,
                rendering_types=cycle(['client only']),
                detection_probability_recommendation=cycle([0]),
            ),
            id='client-only',
        ),
        pytest.param(
            TestInput(
                expected_pw_count=1,
                expected_static_count=1,
                rendering_types=cycle(['static', 'client only']),
                detection_probability_recommendation=cycle([0]),
            ),
            id='mixed',
        ),
        pytest.param(
            TestInput(
                expected_pw_count=2,
                expected_static_count=2,
                rendering_types=cycle(['static', 'client only']),
                detection_probability_recommendation=cycle([1]),
            ),
            id='enforced-rendering-type-detection',
        ),
    ],
)
async def test_adaptive_crawling(
    test_input: TestInput,
    test_urls: list[str],
) -> None:
    """Tests correct routing to pre-nav hooks and correct handling through proper handler."""

    predictor = _SimpleRenderingTypePredictor(
        rendering_types=test_input.rendering_types,
        detection_probability_recommendation=test_input.detection_probability_recommendation,
    )

    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=predictor,
    )

    # `BasicCrawler` retries the whole request when a sub crawler fails, so hooks and handlers can run more than once
    # per URL. Only the routing is under test, so sets keep the assertions insensitive to that.
    pw_handler_urls = set[str]()
    static_handler_urls = set[str]()

    pw_hook_urls = set[str]()
    static_hook_urls = set[str]()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            # page is available only if it was crawled by PlaywrightCrawler.
            context.page  # noqa:B018 Intentionally "useless expression". Can trigger exception.
            pw_handler_urls.add(context.request.url)
        except AdaptiveContextError:
            static_handler_urls.add(context.request.url)

    @crawler.pre_navigation_hook
    async def pre_nav_hook(context: AdaptivePlaywrightPreNavCrawlingContext) -> None:
        try:
            # page is available only if it was crawled by PlaywrightCrawler.
            context.page  # noqa:B018 Intentionally "useless expression". Can trigger exception.
            pw_hook_urls.add(context.request.url)
        except AdaptiveContextError:
            static_hook_urls.add(context.request.url)

    await crawler.run(test_urls)

    # Each URL must reach the hook and the handler of the same sub crawler.
    assert pw_hook_urls == pw_handler_urls
    assert static_hook_urls == static_handler_urls

    assert len(pw_handler_urls) == test_input.expected_pw_count
    assert len(static_handler_urls) == test_input.expected_static_count

    # The sizes alone would also be satisfied by one URL taking both routes and the other never being crawled.
    assert pw_handler_urls | static_handler_urls == set(test_urls)


async def test_adaptive_crawling_parsel(test_urls: list[str]) -> None:
    """Top level test for parsel. Only one argument combination. (The rest of code is tested with bs variant.)"""
    predictor = _SimpleRenderingTypePredictor(
        rendering_types=cycle(['static', 'client only']),
        detection_probability_recommendation=cycle([0]),
    )

    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(
        rendering_type_predictor=predictor,
    )

    pw_handler_urls = set[str]()
    static_handler_urls = set[str]()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            # page is available only if it was crawled by PlaywrightCrawler.
            context.page  # noqa:B018 Intentionally "useless expression". Can trigger exception.
            pw_handler_urls.add(context.request.url)
        except AdaptiveContextError:
            static_handler_urls.add(context.request.url)

    await crawler.run(test_urls)

    assert len(pw_handler_urls) == 1
    assert len(static_handler_urls) == 1
    assert pw_handler_urls | static_handler_urls == set(test_urls)


@pytest.mark.flaky(
    reruns=3,
    reason='Test is flaky on Windows when Playwright hits net::ERR_NO_BUFFER_SPACE and retries, '
    'causing the pre-nav hook to fire one extra time.',
)
async def test_adaptive_crawling_pre_nav_change_to_context(test_urls: list[str]) -> None:
    """Tests that context can be modified in pre-navigation hooks."""
    static_only_predictor_enforce_detection = _SimpleRenderingTypePredictor()

    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=static_only_predictor_enforce_detection,
    )
    user_data_in_pre_nav_hook = []
    user_data_in_handler = []

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        user_data_in_handler.append(context.request.user_data.get('data', None))

    @crawler.pre_navigation_hook
    async def pre_nav_hook(context: AdaptivePlaywrightPreNavCrawlingContext) -> None:
        user_data_in_pre_nav_hook.append(context.request.user_data.get('data', None))
        try:
            # page is available only if it was crawled by PlaywrightCrawler.
            context.page  # noqa:B018 Intentionally "useless expression". Can trigger exception.
            context.request.user_data['data'] = 'pw'
        except AdaptiveContextError:
            context.request.user_data['data'] = 'bs'

    await crawler.run(test_urls[:1])
    # First probe starts from the original user data. The second probe runs on the same request, so it
    # sees the mutation from the first one.
    assert user_data_in_pre_nav_hook == [None, 'pw']
    # Check that the request handler sees changes to user data done by pre nav hooks
    assert user_data_in_handler == ['pw', 'bs']


async def test_playwright_only_pre_navigation_hook(test_urls: list[str]) -> None:
    """Test that hook can be registered for playwright only sub crawler.

    Create a situation where one page is crawled by both sub crawlers. One common pre navigation hook is registered and
    one playwright only pre navigation hook is registered."""
    static_only_predictor_enforce_detection = _SimpleRenderingTypePredictor()

    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=static_only_predictor_enforce_detection,
    )
    pre_nav_hook_common = Mock()
    pre_nav_hook_playwright = Mock()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        pass

    @crawler.pre_navigation_hook
    async def pre_nav_hook(context: AdaptivePlaywrightPreNavCrawlingContext) -> None:
        pre_nav_hook_common(context.request.url)

    @crawler.pre_navigation_hook(playwright_only=True)
    async def pre_nav_hook_pw_only(context: AdaptivePlaywrightPreNavCrawlingContext) -> None:
        pre_nav_hook_playwright(context.page.url)

    await crawler.run(test_urls[:1])

    # Default behavior. Hook is called every time, both static sub crawler and playwright sub crawler.
    pre_nav_hook_common.assert_has_calls([call(test_urls[0]), call(test_urls[0])])
    # Hook is called only by playwright sub crawler.
    pre_nav_hook_playwright.assert_called_once_with('about:blank')


async def test_adaptive_crawling_post_nav_change_to_context(test_urls: list[str]) -> None:
    """Tests that context can be modified in post-navigation hooks."""
    static_only_predictor_enforce_detection = _SimpleRenderingTypePredictor()

    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=static_only_predictor_enforce_detection,
    )
    user_data_in_post_nav_hook = []
    user_data_in_handler = []

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        user_data_in_handler.append(context.request.user_data.get('data', None))

    @crawler.post_navigation_hook
    async def post_nav_hook(context: AdaptivePlaywrightPostNavCrawlingContext) -> None:
        user_data_in_post_nav_hook.append(context.request.user_data.get('data', None))
        try:
            # page is available only if it was crawled by PlaywrightCrawler.
            context.page  # noqa:B018 Intentionally "useless expression". Can trigger exception.
            context.request.user_data['data'] = 'pw'
        except AdaptiveContextError:
            context.request.user_data['data'] = 'bs'

    await crawler.run(test_urls[:1])
    # First probe starts from the original user data. The second probe runs on the same request, so it
    # sees the mutation from the first one.
    assert user_data_in_post_nav_hook == [None, 'pw']
    # Check that the request handler sees changes to user data done by post nav hooks
    assert user_data_in_handler == ['pw', 'bs']


async def test_playwright_only_post_navigation_hook(test_urls: list[str]) -> None:
    """Test that hook can be registered for playwright only sub crawler.

    Create a situation where one page is crawled by both sub crawlers. One common post navigation hook is registered and
    one playwright only post navigation hook is registered."""
    static_only_predictor_enforce_detection = _SimpleRenderingTypePredictor()

    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=static_only_predictor_enforce_detection,
    )
    post_nav_hook_common = Mock()
    post_nav_hook_playwright = Mock()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        pass

    @crawler.post_navigation_hook
    async def post_nav_hook(context: AdaptivePlaywrightPostNavCrawlingContext) -> None:
        post_nav_hook_common(context.request.url)

    @crawler.post_navigation_hook(playwright_only=True)
    async def post_nav_hook_pw_only(context: AdaptivePlaywrightPostNavCrawlingContext) -> None:
        post_nav_hook_playwright(context.page.url)

    await crawler.run(test_urls[:1])

    # Default behavior. Hook is called every time, both static sub crawler and playwright sub crawler.
    post_nav_hook_common.assert_has_calls([call(test_urls[0]), call(test_urls[0])])
    # Hook is called only by playwright sub crawler.
    post_nav_hook_playwright.assert_called_once_with(test_urls[0])


async def test_adaptive_crawling_result(test_urls: list[str]) -> None:
    """Tests that the storage writes of only one sub crawler are stored, also those to a storage the handler opens.

    Enforced rendering type detection to run both sub crawlers."""
    static_only_predictor_enforce_detection = _SimpleRenderingTypePredictor()
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=static_only_predictor_enforce_detection,
    )

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            # page is available only if it was crawled by PlaywrightCrawler.
            context.page  # noqa:B018 Intentionally "useless expression". Can trigger exception.
            handler = 'pw'
        except AdaptiveContextError:
            handler = 'bs'

        await context.push_data({'handler': handler})
        kvs = await KeyValueStore.open(name='adaptive-results')
        await kvs.set_value('handler', handler)
        links = await RequestQueue.open(name='adaptive-links')
        await links.add_request(f'https://placeholder.com/{handler}')

    await crawler.run(test_urls[:1])

    # Enforced rendering type detection will trigger both sub crawlers, but only pw crawler result is saved.
    assert (await crawler.get_data()).items == [{'handler': 'pw'}]
    kvs = await KeyValueStore.open(name='adaptive-results')
    assert await kvs.get_value('handler') == 'pw'
    links = await RequestQueue.open(name='adaptive-links')
    assert await links.get_total_count() == 1
    assert await links.get_request('https://placeholder.com/pw') is not None


async def test_result_checker_gets_run_writes(test_urls: list[str]) -> None:
    """`result_checker` gets the storage writes of the static run and the request."""
    result_checker = Mock(return_value=True)
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0])),
        result_checker=result_checker,
    )

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        await context.push_data({'handler': 'bs'})

    await crawler.run(test_urls[:1])

    dataset = await crawler.get_dataset()
    result, result_context = result_checker.call_args.args
    assert result.dataset_items == {dataset.id: [{'handler': 'bs'}]}
    assert result_context.request.url == test_urls[0]


async def test_result_comparator_gets_run_writes(test_urls: list[str]) -> None:
    """`result_comparator` gets the storage writes of the static and the browser run, and the request."""
    result_comparator = Mock(return_value=True)
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(), result_comparator=result_comparator
    )

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            context.page  # noqa:B018 Intentionally "useless expression". Can trigger exception.
            handler = 'pw'
        except AdaptiveContextError:
            handler = 'bs'
        await context.push_data({'handler': handler})

    await crawler.run(test_urls[:1])

    dataset = await crawler.get_dataset()
    static_result, browser_result, result_context = result_comparator.call_args.args
    assert static_result.dataset_items == {dataset.id: [{'handler': 'bs'}]}
    assert browser_result.dataset_items == {dataset.id: [{'handler': 'pw'}]}
    assert result_context.request.url == test_urls[0]


@pytest.mark.parametrize(
    ('pw_saved_data', 'static_saved_data', 'expected_result_rendering_type'),
    [
        pytest.param({'some': 'data'}, {'some': 'data'}, 'static', id='same-results-from-sub-crawlers'),
        pytest.param({'some': 'data'}, {'different': 'data'}, 'client only', id='different-results-from-sub-crawlers'),
    ],
)
async def test_adaptive_crawling_predictor_calls(
    pw_saved_data: dict[str, str],
    static_saved_data: dict[str, str],
    expected_result_rendering_type: RenderingType,
    test_urls: list[str],
) -> None:
    """Tests expected predictor calls. Same results."""
    some_label = 'bla'
    some_url = test_urls[0]
    static_only_predictor_enforce_detection = _SimpleRenderingTypePredictor()
    requests = [Request.from_url(url=some_url, label=some_label)]
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=static_only_predictor_enforce_detection,
    )

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            # page is available only if it was crawled by PlaywrightCrawler.
            context.page  # noqa:B018 Intentionally "useless expression". Can trigger exception.
            await context.push_data(pw_saved_data)
        except AdaptiveContextError:
            await context.push_data(static_saved_data)

    with (
        patch.object(static_only_predictor_enforce_detection, 'store_result', Mock()) as mocked_store_result,
        patch.object(
            static_only_predictor_enforce_detection, 'predict', Mock(return_value=RenderingTypePrediction('static', 1))
        ) as mocked_predict,
    ):
        await crawler.run(requests)

    assert mocked_predict.call_count == 1
    assert mocked_predict.call_args[0][0].url == requests[0].url

    # If `static` and `client only` results are same, `store_result` should be called with `static`.
    mocked_store_result.assert_called_once_with(mocked_predict.call_args[0][0], expected_result_rendering_type)


def _http_response(status_code: int) -> HttpResponse:
    return Mock(
        spec=HttpResponse,
        status_code=status_code,
        headers={},
        url='https://example.com',
        read=AsyncMock(return_value=b''),
    )


@pytest.mark.parametrize(
    ('static_fetch_outcome', 'expected_stored'),
    [
        pytest.param(impit.ConnectError('Connection reset by peer'), [], id='connection-error'),
        pytest.param(TimeoutError(), [], id='timeout'),
        pytest.param(ProxyError(), [], id='proxy-error'),
        pytest.param(_http_response(403), ['client only'], id='blocked-status-code'),
        pytest.param(_http_response(429), ['client only'], id='429-without-throttling-request-manager'),
        pytest.param(_http_response(404), ['client only'], id='client-error-status-code'),
    ],
)
async def test_detection_run_static_fetch_failure(
    static_fetch_outcome: Exception | HttpResponse, expected_stored: list[str], test_urls: list[str]
) -> None:
    """Test that only a static detection run that is blocked or gets an error status code trains the predictor."""
    predictor = _SimpleRenderingTypePredictor()
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.side_effect = [static_fetch_outcome]
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=predictor,
        http_client=http_client,
    )

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        await context.push_data({'url': context.request.url})

    with patch.object(predictor, 'store_result', Mock()) as mocked_store_result:
        await crawler.run(test_urls[:1])

    http_client.send_request.assert_awaited_once()
    assert [c.args[1] for c in mocked_store_result.call_args_list] == expected_stored


async def test_detection_run_error_in_static_handler_is_stored_as_client_only(test_urls: list[str]) -> None:
    """Test that a static handler failing on its own, e.g. on a missing element, is a `client only` signal."""
    predictor = _SimpleRenderingTypePredictor()
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(rendering_type_predictor=predictor)

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            context.page  # noqa: B018 Intentionally "useless expression". Raises outside the browser sub crawler.
        except AdaptiveContextError:
            raise ValueError('Element not found in the static content') from None

    with patch.object(predictor, 'store_result', Mock()) as mocked_store_result:
        await crawler.run(test_urls[:1])

    mocked_store_result.assert_called_once()
    assert mocked_store_result.call_args.args[1] == 'client only'


async def test_detection_run_hook_accessing_page_is_stored_as_client_only(test_urls: list[str]) -> None:
    """Test that a static detection run failing on a hook that reads `context.page` is a `client only` signal."""
    predictor = _SimpleRenderingTypePredictor()
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(rendering_type_predictor=predictor)

    @crawler.pre_navigation_hook
    async def hook(context: AdaptivePlaywrightPreNavCrawlingContext) -> None:
        context.page  # noqa: B018 Intentionally "useless expression". Raises outside the browser sub crawler.

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        await context.push_data({'url': context.request.url})

    with patch.object(predictor, 'store_result', Mock()) as mocked_store_result:
        await crawler.run(test_urls[:1])

    assert [c.args[1] for c in mocked_store_result.call_args_list] == ['client only']


async def test_detection_run_static_handler_timeout_is_not_stored(test_urls: list[str]) -> None:
    """Test that a static detection run that exceeds the request handler timeout does not train the predictor."""
    predictor = _SimpleRenderingTypePredictor()
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.side_effect = [_http_response(200)]
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=predictor,
        http_client=http_client,
        request_handler_timeout=timedelta(seconds=120),
    )
    mocked_static_handler = Mock(name='static_handler')

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            context.page  # noqa: B018 Intentionally "useless expression". Raises outside the browser sub crawler.
        except AdaptiveContextError:
            mocked_static_handler()
            await asyncio.Event().wait()
        else:
            # The static detection run starts after the browser run and reads the timeout when it starts.
            crawler._request_handler_timeout = timedelta(seconds=1)

    with patch.object(predictor, 'store_result', Mock()) as mocked_store_result:
        await crawler.run(test_urls[:1])

    mocked_static_handler.assert_called_once_with()
    mocked_store_result.assert_not_called()


async def test_adaptive_crawling_result_use_state_isolation(
    key_value_store: KeyValueStore, test_urls: list[str]
) -> None:
    """Tests that global state accessed through `use_state` is changed only by one sub crawler.

    Enforced rendering type detection to run both sub crawlers."""
    static_only_predictor_enforce_detection = _SimpleRenderingTypePredictor()
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=static_only_predictor_enforce_detection,
    )
    await key_value_store.set_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_0', {'counter': 0})
    request_handler_calls = 0

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        nonlocal request_handler_calls
        state = cast('dict[str, int]', await context.use_state())
        request_handler_calls += 1
        state['counter'] += 1

    await crawler.run(test_urls[:1])

    await key_value_store.persist_autosaved_values()

    # Request handler was called twice
    assert request_handler_calls == 2
    # Increment of global state happened only once
    assert (await key_value_store.get_value(f'{BasicCrawler._CRAWLEE_STATE_KEY}_0'))['counter'] == 1


async def test_detection_run_gets_browser_run_state(test_urls: list[str]) -> None:
    """Test that the static detection run gets the state the browser run started with, including unsaved changes."""
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(),
        concurrency_settings=ConcurrencySettings(max_concurrency=1),
    )
    seen_counters: list[int] = []

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        state = cast('dict[str, int]', await context.use_state({'counter': 0}))
        seen_counters.append(state['counter'])
        state['counter'] += 1

    await crawler.run(test_urls)

    # Each request runs the browser handler first, then the static one.
    assert seen_counters == [0, 0, 1, 1]


async def test_detection_run_gets_state_copy_without_browser_use_state(test_urls: list[str]) -> None:
    """Test that the static detection run can't modify the state when the browser run doesn't call `use_state`."""
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(),
    )

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            context.page  # noqa:B018 Intentionally "useless expression". Raises outside the browser sub crawler.
        except AdaptiveContextError:
            state = cast('dict[str, int]', await context.use_state({'counter': 0}))
            state['counter'] += 1

    await crawler.run(test_urls[:1])

    assert await crawler.use_state() == {'counter': 0}


async def test_adaptive_crawling_statistics(test_urls: list[str]) -> None:
    """Test adaptive crawler statistics.

    Crawler set to static crawling, but due to result_checker returning False on static crawling result it
    will do browser crawling instead as well. This increments all three adaptive crawling related stats."""
    static_only_predictor_no_detection = _SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0]))

    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=static_only_predictor_no_detection,
        result_checker=lambda _result, _context: False,
        # Navigation has its own budget. Exceeding either one retries the request and re-increments every counter.
        request_handler_timeout=timedelta(minutes=5),
        playwright_crawler_specific_kwargs={'navigation_timeout': timedelta(minutes=5)},
    )

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        pass

    await crawler.run(test_urls[:1])

    assert crawler.statistics.state.http_only_request_handler_runs == 1
    assert crawler.statistics.state.browser_request_handler_runs == 1
    assert crawler.statistics.state.rendering_type_mispredictions == 1

    # Despite running both sub crawlers the top crawler statistics should count this as one request succeeded.
    assert crawler.statistics.state.requests_succeeded == 1
    assert crawler.statistics.state.requests_failed == 0


@pytest.mark.parametrize(
    ('error_in_pw_crawler', 'static_error_type'),
    [
        pytest.param(False, RuntimeError, id='error-only-in-static-sub-crawler'),
        pytest.param(False, CriticalError, id='critical-error-only-in-static-sub-crawler'),
        pytest.param(True, RuntimeError, id='error-in-both-sub-crawlers'),
    ],
)
async def test_adaptive_crawler_exceptions_in_sub_crawlers(
    *, error_in_pw_crawler: bool, static_error_type: type[Exception], test_urls: list[str]
) -> None:
    """Test that correct results are committed when exceptions are raised in sub crawlers.

    Exception in bs sub crawler will be logged and pw sub crawler used instead.
    Any result from bs sub crawler will be discarded, result form pw crawler will be saved instead.
    (But global state modifications through `use_state` will not be reverted!!!)

    Exception in pw sub crawler will prevent any result from being committed. Even if `push_data` was called before
    the exception
    """
    static_only_no_detection_predictor = _SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0]))

    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=static_only_no_detection_predictor,
    )
    saved_data = {'some': 'data'}

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            # page is available only if it was crawled by PlaywrightCrawler.
            context.page  # noqa:B018 Intentionally "useless expression". Can trigger exception.
            await context.push_data(saved_data)
            if error_in_pw_crawler:
                raise RuntimeError('Some pw sub crawler related error')

        except AdaptiveContextError:
            await context.push_data({'this': 'data should not be saved'})
            raise static_error_type('Some bs sub crawler related error') from None

    await crawler.run(test_urls[:1])

    dataset = await crawler.get_dataset()
    stored_results = [item async for item in dataset.iterate_items()]

    if error_in_pw_crawler:
        assert stored_results == []
    else:
        assert stored_results == [saved_data]


async def test_critical_error_in_browser_run(test_urls: list[str]) -> None:
    """A `CriticalError` from the browser run ends the crawl."""
    browser_only_predictor_no_detection = _SimpleRenderingTypePredictor(
        rendering_types=cycle(['client only']),
        detection_probability_recommendation=cycle([0]),
    )
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=browser_only_predictor_no_detection,
    )
    critical_error = CriticalError('Out of credits')

    @crawler.router.default_handler
    async def request_handler(_context: AdaptivePlaywrightCrawlingContext) -> None:
        raise critical_error

    with pytest.raises(CriticalError) as exc_info:
        await crawler.run(test_urls[:1])

    assert exc_info.value is critical_error


async def test_passed_predictor_left_open(test_urls: list[str]) -> None:
    """A rendering type predictor passed to the crawler stays active after the run, for the caller to exit."""
    async with DefaultRenderingTypePredictor() as predictor:
        crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(rendering_type_predictor=predictor)
        crawler.router.default_handler(AsyncMock())

        await crawler.run(test_urls[:1])

        assert predictor.active


async def test_passed_stats_count_runs(test_urls: list[str]) -> None:
    """Statistics passed to a factory method count the adaptive fields of the crawl."""
    statistics = Statistics(state_model=AdaptivePlaywrightCrawlerStatisticState)
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0])),
        statistics=statistics,
    )
    crawler.router.default_handler(AsyncMock())

    await crawler.run(test_urls[:1])

    assert statistics.state.http_only_request_handler_runs == 1


async def test_adaptive_playwright_crawler_timeout_in_sub_crawler(test_urls: list[str]) -> None:
    """Tests that timeout in static sub crawler forces fall back to browser sub crawler.

    Create situation where static sub crawler blocks(should time out), such error should start browser sub
    crawler.
    """
    static_only_predictor_no_detection = _SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0]))
    # Use a generous timeout so the static pipeline has enough time to reach the handler even on slow CI.
    # The handler will block indefinitely, so the timeout will always fire during the handler's wait.
    request_handler_timeout = timedelta(seconds=10)

    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        max_request_retries=0,
        rendering_type_predictor=static_only_predictor_no_detection,
        request_handler_timeout=request_handler_timeout,
        # Navigation has its own budget, separate from the handler timeout, and no retry is left to absorb it.
        playwright_crawler_specific_kwargs={'navigation_timeout': timedelta(seconds=120)},
    )
    mocked_static_handler = Mock(name='static_handler')
    mocked_browser_handler = Mock(name='browser_handler')

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            # page is available only if it was crawled by PlaywrightCrawler.
            context.page  # noqa:B018 Intentionally "useless expression". Can trigger exception.
            mocked_browser_handler()
        except AdaptiveContextError:
            mocked_static_handler()
            # Relax timeout for the fallback browser request to allow for slow browser startup on CI
            crawler._request_handler_timeout = timedelta(seconds=120)
            # Block indefinitely - will be cancelled when the request_handler_timeout fires.
            await asyncio.Event().wait()

    await crawler.run(test_urls[:1])

    mocked_static_handler.assert_called_once_with()
    # Browser handler was capable of running despite static handler blocking longer than the handler timeout.
    mocked_browser_handler.assert_called_once_with()


async def test_route_timeout_in_sub_crawler(test_urls: list[str]) -> None:
    """Test that the timeout of a router handler replaces the one of the crawler in the sub crawler runs."""
    static_only_predictor_no_detection = _SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0]))
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        max_request_retries=0,
        rendering_type_predictor=static_only_predictor_no_detection,
        request_handler_timeout=timedelta(seconds=0.5),
    )
    mocked_static_handler = Mock(name='static_handler')

    @crawler.router.handler('SLOW', request_handler_timeout=timedelta(seconds=10))
    async def slow_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        await asyncio.sleep(1)
        with suppress(AdaptiveContextError):
            context.page  # noqa:B018 Intentionally "useless expression". Can trigger exception.
            return
        mocked_static_handler()

    stats = await crawler.run([Request.from_url(test_urls[0], label='SLOW')])

    assert stats.requests_succeeded == 1
    mocked_static_handler.assert_called_once_with()


async def test_pre_nav_hook_extends_timeout(test_urls: list[str]) -> None:
    """Test that `extend_timeout` from a pre-navigation hook lets the static sub crawler run past its timeout."""
    static_only_predictor_no_detection = _SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0]))
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        max_request_retries=0,
        rendering_type_predictor=static_only_predictor_no_detection,
        request_handler_timeout=timedelta(seconds=0.5),
    )
    mocked_static_handler = Mock(name='static_handler')

    @crawler.pre_navigation_hook
    async def slow_hook(context: AdaptivePlaywrightPreNavCrawlingContext) -> None:
        await context.extend_timeout(timedelta(seconds=10))
        await asyncio.sleep(1)

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        with suppress(AdaptiveContextError):
            context.page  # noqa:B018 Intentionally "useless expression". Can trigger exception.
            return
        mocked_static_handler()

    stats = await crawler.run(test_urls[:1])

    assert stats.requests_succeeded == 1
    mocked_static_handler.assert_called_once_with()


async def test_adaptive_playwright_crawler_default_predictor(test_urls: list[str]) -> None:
    """Test default rendering type predictor integration into crawler."""

    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser()
    mocked_static_handler = Mock()
    mocked_browser_handler = Mock()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            # page is available only if it was crawled by PlaywrightCrawler.
            context.page  # noqa:B018 Intentionally "useless expression". Can trigger exception.
            mocked_browser_handler()
        except AdaptiveContextError:
            mocked_static_handler()

    await crawler.run(test_urls[:1])

    # First prediction should trigger rendering type detection as the predictor does not have any data for prediction.
    mocked_static_handler.assert_called_once_with()
    mocked_browser_handler.assert_called_once_with()


@pytest.mark.parametrize(
    ('rendering_type', 'detection_probability', 'static_result_valid'),
    [
        pytest.param('static', 0, True, id='static'),
        pytest.param('client only', 0, True, id='browser'),
        pytest.param('static', 0, False, id='static-result-rejected'),
        pytest.param('static', 1, True, id='detection'),
    ],
)
async def test_on_skipped_request(
    server_url: URL, rendering_type: RenderingType, detection_probability: float, *, static_result_valid: bool
) -> None:
    """Links skipped because of robots.txt reach the callback once, from the sub crawler run that is committed."""
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(
            rendering_types=cycle([rendering_type]),
            detection_probability_recommendation=cycle([detection_probability]),
        ),
        result_checker=lambda _result, _context: static_result_valid,
        respect_robots_txt_file=True,
    )
    skip = Mock()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        await context.enqueue_links()

    @crawler.on_skipped_request
    async def skipped_hook(request: Request, _reason: SkippedReason) -> None:
        skip(request.url)

    await crawler.run([str(server_url / 'start_enqueue')])

    assert skip.call_count == 4
    skip.assert_has_calls([call(str(server_url / f'page_{index}')) for index in range(1, 5)], any_order=True)


async def test_on_skipped_request_error_fails_request(server_url: URL) -> None:
    """An error in the skipped request callback fails the request and the crawl goes on."""
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0])),
        respect_robots_txt_file=True,
        max_request_retries=0,
    )

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        await context.enqueue_links()

    @crawler.on_skipped_request
    async def skipped_hook(_request: Request, _reason: SkippedReason) -> None:
        raise RuntimeError('Skipped request callback failed')

    stats = await crawler.run([str(server_url / 'start_enqueue')])

    assert stats.requests_failed == 1


async def test_fetches_robots_txt_once(server_url: URL, monkeypatch: pytest.MonkeyPatch) -> None:
    """The crawler and its sub crawlers fetch the robots.txt file of a domain once, detection runs included."""
    find = AsyncMock(wraps=RobotsTxtFile.find)
    monkeypatch.setattr(RobotsTxtFile, 'find', find)
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([1])),
        respect_robots_txt_file=True,
    )

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        await context.enqueue_links()

    await crawler.run([str(server_url / 'start_enqueue')])

    find.assert_awaited_once()


async def test_repeated_run_keeps_own_stats(test_urls: list[str]) -> None:
    """A repeated `run()` adds to the default statistics of the crawler, since it continues the crawl."""
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0])),
    )
    crawler.router.default_handler(AsyncMock())

    await crawler.run(test_urls[:1])
    stats = await crawler.run(test_urls[1:])

    assert stats.requests_succeeded == len(test_urls)


async def test_adaptive_context_query_selector_beautiful_soup(test_urls: list[str]) -> None:
    """Test that `context.query_selector_one` works regardless of the crawl type for BeautifulSoup variant.

    Handler tries to locate two elements h1 and h2.
    h1 exists immediately, h2 is created dynamically by inline JS snippet embedded in the html.
    Create situation where page is crawled with static sub crawler first.
    Static sub crawler should be able to locate only h1. It will try to wait for h2, trying to wait for h2 will trigger
    `AdaptiveContextError` which will force the adaptive crawler to try playwright sub crawler instead. Playwright sub
    crawler is able to wait for the h2 element."""

    # Get page with injected JS code that will add some element after timeout
    static_only_predictor_no_detection = _SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0]))

    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        max_request_retries=1,
        rendering_type_predictor=static_only_predictor_no_detection,
    )

    mocked_h1_handler = Mock()
    mocked_h2_handler = Mock()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        h1 = await context.query_selector_one('h1', timeout=_ELEMENT_WAIT_TIMEOUT)
        mocked_h1_handler(h1)
        h2 = await context.query_selector_one('h2', timeout=_ELEMENT_WAIT_TIMEOUT)
        mocked_h2_handler(h2)

    await crawler.run(test_urls[:1])

    expected_h1_tag = Tag(name='h1')
    expected_h1_tag.append(_H1_TEXT)

    expected_h2_tag = Tag(name='h2')
    expected_h2_tag.append(_H2_TEXT)

    # Called by both sub crawlers
    mocked_h1_handler.assert_has_calls([call(expected_h1_tag), call(expected_h1_tag)])
    # Called only by pw sub crawler
    mocked_h2_handler.assert_has_calls([call(expected_h2_tag)])


async def test_adaptive_context_query_selector_parsel(test_urls: list[str]) -> None:
    """Test that `context.query_selector_one` works regardless of the crawl type for Parsel variant.

    Handler tries to locate two elements h1 and h2.
    h1 exists immediately, h2 is created dynamically by inline JS snippet embedded in the html.
    Create situation where page is crawled with static sub crawler first.
    Static sub crawler should be able to locate only h1. It will try to wait for h2, trying to wait for h2 will trigger
    `AdaptiveContextError` which will force the adaptive crawler to try playwright sub crawler instead. Playwright sub
    crawler is able to wait for the h2 element."""

    # Get page with injected JS code that will add some element after timeout
    static_only_predictor_no_detection = _SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0]))
    expected_h1_tag = f'<h1>{_H1_TEXT}</h1>'
    expected_h2_tag = f'<h2>{_H2_TEXT}</h2>'

    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(
        max_request_retries=1,
        rendering_type_predictor=static_only_predictor_no_detection,
    )

    mocked_h1_handler = Mock()
    mocked_h2_handler = Mock()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        if h1 := await context.query_selector_one('h1', timeout=_ELEMENT_WAIT_TIMEOUT):
            mocked_h1_handler(type(h1), h1.get())
        if h2 := await context.query_selector_one('h2', timeout=_ELEMENT_WAIT_TIMEOUT):
            mocked_h2_handler(type(h2), h2.get())

    await crawler.run(test_urls[:1])

    # Called by both sub crawlers
    mocked_h1_handler.assert_has_calls([call(Selector, expected_h1_tag), call(Selector, expected_h1_tag)])
    # Called only by pw sub crawler
    mocked_h2_handler.assert_has_calls([call(Selector, expected_h2_tag)])


async def test_adaptive_context_parse_with_static_parser_parsel(test_urls: list[str]) -> None:
    """Test `context.parse_with_static_parser` works regardless of the crawl type for Parsel variant.

    (Test covers also  `context.wait_for_selector`, which is called by `context.parse_with_static_parser`)
    """
    static_only_predictor_no_detection = _SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0]))
    expected_h2_tag = f'<h2>{_H2_TEXT}</h2>'

    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(
        max_request_retries=1,
        rendering_type_predictor=static_only_predictor_no_detection,
    )

    mocked_h2_handler = Mock()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        h2_static = context.parsed_content.css('h2')  # Should not find anything
        mocked_h2_handler(h2_static)

        # Reparse whole page after h2 appears
        parsed_content_after_h2_appeared = await context.parse_with_static_parser(
            selector='h2', timeout=_ELEMENT_WAIT_TIMEOUT
        )
        mocked_h2_handler(parsed_content_after_h2_appeared.css('h2')[0].get())

    await crawler.run(test_urls[:1])

    mocked_h2_handler.assert_has_calls(
        [
            call([]),  # Static sub crawler tried and did not find h2.
            call([]),  # Playwright sub crawler tried and did not find h2 without waiting.
            call(expected_h2_tag),  # Playwright waited for h2 to appear.
        ]
    )


async def test_adaptive_context_helpers_on_changed_selector(test_urls: list[str]) -> None:
    """Test that context helpers work on latest version of the page.

    Scenario where page is changed after a while. H2 element is added and text of H3 element is modified.
    Test that context helpers automatically work on latest version of the page by reading H3 element and expecting it's
    dynamically changed text instead of the original static text.
    """
    browser_only_predictor_no_detection = _SimpleRenderingTypePredictor(
        rendering_types=cycle(['client only']),
        detection_probability_recommendation=cycle([0]),
    )
    expected_h3_tag = f'<h3>{_H3_CHANGED_TEXT}</h3>'

    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(
        max_request_retries=1,
        rendering_type_predictor=browser_only_predictor_no_detection,
    )

    mocked_h3_handler = Mock()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        await context.query_selector_one('h2')  # Wait for change that is indicated by appearance of h2 element.
        if h3 := await context.query_selector_one('h3'):
            mocked_h3_handler(h3.get())  # Get updated h3 element.

    await crawler.run(test_urls[:1])

    mocked_h3_handler.assert_called_once_with(expected_h3_tag)


async def test_adaptive_context_query_non_existing_element(test_urls: list[str]) -> None:
    """Test that querying non-existing selector returns `None`"""
    browser_only_predictor_no_detection = _SimpleRenderingTypePredictor(
        rendering_types=cycle(['client only']),
        detection_probability_recommendation=cycle([0]),
    )

    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(
        max_request_retries=1,
        rendering_type_predictor=browser_only_predictor_no_detection,
    )

    mocked_h3_handler = Mock()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        mocked_h3_handler(await context.query_selector_one('non sense selector', timeout=timedelta(milliseconds=1)))

    await crawler.run(test_urls[:1])

    mocked_h3_handler.assert_called_once_with(None)


@pytest.mark.parametrize(
    ('test_input', 'expected_request_state'),
    [
        pytest.param(
            TestInput(
                expected_pw_count=0,
                expected_static_count=2,
                rendering_types=cycle(['static']),
                detection_probability_recommendation=cycle([0]),
            ),
            ['initial', 'static'],
            id='static-only',
        ),
        pytest.param(
            TestInput(
                expected_pw_count=2,
                expected_static_count=0,
                rendering_types=cycle(['client only']),
                detection_probability_recommendation=cycle([0]),
            ),
            ['initial', 'browser'],
            id='client-only',
        ),
        pytest.param(
            TestInput(
                expected_pw_count=2,
                expected_static_count=2,
                rendering_types=cycle(['static', 'client only']),
                detection_probability_recommendation=cycle([1]),
            ),
            # Both sub crawlers run on the same request: browser first, then the static detection probe.
            # Mutations from both handlers persist.
            ['initial', 'browser', 'static'],
            id='enforced-rendering-type-detection',
        ),
    ],
)
async def test_change_context_state_after_handling(
    test_input: TestInput, expected_request_state: list[str], server_url: URL
) -> None:
    """Test that context state is saved after handling the request."""
    predictor = _SimpleRenderingTypePredictor(
        rendering_types=test_input.rendering_types,
        detection_probability_recommendation=test_input.detection_probability_recommendation,
    )

    request_queue = await RequestQueue.open(name='state-test')
    used_session_id = None

    async with SessionPool() as session_pool:
        crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
            rendering_type_predictor=predictor,
            session_pool=session_pool,
            request_manager=request_queue,
        )

        @crawler.router.default_handler
        async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
            nonlocal used_session_id

            used_session_id = context.session.id
            cast('Session', context.session).user_data['session_state'] = True

            try:
                # `page` is only available in the browser sub crawler, static crawling raises here.
                _ = context.page
                handler_type = 'browser'
            except AdaptiveContextError:
                handler_type = 'static'

            if isinstance(context.request.user_data['request_state'], list):
                context.request.user_data['request_state'].append(handler_type)

        request = Request.from_url(str(server_url), user_data={'request_state': ['initial']})

        await crawler.run([request])

        assert used_session_id is not None

        session = await session_pool.get_session(used_session_id)
        check_request = await request_queue.get_request(request.unique_key)

        assert session is not None
        assert check_request is not None

        assert session.user_data.get('session_state') is True

        assert check_request.user_data.get('request_state') == expected_request_state

        await request_queue.drop()


async def test_adaptive_playwright_crawler_with_sql_storage(test_urls: list[str], tmp_path: Path) -> None:
    """Tests that AdaptivePlaywrightCrawler can be initialized with SqlStorageBackend."""
    storage_dir = tmp_path / 'test_table.db'

    async with SqlStorageBackend(connection_string=f'sqlite+aiosqlite:///{storage_dir}') as storage_backend:
        crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
            storage_backend=storage_backend,
        )

        mocked_handler = Mock()

        @crawler.router.default_handler
        async def request_handler(_context: AdaptivePlaywrightCrawlingContext) -> None:
            mocked_handler()

        await crawler.run(test_urls[:1])

        mocked_handler.assert_called()


async def test_throttled_429_is_deferred(monkeypatch: pytest.MonkeyPatch) -> None:
    """A throttled 429 from the browser sub crawler is retried later without spending a retry."""
    url = 'https://throttled.placeholder.com/page'
    throttler = await open_throttler_held_until_reclaim(monkeypatch)
    failed_request_handler = AsyncMock()
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(
            rendering_types=cycle(['client only']), detection_probability_recommendation=cycle([0])
        ),
        request_manager=throttler,
        max_request_retries=0,
    )
    crawler.failed_request_handler(failed_request_handler)
    statuses = [429, 200]
    handled: list[AdaptivePlaywrightCrawlingContext] = []

    @crawler.pre_navigation_hook
    async def fulfill_with_next_status(context: AdaptivePlaywrightPreNavCrawlingContext) -> None:
        status = statuses.pop(0)
        await context.page.route(url, lambda route: route.fulfill(status=status, body='<html></html>'))

    @crawler.router.default_handler
    async def handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        handled.append(context)

    await crawler.run([url])

    assert [context.response.status for context in handled] == [200]
    failed_request_handler.assert_not_called()
    assert handled[0].request.retry_count == 0


async def test_throttled_static_429_is_deferred(monkeypatch: pytest.MonkeyPatch) -> None:
    """A throttled 429 from the static sub crawler defers the request without falling back to the browser."""
    url = 'https://throttled.placeholder.com/page'
    throttler = await open_throttler_held_until_reclaim(monkeypatch)
    record_pacing_signal = Mock(wraps=throttler.record_pacing_signal)
    monkeypatch.setattr(throttler, 'record_pacing_signal', record_pacing_signal)
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.side_effect = [
        Mock(
            spec=HttpResponse,
            status_code=status,
            headers={},
            url=url,
            read=AsyncMock(return_value=b''),
        )
        for status in (429, 200)
    ]
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(
            rendering_types=cycle(['static']), detection_probability_recommendation=cycle([0])
        ),
        request_manager=throttler,
        http_client=http_client,
        max_request_retries=0,
    )
    browser_navigations = Mock()

    @crawler.pre_navigation_hook
    async def track_browser_navigation(context: AdaptivePlaywrightPreNavCrawlingContext) -> None:
        with suppress(AdaptiveContextError):
            context.page  # noqa:B018 Intentionally "useless expression". Raises outside the browser sub crawler.
            browser_navigations()

    handled: list[AdaptivePlaywrightCrawlingContext] = []

    @crawler.router.default_handler
    async def handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        handled.append(context)

    await crawler.run([url])

    browser_navigations.assert_not_called()
    assert http_client.send_request.await_count == 2
    assert len(handled) == 1
    assert handled[0].request.retry_count == 0
    assert throttler._domain_states['throttled.placeholder.com'].consecutive_429_count == 1
    record_pacing_signal.assert_called_once()


async def test_static_handler_raised_throttled_error_is_deferred(monkeypatch: pytest.MonkeyPatch) -> None:
    """A `RequestThrottledError` from the static handler defers the request without falling back to the browser."""
    url = 'https://throttled.placeholder.com/page'
    throttler = await open_throttler_held_until_reclaim(monkeypatch)
    record_pacing_signal = Mock(wraps=throttler.record_pacing_signal)
    monkeypatch.setattr(throttler, 'record_pacing_signal', record_pacing_signal)
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.return_value = Mock(
        spec=HttpResponse,
        status_code=200,
        headers={},
        url=url,
        read=AsyncMock(return_value=b''),
    )
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(
            rendering_types=cycle(['static']), detection_probability_recommendation=cycle([0])
        ),
        request_manager=throttler,
        http_client=http_client,
        max_request_retries=0,
    )
    browser_navigations = Mock()
    handler_calls = Mock()

    @crawler.pre_navigation_hook
    async def track_browser_navigation(context: AdaptivePlaywrightPreNavCrawlingContext) -> None:
        with suppress(AdaptiveContextError):
            context.page  # noqa:B018 Intentionally "useless expression". Raises outside the browser sub crawler.
            browser_navigations()

    @crawler.router.default_handler
    async def handler(_context: AdaptivePlaywrightCrawlingContext) -> None:
        handler_calls()
        if handler_calls.call_count == 1:
            raise RequestThrottledError

    await crawler.run([url])

    browser_navigations.assert_not_called()
    assert handler_calls.call_count == 2
    assert throttler._domain_states['throttled.placeholder.com'].consecutive_429_count == 1
    record_pacing_signal.assert_called_once()


async def test_static_throttled_error_without_backoff_falls_back_to_browser(test_urls: list[str]) -> None:
    """A `RequestThrottledError` from the static handler whose domain nothing holds back falls back to the browser."""
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(
            rendering_types=cycle(['static']), detection_probability_recommendation=cycle([0])
        ),
        max_request_retries=0,
    )
    rendering_types = Mock()

    @crawler.router.default_handler
    async def handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            context.page  # noqa:B018 Intentionally "useless expression". Raises outside the browser sub crawler.
        except AdaptiveContextError:
            rendering_types('static')
            raise RequestThrottledError from None
        rendering_types('client only')

    await crawler.run(test_urls[:1])

    assert [c.args[0] for c in rendering_types.call_args_list] == ['static', 'client only']


@pytest.mark.parametrize(
    'crawler_factory',
    [
        pytest.param(
            lambda static_kwargs, **kwargs: AdaptivePlaywrightCrawler(
                static_parser=BeautifulSoupParser(),
                static_crawler_specific_kwargs=static_kwargs,
                **kwargs,
            ),
            id='init',
        ),
        pytest.param(
            lambda static_kwargs, **kwargs: AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
                static_crawler_specific_kwargs=static_kwargs,
                **kwargs,
            ),
            id='beautifulsoup-factory',
        ),
        pytest.param(
            lambda static_kwargs, **kwargs: AdaptivePlaywrightCrawler.with_parsel_static_parser(
                static_crawler_specific_kwargs=static_kwargs,
                **kwargs,
            ),
            id='parsel-factory',
        ),
    ],
)
async def test_static_crawler_specific_kwargs_applied(
    crawler_factory: Callable[..., AdaptivePlaywrightCrawler[Any, Any, Any]],
) -> None:
    """Apply `static_crawler_specific_kwargs` only to the static sub crawler without overriding shared settings."""
    shared_http_client = AsyncMock(spec=IHttpClient, active=True)
    static_http_client = AsyncMock(spec=IHttpClient, active=True)
    static_http_client.send_request.return_value = Mock(
        spec=HttpResponse,
        status_code=404,
        headers={},
        url='https://example.com',
        read=AsyncMock(return_value=b'<h1>Static page</h1>'),
    )
    static_navigation_timeout = timedelta(seconds=17)

    static_kwargs: _StaticCrawlerAdditionalOptions = {
        'http_client': static_http_client,
        'navigation_timeout': static_navigation_timeout,
        'ignore_http_error_status_codes': [404],
    }

    with patch(
        'crawlee.crawlers._adaptive_playwright._adaptive_playwright_crawler.PlaywrightCrawler',
        wraps=PlaywrightCrawler,
    ) as pw_crawler_cls:
        crawler = crawler_factory(
            static_kwargs,
            rendering_type_predictor=_SimpleRenderingTypePredictor(
                rendering_types=cycle(['static']), detection_probability_recommendation=cycle([0])
            ),
            http_client=shared_http_client,
            ignore_http_error_status_codes=[500],
        )

    pw_crawler_cls.assert_called_once()
    pw_kwargs = pw_crawler_cls.call_args.kwargs
    assert pw_kwargs['http_client'] is shared_http_client
    assert pw_kwargs['ignore_http_error_status_codes'] == (500,)
    assert 'navigation_timeout' not in pw_kwargs

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        await context.push_data({'url': context.request.url})

    with patch(
        'crawlee.crawlers._abstract_http._abstract_http_crawler.SharedTimeout', wraps=SharedTimeout
    ) as shared_timeout_cls:
        await crawler.run(['https://example.com'])

    static_http_client.send_request.assert_awaited_once()
    shared_timeout_cls.assert_called_once_with(static_navigation_timeout)
    shared_http_client.send_request.assert_not_awaited()
    # The caller enters and exits a passed client.
    static_http_client.__aenter__.assert_not_awaited()
    static_http_client.__aexit__.assert_not_awaited()
    assert crawler.statistics.state.http_only_request_handler_runs == 1
    assert crawler.statistics.state.browser_request_handler_runs == 0
    assert (await crawler.get_data()).items == [{'url': 'https://example.com'}]


@pytest.mark.parametrize(
    ('options', 'encoding', 'content_type'),
    [
        pytest.param({}, 'cp1250', 'text/html; charset=windows-1250', id='declared'),
        pytest.param({'suggest_response_encoding': 'cp1250'}, 'cp1250', 'text/html', id='suggested'),
        pytest.param(
            {'suggest_response_encoding': 'cp1250'},
            'cp1250',
            'text/html; charset=nonsense',
            id='suggested-unknown-charset',
        ),
        pytest.param({'force_response_encoding': 'cp1250'}, 'cp1250', 'text/html; charset=utf-8', id='forced'),
        pytest.param(
            {'force_response_encoding': 'cp1250'},
            'cp1250',
            'text/html; charset=iso-8859-1',
            id='forced-over-single-byte',
        ),
        pytest.param(
            {'force_response_encoding': 'utf-8'},
            'utf-8',
            'text/html; charset=iso-8859-1',
            id='forced-utf-8-over-single-byte',
        ),
        pytest.param(
            {'force_response_encoding': 'utf-8'},
            'utf-8',
            'text/html; charset=shift_jis',
            id='forced-utf-8-over-multi-byte',
        ),
        pytest.param({}, 'utf-8', 'text/plain', id='plain-text'),
        pytest.param({'suggest_response_encoding': 'cp1250'}, 'cp1250', 'text/plain', id='suggested-plain-text'),
        pytest.param({'force_response_encoding': 'cp1250'}, 'cp1250', 'text/plain', id='forced-plain-text'),
        pytest.param({}, 'utf-8-sig', 'text/html; charset=iso-8859-1', id='bom-over-header'),
        pytest.param({'suggest_response_encoding': 'cp1250'}, 'utf-8-sig', 'text/plain', id='bom-over-suggested'),
    ],
)
async def test_response_encoding(
    options: _StaticCrawlerAdditionalOptions, encoding: str, content_type: str, server_url: URL
) -> None:
    """Both sub crawlers read the page in the same encoding, so the page is detected as static."""
    # In `cp1250`, 'ť' is a byte that `windows-1252`, which browsers use for `iso-8859-1`, leaves undefined.
    body = '<h1>kůň ťuká</h1>'.encode(encoding)
    url = server_url.with_path('echo_content').with_query(base64=b64encode(body).decode(), c_type=content_type)
    predictor = _SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([1]))
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(
        rendering_type_predictor=predictor, static_crawler_specific_kwargs=options
    )
    contents = []
    hook_snapshots = []

    @crawler.post_navigation_hook
    async def hook(context: AdaptivePlaywrightPostNavCrawlingContext) -> None:
        hook_snapshots.append((await context.get_snapshot()).html)

    @crawler.router.default_handler
    async def handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        text = context.parsed_content.css('h1::text').get()
        contents.append((text, (await context.get_snapshot()).html))
        await context.push_data({'text': text})

    with patch.object(predictor, 'store_result', Mock()) as mocked_store_result:
        await crawler.run([str(url)])

    # The browser attempt runs first, then the static one.
    assert contents == [('kůň ťuká', '<h1>kůň ťuká</h1>')] * 2
    assert hook_snapshots == ['<h1>kůň ťuká</h1>'] * 2
    mocked_store_result.assert_called_once()
    assert mocked_store_result.call_args.args[1] == 'static'


async def test_forced_encoding_with_invalid_byte(server_url: URL) -> None:
    """An invalid byte garbles only one character of a page read in the forced encoding, in both sub crawlers."""
    body = '<h1>kůň</h1>'.encode() + b'\xc5'
    url = server_url.with_path('echo_content').with_query(
        base64=b64encode(body).decode(), c_type='text/html; charset=iso-8859-1'
    )
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([1])),
        static_crawler_specific_kwargs={'force_response_encoding': 'utf-8'},
    )
    snapshots = []

    @crawler.router.default_handler
    async def handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        snapshots.append((await context.get_snapshot()).html)

    await crawler.run([str(url)])

    # The browser attempt runs first, then the static one.
    assert snapshots == ['<h1>kůň</h1>\ufffd'] * 2


@pytest.mark.parametrize(
    ('rendering_type', 'save_response_cookies', 'expected_cookies'),
    [
        pytest.param('static', True, {'a'}, id='static-saved'),
        pytest.param('static', False, set(), id='static-not-saved'),
        pytest.param('client only', True, {'a'}, id='browser-saved'),
        pytest.param('client only', False, set(), id='browser-not-saved'),
    ],
)
async def test_save_response_cookies(
    *, rendering_type: RenderingType, save_response_cookies: bool, expected_cookies: set[str], server_url: URL
) -> None:
    """Test that `save_response_cookies` controls saving the response cookies to the session in both sub crawlers."""
    predictor = _SimpleRenderingTypePredictor(
        rendering_types=cycle([rendering_type]), detection_probability_recommendation=cycle([0])
    )

    async with SessionPool(max_pool_size=1) as session_pool:
        crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(
            rendering_type_predictor=predictor,
            save_response_cookies=save_response_cookies,
            session_pool=session_pool,
        )

        @crawler.router.default_handler
        async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
            pass

        await crawler.run([str(server_url.with_path('set_cookies').extend_query(a=1))])

        session = await session_pool.get_session()

    assert {cookie['name'] for cookie in session.cookies.get_cookies_as_dicts()} == expected_cookies


async def test_static_sub_crawler_sends_through_crawler_http_client(test_urls: list[str]) -> None:
    """The static sub crawler sends through the default HTTP client of the crawler, which closes only that client."""
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        rendering_type_predictor=_SimpleRenderingTypePredictor(
            rendering_types=cycle(['static']), detection_probability_recommendation=cycle([0])
        ),
    )

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        pass

    with (
        patch.object(
            ImpitHttpClient, 'send_request', autospec=True, side_effect=ImpitHttpClient.send_request
        ) as send_request,
        patch.object(ImpitHttpClient, 'cleanup', autospec=True, side_effect=ImpitHttpClient.cleanup) as cleanup,
    ):
        stats = await crawler.run(test_urls[:1])

    sending_clients = {send_call.args[0] for send_call in send_request.await_args_list}
    closed_clients = {cleanup_call.args[0] for cleanup_call in cleanup.await_args_list}
    assert stats.requests_succeeded == 1
    assert sending_clients == {crawler._http_client}
    assert closed_clients == {crawler._http_client}


async def test_enqueue_links_by_clicking_elements(server_url: URL) -> None:
    """Test that clicking elements is available in the browser sub crawler, and raises in the static one."""
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        max_request_retries=0,
        rendering_type_predictor=_SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0])),
    )
    static_handler = Mock()
    visited = list[str]()

    @crawler.router.default_handler
    async def handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            enqueue_links_by_clicking_elements = context.enqueue_links_by_clicking_elements
        except AdaptiveContextError:
            static_handler()
            raise
        await enqueue_links_by_clicking_elements(selector='.link', label='CLICKED')

    @crawler.router.handler('CLICKED')
    async def clicked_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        visited.append(context.request.url)

    content = '<div class="link" onclick="location.href = `/clicked`"></div>'
    await crawler.run([str((server_url / 'echo_content').with_query(content=content))])

    static_handler.assert_called_once_with()
    assert visited == [str(server_url / 'clicked')]


async def test_list_downloads(server_url: URL) -> None:
    """Test that the downloads are available in the browser sub crawler, and raise in the static one."""
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        max_request_retries=0,
        rendering_type_predictor=_SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([0])),
    )
    static_handler = Mock()
    names = list[str]()

    @crawler.router.default_handler
    async def handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        try:
            list_downloads = context.list_downloads
        except AdaptiveContextError:
            static_handler()
            raise
        async with context.page.expect_download():
            await context.page.click('a')
        names.extend(download.suggested_filename for download in list_downloads())

    file_url = (server_url / 'file').with_query(content_disposition='attachment; filename="report.bin"')
    content = f"<a href='{file_url}'>file</a>"
    await crawler.run([str((server_url / 'echo_content').with_query(content=content))])

    static_handler.assert_called_once_with()
    assert names == ['report.bin']


async def test_list_downloads_in_post_navigation_hook(server_url: URL) -> None:
    """Test that a post-navigation hook lists the downloads with the browser, and raises in the static sub crawler."""
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        max_request_retries=0,
        rendering_type_predictor=_SimpleRenderingTypePredictor(detection_probability_recommendation=cycle([1])),
    )
    names = list[list[str]]()
    static_hook = Mock()

    @crawler.router.default_handler
    async def handler(_context: AdaptivePlaywrightCrawlingContext) -> None:
        pass

    @crawler.post_navigation_hook
    async def hook(context: AdaptivePlaywrightPostNavCrawlingContext) -> None:
        try:
            list_downloads = context.list_downloads
        except AdaptiveContextError:
            static_hook()
            return
        names.append([download.suggested_filename for download in list_downloads()])

    file_url = (server_url / 'file').with_query(content_disposition='attachment; filename="report.bin"')
    content = f"<iframe src='{file_url}'></iframe>"
    await crawler.run([str((server_url / 'echo_content').with_query(content=content))])

    static_hook.assert_called_once_with()
    assert names == [['report.bin']]


@pytest.mark.parametrize('is_async', [pytest.param(False, id='sync'), pytest.param(True, id='async')])
async def test_should_propagate_error_retries_without_browser_fallback(*, is_async: bool) -> None:
    """Propagate static HTTP pipeline errors into normal retry handling without browser fallback."""
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.return_value = Mock(
        spec=HttpResponse,
        status_code=404,
        headers={},
        url='https://example.com/missing',
        read=AsyncMock(return_value=b'Error'),
    )

    calls: list[tuple[Exception, BasicCrawlingContext]] = []

    def sync_callback(error: Exception, context: BasicCrawlingContext) -> bool:
        calls.append((error, context))
        return True

    async def async_callback(error: Exception, context: BasicCrawlingContext) -> bool:
        await asyncio.sleep(0)
        calls.append((error, context))
        return True

    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        http_client=http_client,
        rendering_type_predictor=_SimpleRenderingTypePredictor(
            rendering_types=cycle(['static']), detection_probability_recommendation=cycle([0])
        ),
        should_propagate_error=async_callback if is_async else sync_callback,
        max_request_retries=1,
    )

    browser_navigations = Mock()

    @crawler.pre_navigation_hook
    async def track_browser_navigation(context: AdaptivePlaywrightPreNavCrawlingContext) -> None:
        with suppress(AdaptiveContextError):
            context.page  # noqa:B018 Intentionally "useless expression". Raises outside the browser sub crawler.
            browser_navigations()

    failed_handler = AsyncMock()
    crawler.failed_request_handler(failed_handler)

    await crawler.run(['https://example.com/missing'])

    assert len(calls) == 1
    assert isinstance(calls[0][0], HttpClientStatusCodeError)
    assert calls[0][1].request.url == 'https://example.com/missing'
    failed_handler.assert_awaited_once()
    assert isinstance(failed_handler.call_args.args[1], HttpClientStatusCodeError)
    browser_navigations.assert_not_called()
    assert crawler.statistics.state.http_only_request_handler_runs == 1
    assert crawler.statistics.state.browser_request_handler_runs == 0
    assert crawler.statistics.state.requests_failed == 1


async def test_should_propagate_error_propagates_handler_exception() -> None:
    """Propagate matching handler exceptions without falling back to the browser sub crawler."""
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.return_value = Mock(
        spec=HttpResponse,
        status_code=200,
        headers={},
        url='https://example.com/fatal',
        read=AsyncMock(return_value=b'<h1>Static</h1>'),
    )

    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(
        http_client=http_client,
        rendering_type_predictor=_SimpleRenderingTypePredictor(
            rendering_types=cycle(['static']), detection_probability_recommendation=cycle([0])
        ),
        should_propagate_error=lambda error, _context: isinstance(error, ValueError),
        max_request_retries=0,
    )

    browser_navigations = Mock()

    @crawler.pre_navigation_hook(playwright_only=True)
    async def track_browser_navigation(context: AdaptivePlaywrightPreNavCrawlingContext) -> None:
        browser_navigations(context.request.url)

    @crawler.router.default_handler
    async def request_handler(_context: AdaptivePlaywrightCrawlingContext) -> None:
        raise ValueError('validation error')

    await crawler.run(['https://example.com/fatal'])

    browser_navigations.assert_not_called()
    assert crawler.statistics.state.http_only_request_handler_runs == 1
    assert crawler.statistics.state.browser_request_handler_runs == 0
    assert crawler.statistics.state.requests_failed == 1


async def test_should_propagate_error_callback_exception_fails_only_request() -> None:
    """An exception raised inside `should_propagate_error` fails only that request and lets the crawl continue."""
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.side_effect = [
        Mock(
            spec=HttpResponse,
            status_code=200,
            headers={},
            url='https://example.com/boom',
            read=AsyncMock(return_value=b'<h1>Static</h1>'),
        ),
        Mock(
            spec=HttpResponse,
            status_code=200,
            headers={},
            url='https://example.com/ok',
            read=AsyncMock(return_value=b'<h1>OK</h1>'),
        ),
    ]

    def buggy_predicate(_error: Exception, _context: BasicCrawlingContext) -> bool:
        raise KeyError('missing key')

    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        http_client=http_client,
        rendering_type_predictor=_SimpleRenderingTypePredictor(
            rendering_types=cycle(['static']), detection_probability_recommendation=cycle([0])
        ),
        should_propagate_error=buggy_predicate,
        max_request_retries=0,
    )

    failed_handler = AsyncMock()
    crawler.failed_request_handler(failed_handler)
    succeeded = Mock()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        if context.request.url.endswith('/boom'):
            raise ValueError('static boom')
        succeeded(context.request.url)

    await crawler.run(['https://example.com/boom', 'https://example.com/ok'])

    failed_handler.assert_awaited_once()
    assert failed_handler.call_args.args[0].request.url == 'https://example.com/boom'
    assert isinstance(failed_handler.call_args.args[1], KeyError)
    succeeded.assert_called_once_with('https://example.com/ok')
    assert crawler.statistics.state.requests_failed == 1
    assert crawler.statistics.state.requests_succeeded == 1
    assert crawler.statistics.state.browser_request_handler_runs == 0


async def test_static_redirect_outside_enqueue_strategy_skips_browser_and_callback() -> None:
    """An out-of-scope redirect in the static pipeline marks the request handled without browser fallback."""
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.return_value = Mock(
        spec=HttpResponse,
        status_code=200,
        headers={},
        url='https://other-host.example/redirected',
        read=AsyncMock(return_value=b'<h1>Redirected</h1>'),
    )

    should_propagate_error = Mock(return_value=False)
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        http_client=http_client,
        rendering_type_predictor=_SimpleRenderingTypePredictor(
            rendering_types=cycle(['static']), detection_probability_recommendation=cycle([0])
        ),
        should_propagate_error=should_propagate_error,
        max_request_retries=0,
    )

    browser_navigations = Mock()

    @crawler.pre_navigation_hook
    async def track_browser_navigation(context: AdaptivePlaywrightPreNavCrawlingContext) -> None:
        with suppress(AdaptiveContextError):
            context.page  # noqa:B018 Intentionally "useless expression". Raises outside the browser sub crawler.
            browser_navigations()

    await crawler.run([Request.from_url('https://example.com/start', enqueue_strategy='same-hostname')])

    should_propagate_error.assert_not_called()
    browser_navigations.assert_not_called()
    assert crawler.statistics.state.http_only_request_handler_runs == 1
    assert crawler.statistics.state.browser_request_handler_runs == 0
    assert crawler.statistics.state.requests_succeeded == 0
    assert crawler.statistics.state.requests_failed == 0
    request_manager = await crawler.get_request_manager()
    assert await request_manager.get_handled_count() == 1


async def test_static_missing_route_skips_browser_and_callback() -> None:
    """A missing route in the static run fails the request without `should_propagate_error` or browser fallback."""
    http_client = AsyncMock(spec=IHttpClient, active=True)
    http_client.send_request.return_value = Mock(
        spec=HttpResponse,
        status_code=200,
        headers={},
        url='https://example.com/start',
        read=AsyncMock(return_value=b'<h1>Start</h1>'),
    )

    should_propagate_error = Mock(return_value=False)
    crawler = AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(
        http_client=http_client,
        rendering_type_predictor=_SimpleRenderingTypePredictor(
            rendering_types=cycle(['static']), detection_probability_recommendation=cycle([0])
        ),
        should_propagate_error=should_propagate_error,
    )
    crawler.router.handler('A')(AsyncMock())
    failed_request_handler = AsyncMock()
    crawler.failed_request_handler(failed_request_handler)

    browser_navigations = Mock()

    @crawler.pre_navigation_hook
    async def track_browser_navigation(context: AdaptivePlaywrightPreNavCrawlingContext) -> None:
        with suppress(AdaptiveContextError):
            context.page  # noqa:B018 Intentionally "useless expression". Raises outside the browser sub crawler.
            browser_navigations()

    await crawler.run([Request.from_url('https://example.com/start', label='B')])

    should_propagate_error.assert_not_called()
    browser_navigations.assert_not_called()
    assert crawler.statistics.state.browser_request_handler_runs == 0
    failed_request_handler.assert_awaited_once()
    _, error = failed_request_handler.await_args_list[0].args
    assert isinstance(error, MissingRouteError)
