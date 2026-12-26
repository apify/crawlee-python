from crawlee._utils.try_import import install_import_hook as _install_import_hook
from crawlee._utils.try_import import try_import as _try_import

from ._abstract_http import AbstractHttpCrawler, AbstractHttpParser, HttpCrawlerOptions, ParsedHttpCrawlingContext
from ._basic import (
    AddRequestsFunction,
    BasicCrawler,
    BasicCrawlerOptions,
    BasicCrawlingContext,
    ContextPipeline,
    EnqueueLinksFunction,
    ExtendTimeoutFunction,
    ExtractLinksFunction,
    GetKeyValueStoreFunction,
    PushDataFunction,
    SendRequestFunction,
    UseStateFunction,
)
from ._file_download import FileDownloadCrawler, FileDownloadCrawlingContext
from ._http import HttpCrawler, HttpCrawlingContext

_install_import_hook(__name__)

# The following imports use try_import to handle optional dependencies, as they may not always be available.

with _try_import(
    __name__,
    'BeautifulSoupCrawler',
    'BeautifulSoupCrawlingContext',
    'BeautifulSoupParserType',
    extra_name='beautifulsoup',
):
    from ._beautifulsoup import BeautifulSoupCrawler, BeautifulSoupCrawlingContext, BeautifulSoupParserType

with _try_import(__name__, 'ParselCrawler', 'ParselCrawlingContext', extra_name='parsel'):
    from ._parsel import ParselCrawler, ParselCrawlingContext

with _try_import(
    __name__,
    'PlaywrightCrawler',
    'PlaywrightCrawlingContext',
    'PlaywrightPostNavCrawlingContext',
    'PlaywrightPreNavCrawlingContext',
    'BlockRequestsFunction',
    'InfiniteScrollFunction',
    extra_name='playwright',
):
    from ._playwright import (
        BlockRequestsFunction,
        InfiniteScrollFunction,
        PlaywrightCrawler,
        PlaywrightCrawlingContext,
        PlaywrightPostNavCrawlingContext,
        PlaywrightPreNavCrawlingContext,
    )

with _try_import(
    __name__,
    'AdaptivePlaywrightCrawler',
    'AdaptivePlaywrightCrawlingContext',
    'AdaptivePlaywrightPostNavCrawlingContext',
    'AdaptivePlaywrightPreNavCrawlingContext',
    'AdaptivePlaywrightCrawlerStatisticState',
    'AdaptiveResultContext',
    'RenderingType',
    'RenderingTypePrediction',
    'RenderingTypePredictor',
    extra_name='adaptive-crawler',
):
    from ._adaptive_playwright import (
        AdaptivePlaywrightCrawler,
        AdaptivePlaywrightCrawlerStatisticState,
        AdaptivePlaywrightCrawlingContext,
        AdaptivePlaywrightPostNavCrawlingContext,
        AdaptivePlaywrightPreNavCrawlingContext,
        AdaptiveResultContext,
        RenderingType,
        RenderingTypePrediction,
        RenderingTypePredictor,
    )

with _try_import(
    __name__,
    'StagehandCrawler',
    'StagehandCrawlingContext',
    'StagehandPostNavCrawlingContext',
    'StagehandPreNavCrawlingContext',
    extra_name='stagehand',
):
    from ._stagehand import (
        StagehandCrawler,
        StagehandCrawlingContext,
        StagehandPostNavCrawlingContext,
        StagehandPreNavCrawlingContext,
    )

with _try_import(
    __name__,
    'PydanticAiCleanHtmlDistiller',
    'PydanticAiCrawler',
    'PydanticAiCrawlingContext',
    'PydanticAiDirectExtractor',
    'IPydanticAiHtmlDistiller',
    'IPydanticAiHtmlExtractor',
    'PydanticAiSelectorExtractor',
    'PydanticAiSkeletonDistiller',
    'PydanticAiUsageStats',
    'BasePydanticAiHtmlDistiller',
    'BasePydanticAiHtmlExtractor',
    'ExtractFunction',
    'get_basic_http_cleaner',
    extra_name='pydantic-ai',
):
    from ._pydantic_ai import (
        BasePydanticAiHtmlDistiller,
        BasePydanticAiHtmlExtractor,
        ExtractFunction,
        IPydanticAiHtmlDistiller,
        IPydanticAiHtmlExtractor,
        PydanticAiCleanHtmlDistiller,
        PydanticAiCrawler,
        PydanticAiCrawlingContext,
        PydanticAiDirectExtractor,
        PydanticAiSelectorExtractor,
        PydanticAiSkeletonDistiller,
        PydanticAiUsageStats,
        get_basic_http_cleaner,
    )


__all__ = [
    'AbstractHttpCrawler',
    'AbstractHttpParser',
    'AdaptivePlaywrightCrawler',
    'AdaptivePlaywrightCrawlerStatisticState',
    'AdaptivePlaywrightCrawlingContext',
    'AdaptivePlaywrightPostNavCrawlingContext',
    'AdaptivePlaywrightPreNavCrawlingContext',
    'AdaptiveResultContext',
    'AddRequestsFunction',
    'BasePydanticAiHtmlDistiller',
    'BasePydanticAiHtmlExtractor',
    'BasicCrawler',
    'BasicCrawlerOptions',
    'BasicCrawlingContext',
    'BeautifulSoupCrawler',
    'BeautifulSoupCrawlingContext',
    'BeautifulSoupParserType',
    'BlockRequestsFunction',
    'ContextPipeline',
    'EnqueueLinksFunction',
    'ExtendTimeoutFunction',
    'ExtractFunction',
    'ExtractLinksFunction',
    'FileDownloadCrawler',
    'FileDownloadCrawlingContext',
    'GetKeyValueStoreFunction',
    'HttpCrawler',
    'HttpCrawlerOptions',
    'HttpCrawlingContext',
    'IPydanticAiHtmlDistiller',
    'IPydanticAiHtmlExtractor',
    'InfiniteScrollFunction',
    'ParsedHttpCrawlingContext',
    'ParselCrawler',
    'ParselCrawlingContext',
    'PlaywrightCrawler',
    'PlaywrightCrawlingContext',
    'PlaywrightPostNavCrawlingContext',
    'PlaywrightPreNavCrawlingContext',
    'PushDataFunction',
    'PydanticAiCleanHtmlDistiller',
    'PydanticAiCrawler',
    'PydanticAiCrawlingContext',
    'PydanticAiDirectExtractor',
    'PydanticAiSelectorExtractor',
    'PydanticAiSkeletonDistiller',
    'PydanticAiUsageStats',
    'RenderingType',
    'RenderingTypePrediction',
    'RenderingTypePredictor',
    'SendRequestFunction',
    'StagehandCrawler',
    'StagehandCrawlingContext',
    'StagehandPostNavCrawlingContext',
    'StagehandPreNavCrawlingContext',
    'UseStateFunction',
    'get_basic_http_cleaner',
]
