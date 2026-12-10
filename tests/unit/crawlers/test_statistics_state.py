from __future__ import annotations

from typing import assert_type

from parsel import Selector
from pydantic_ai.models.test import TestModel

from crawlee.crawlers import (
    AbstractHttpCrawler,
    AdaptivePlaywrightCrawler,
    AdaptivePlaywrightCrawlerStatisticState,
    BeautifulSoupCrawler,
    FileDownloadCrawler,
    HttpCrawler,
    ParsedHttpCrawlingContext,
    ParselCrawler,
    PlaywrightCrawler,
    PlaywrightCrawlingContext,
    PlaywrightPostNavCrawlingContext,
    PlaywrightPreNavCrawlingContext,
    PydanticAiCrawler,
    StagehandCrawler,
)
from crawlee.crawlers._parsel._parsel_parser import ParselParser
from crawlee.statistics import Statistics, StatisticsState


class _CustomState(StatisticsState):
    pass


class _CustomAdaptiveState(AdaptivePlaywrightCrawlerStatisticState):
    pass


def test_stats_typed_by_custom_state() -> None:
    """Every crawler subclass accepts statistics with a custom state model and types its `statistics` by that model."""
    statistics = Statistics(state_model=_CustomState)
    adaptive_statistics = Statistics(state_model=_CustomAdaptiveState)

    # Only `ty check` verifies these types, pytest just runs the constructors.
    assert_type(BeautifulSoupCrawler(statistics=statistics).statistics, Statistics[_CustomState])
    assert_type(ParselCrawler(statistics=statistics).statistics, Statistics[_CustomState])
    assert_type(HttpCrawler(statistics=statistics).statistics, Statistics[_CustomState])
    assert_type(FileDownloadCrawler(statistics=statistics).statistics, Statistics[_CustomState])
    assert_type(PydanticAiCrawler(model=TestModel(), statistics=statistics).statistics, Statistics[_CustomState])
    assert_type(PlaywrightCrawler(statistics=statistics).statistics, Statistics[_CustomState])
    assert_type(StagehandCrawler(statistics=statistics).statistics, Statistics[_CustomState])
    assert_type(
        AdaptivePlaywrightCrawler(static_parser=ParselParser(), statistics=adaptive_statistics).statistics,
        Statistics[_CustomAdaptiveState],
    )
    assert_type(
        AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(statistics=adaptive_statistics).statistics,
        Statistics[_CustomAdaptiveState],
    )
    assert_type(
        AdaptivePlaywrightCrawler.with_parsel_static_parser(statistics=adaptive_statistics).statistics,
        Statistics[_CustomAdaptiveState],
    )


def test_stats_typed_by_default_state() -> None:
    """Every crawler subclass created without statistics types its `statistics` by its default state model."""
    assert_type(BeautifulSoupCrawler().statistics, Statistics[StatisticsState])
    assert_type(ParselCrawler().statistics, Statistics[StatisticsState])
    assert_type(HttpCrawler().statistics, Statistics[StatisticsState])
    assert_type(FileDownloadCrawler().statistics, Statistics[StatisticsState])
    assert_type(PydanticAiCrawler(model=TestModel()).statistics, Statistics[StatisticsState])
    assert_type(PlaywrightCrawler().statistics, Statistics[StatisticsState])
    assert_type(StagehandCrawler().statistics, Statistics[StatisticsState])
    assert_type(
        AdaptivePlaywrightCrawler(static_parser=ParselParser()).statistics,
        Statistics[AdaptivePlaywrightCrawlerStatisticState],
    )
    assert_type(
        AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser().statistics,
        Statistics[AdaptivePlaywrightCrawlerStatisticState],
    )
    assert_type(
        AdaptivePlaywrightCrawler.with_parsel_static_parser().statistics,
        Statistics[AdaptivePlaywrightCrawlerStatisticState],
    )


def test_subclass_with_old_type_args() -> None:
    """Subclasses that leave out the statistics state type argument can be defined."""

    class _HttpCrawler(AbstractHttpCrawler[ParsedHttpCrawlingContext[bytes], bytes, bytes]):
        pass

    class _PlaywrightCrawler(
        PlaywrightCrawler[PlaywrightPreNavCrawlingContext, PlaywrightPostNavCrawlingContext, PlaywrightCrawlingContext]
    ):
        pass

    class _AdaptiveCrawler(AdaptivePlaywrightCrawler[ParsedHttpCrawlingContext[Selector], Selector, Selector]):
        pass
