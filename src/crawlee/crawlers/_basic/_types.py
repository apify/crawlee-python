from __future__ import annotations

from typing import NotRequired, TypedDict

from crawlee._utils.docs import docs_group


@docs_group('Crawlers')
class RobotsTxtFileOptions(TypedDict):
    """Options for respecting the robots.txt files of the crawled websites."""

    user_agent: NotRequired[str]
    """The user agent whose allow rules and crawl delay apply. A robots.txt file without rules for it applies those for
    `*`, which are also the default. The option doesn't change the `User-Agent` header the crawler sends."""
