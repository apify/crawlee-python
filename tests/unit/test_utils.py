from __future__ import annotations

import subprocess
import sys

import pytest

from crawlee import utils
from crawlee._utils import robots, sitemap
from crawlee.utils import NestedSitemap, RobotsTxtFile, Sitemap, SitemapUrl, parse_sitemap


def test_public_names_are_the_objects_used_by_crawlers() -> None:
    """Every public name is the same object as in the private module, so `isinstance` checks work across both."""
    assert utils.RobotsTxtFile is robots.RobotsTxtFile
    for name in set(utils.__all__) - {'RobotsTxtFile'}:
        assert getattr(utils, name) is getattr(sitemap, name)


@pytest.mark.parametrize(
    'module',
    [
        pytest.param('crawlee.utils', id='utils-first'),
        pytest.param('crawlee.crawlers', id='crawlers-first'),
    ],
)
def test_imports_in_a_clean_process(module: str) -> None:
    """The module can be imported before or after the crawlers without a circular import."""
    code = f'import {module}; import crawlee.crawlers; from crawlee.utils import RobotsTxtFile'
    subprocess.run([sys.executable, '-c', code], check=True, timeout=60)  # noqa: S603


async def test_robots_txt_file_from_public_module() -> None:
    """Rules, crawl delay and sitemaps can be read from robots.txt content without a crawler."""
    content = 'User-agent: *\nDisallow: /private\nCrawl-delay: 5\nSitemap: https://example.com/sitemap.xml\n'
    robots_txt = await RobotsTxtFile.from_content('https://example.com/robots.txt', content)

    assert robots_txt.is_allowed('https://example.com/public')
    assert not robots_txt.is_allowed('https://example.com/private')
    assert robots_txt.get_crawl_delay() == 5
    assert robots_txt.get_sitemaps(enqueue_strategy='same-hostname') == ['https://example.com/sitemap.xml']


async def test_sitemap_from_public_module() -> None:
    """Sitemap content can be parsed without a crawler, both to plain URLs and to `SitemapUrl` items."""
    content = (
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        '<url><loc>https://example.com/a</loc><changefreq>daily</changefreq></url>'
        '</urlset>'
    )

    parsed = await Sitemap.from_xml_string(content)
    assert parsed.urls == ['https://example.com/a']

    items = [item async for item in parse_sitemap([{'type': 'raw', 'content': content}])]
    assert len(items) == 1
    assert isinstance(items[0], SitemapUrl)
    assert not isinstance(items[0], NestedSitemap)
    assert items[0].changefreq == 'daily'
