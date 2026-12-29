from __future__ import annotations

import sys
from typing import TYPE_CHECKING, Any

import pytest
from bs4 import BeautifulSoup
from parsel import Selector

from crawlee.utils import extract_microdata

if TYPE_CHECKING:
    from collections.abc import Callable


@pytest.fixture(
    params=[
        pytest.param(str, id='raw-html'),
        pytest.param(lambda html: Selector(text=html), id='parsel'),
        pytest.param(lambda html: BeautifulSoup(html, 'lxml'), id='beautifulsoup-lxml'),
        pytest.param(lambda html: BeautifulSoup(html, 'html.parser'), id='beautifulsoup-html-parser'),
        pytest.param(lambda html: BeautifulSoup(html, 'html5lib'), id='beautifulsoup-html5lib'),
    ]
)
def load(request: pytest.FixtureRequest) -> Callable[[str], Any]:
    """Convert raw HTML to one of the supported sources."""
    return request.param


@pytest.mark.parametrize(
    ('html', 'expected'),
    [
        pytest.param('', [], id='empty-document'),
        pytest.param('<p>Nothing to see here</p>', [], id='no-microdata'),
        pytest.param(
            """
            <div itemscope itemtype="https://schema.org/Product https://schema.org/Thing" itemid=" urn:isbn:1 ">
                <span itemprop="favorite-color favorite-fruit">orange</span>
            </div>""",
            [
                {
                    'type': ['https://schema.org/Product', 'https://schema.org/Thing'],
                    'id': 'urn:isbn:1',
                    'properties': {'favorite-color': 'orange', 'favorite-fruit': 'orange'},
                }
            ],
            id='multiple-types-and-names',
        ),
        pytest.param(
            """
            <div itemscope>
                <meta itemprop="sku" content="LAMP-1">
                <img itemprop="image" src="/lamp.jpg" alt="A lamp">
                <a itemprop="url" href="/products/lamp">View the lamp</a>
                <time itemprop="releaseDate" datetime="2026-08-29">Yesterday</time>
                <time itemprop="year">2026</time>
                <data itemprop="price" value="19.99">$19.99</data>
                <meter itemprop="rating" value="4.5">Great</meter>
                <object itemprop="model" data="/lamp.glb">A 3D model</object>
                <p itemprop="description">  Collapses <!-- a comment -->  <b>any</b>
                    inner whitespace  </p>
                <a itemprop="permalink">Not a link</a>
            </div>""",
            [
                {
                    'properties': {
                        'sku': 'LAMP-1',
                        'image': '/lamp.jpg',
                        'url': '/products/lamp',
                        'releaseDate': '2026-08-29',
                        'year': '2026',
                        'price': '19.99',
                        'rating': '4.5',
                        'model': '/lamp.glb',
                        'description': 'Collapses any inner whitespace',
                        'permalink': '',
                    }
                }
            ],
            id='value-by-element-type',
        ),
        pytest.param(
            """
            <div itemscope>
                <span itemprop="tag">first</span>
                <span itemprop="tag">second</span>
                <span itemprop="tag">third</span>
            </div>""",
            [{'properties': {'tag': ['first', 'second', 'third']}}],
            id='repeated-property',
        ),
        pytest.param(
            """
            <div itemscope itemtype="https://schema.org/Product">
                <span itemprop="name">Coffee</span>
                <div itemprop="offers" itemscope itemtype="https://schema.org/Offer">
                    <meta itemprop="priceCurrency" content="USD">
                    <span itemprop="price">12</span>
                </div>
            </div>""",
            [
                {
                    'type': ['https://schema.org/Product'],
                    'properties': {
                        'name': 'Coffee',
                        'offers': {
                            'type': ['https://schema.org/Offer'],
                            'properties': {'priceCurrency': 'USD', 'price': '12'},
                        },
                    },
                }
            ],
            id='nested-item',
        ),
        pytest.param(
            """
            <div itemscope itemtype="https://schema.org/Article">
                <span itemprop="headline">Outer</span>
                <div itemscope itemtype="https://schema.org/Comment">
                    <span itemprop="text">Inner</span>
                </div>
            </div>""",
            [
                {'type': ['https://schema.org/Article'], 'properties': {'headline': 'Outer'}},
                {'type': ['https://schema.org/Comment'], 'properties': {'text': 'Inner'}},
            ],
            id='nested-item-without-itemprop',
        ),
        pytest.param(
            """
            <div itemscope itemref="external-name missing external-contact">
                <span itemprop="jobTitle">Engineer</span>
            </div>
            <p id="external-name" itemprop="name">Ada Lovelace</p>
            <p id="external-name" itemprop="name">Duplicate ID</p>
            <div id="external-contact">
                <a itemprop="url" href="https://example.com/ada">Profile</a>
            </div>""",
            [
                {
                    'properties': {
                        'jobTitle': 'Engineer',
                        'name': 'Ada Lovelace',
                        'url': 'https://example.com/ada',
                    }
                }
            ],
            id='itemref',
        ),
        pytest.param(
            """
            <div itemscope itemref="product-name product-details product-price">
                <span id="product-name" itemprop="name">Lamp</span>
            </div>
            <div id="product-details">
                <span itemprop="color">Red</span>
                <span id="product-price" itemprop="price">25</span>
            </div>""",
            [{'properties': {'name': 'Lamp', 'color': 'Red', 'price': '25'}}],
            id='itemref-to-already-reached-element',
        ),
        pytest.param(
            """
            <img id="hero" itemprop="image" src="hero.jpg">
            <div itemscope itemref="specs hero">
                <img itemprop="image" src="side.jpg">
            </div>
            <ul id="specs">
                <li itemprop="color">Red</li>
                <li itemprop="color">Blue</li>
            </ul>
            <p id="late" itemprop="color">Green</p>
            <div itemscope itemref="late specs"></div>""",
            [
                {'properties': {'image': ['hero.jpg', 'side.jpg'], 'color': ['Red', 'Blue']}},
                {'properties': {'color': ['Red', 'Blue', 'Green']}},
            ],
            id='itemref-in-document-order',
        ),
        pytest.param(
            """
            <div itemscope itemref="loop-a">
                <span itemprop="name">root</span>
            </div>
            <div id="loop-a" itemscope itemprop="self" itemref="loop-b">
                <span itemprop="name">a</span>
            </div>
            <div id="loop-b" itemscope itemprop="self" itemref="loop-a">
                <span itemprop="name">b</span>
            </div>""",
            [
                {
                    'properties': {
                        'name': 'root',
                        'self': {
                            'properties': {
                                'name': 'a',
                                'self': {'properties': {'name': 'b', 'self': {'properties': {}}}},
                            }
                        },
                    }
                }
            ],
            id='itemref-cycle',
        ),
        pytest.param(
            """
            <div itemscope itemref="offer-price">
                <template x-for="product in products">
                    <div itemprop="itemListElement" itemscope><span itemprop="name"></span></div>
                </template>
                <div itemprop="itemListElement" itemscope><span itemprop="name">Rendered</span></div>
            </div>
            <template>
                <div itemscope><span id="offer-price" itemprop="price">{{ price }}</span></div>
            </template>""",
            [{'properties': {'itemListElement': {'properties': {'name': 'Rendered'}}}}],
            id='template-content',
        ),
    ],
)
def test_extract_microdata(load: Callable[[str], Any], html: str, expected: list[dict[str, Any]]) -> None:
    """Items are extracted the same way from every supported source."""
    assert extract_microdata(load(html)) == expected


@pytest.mark.parametrize(
    'select',
    [
        pytest.param(lambda html: Selector(text=html).css('#second')[0], id='parsel'),
        pytest.param(lambda html: BeautifulSoup(html, 'lxml').select_one('#second'), id='beautifulsoup'),
    ],
)
def test_extracts_only_from_selected_element(select: Callable[[str], Any]) -> None:
    """A selected element limits the extraction to itself and its descendants."""
    html = """
        <div itemscope><b itemprop="name">First</b></div>
        <div itemscope id="second"><b itemprop="name">Second</b></div>
        <div itemscope><b itemprop="name">Third</b></div>"""

    assert extract_microdata(select(html)) == [{'properties': {'name': 'Second'}}]


def test_deeply_nested_document() -> None:
    """Elements nested deeper than the recursion limit are handled."""
    depth = sys.getrecursionlimit() * 2
    html = f'<div itemscope><div itemprop="name">{"<i>" * depth}Deep{"</i>" * depth}</div></div>'

    assert extract_microdata(Selector(text=html)) == [{'properties': {'name': 'Deep'}}]


@pytest.mark.parametrize(
    'source',
    [
        pytest.param(None, id='none'),
        pytest.param(b'<p></p>', id='bytes'),
        pytest.param(Selector(text='<p>Text</p>').xpath('//p/text()')[0], id='text-selector'),
        pytest.param(Selector(text='{"a": 1}', type='json'), id='json-selector'),
    ],
)
def test_unsupported_source(source: Any) -> None:
    """A source that is not an HTML document or element is rejected."""
    with pytest.raises(TypeError):
        extract_microdata(source)


@pytest.mark.parametrize(
    'missing',
    [
        pytest.param('parsel', id='without-parsel'),
        pytest.param('bs4', id='without-beautifulsoup'),
    ],
)
def test_raw_html_needs_only_one_parser(monkeypatch: pytest.MonkeyPatch, missing: str) -> None:
    """Raw HTML is parsed with whichever of the optional parsers is installed."""
    monkeypatch.setitem(sys.modules, missing, None)

    html = '<div itemscope><b itemprop="name">Lamp</b></div>'
    assert extract_microdata(html) == [{'properties': {'name': 'Lamp'}}]


def test_raw_html_without_parser(monkeypatch: pytest.MonkeyPatch) -> None:
    """The error names the extras to install when there is no parser for raw HTML."""
    monkeypatch.setitem(sys.modules, 'parsel', None)
    monkeypatch.setitem(sys.modules, 'bs4', None)

    with pytest.raises(ImportError, match='beautifulsoup'):
        extract_microdata('<p></p>')
