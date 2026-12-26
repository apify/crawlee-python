from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import pytest

from crawlee.crawlers import PydanticAiSkeletonDistiller, get_basic_http_cleaner
from crawlee.crawlers._pydantic_ai._prompts import _SKELETON_PROMPT_NOTES, _TRUNCATION_MARKER

if TYPE_CHECKING:
    from lxml.html import HtmlElement


def test_default_prompt_notes() -> None:
    assert PydanticAiSkeletonDistiller().get_prompt_notes() == _SKELETON_PROMPT_NOTES


def test_truncates_long_text() -> None:
    distilled_html = PydanticAiSkeletonDistiller(max_text_len=5).distill(f'<p>{"a" * 20}</p>')

    assert distilled_html == f'<p>aaaaa{_TRUNCATION_MARKER}</p>'


def test_keeps_short_text() -> None:
    distilled_html = PydanticAiSkeletonDistiller(max_text_len=50).distill('<p>short text</p>')

    assert distilled_html == '<p>short text</p>'


def test_truncates_long_urls() -> None:
    """The cap on attribute values applies to URLs too."""
    distilled_html = PydanticAiSkeletonDistiller(max_attr_len=5).distill('<a href="/redirect?to=item">Item</a>')

    assert distilled_html == f'<a href="/redi{_TRUNCATION_MARKER}">Item</a>'


def test_truncates_json_payload() -> None:
    """A JSON payload is cut to `max_json_len`, not to `max_text_len`."""
    distiller = PydanticAiSkeletonDistiller(max_text_len=5, max_json_len=10)
    distilled_html = distiller.distill('<div><script type="application/json">{"long": "value here"}</script></div>')

    assert distilled_html == f'<div><script type="application/json">{{"long": "{_TRUNCATION_MARKER}</script></div>'


def test_keeps_templates() -> None:
    """Templates stay in the skeleton, since a selector for the page also matches inside them."""
    html = '<div><template><p>{{title}}</p></template><p>Item</p></div>'

    assert PydanticAiSkeletonDistiller().distill(html) == html


def test_uses_custom_cleaner() -> None:
    """A custom cleaner replaces the default one, so templates are removed too."""
    distiller = PydanticAiSkeletonDistiller(cleaner=get_basic_http_cleaner())
    distilled_html = distiller.distill('<div><template><p>{{title}}</p></template><p>Item</p></div>')

    assert distilled_html == '<div><p>Item</p></div>'


def test_collapses_repeated_siblings() -> None:
    items = ''.join(f'<li class="item">item {index}</li>' for index in range(10))
    distilled_html = PydanticAiSkeletonDistiller(keep_siblings=3).distill(f'<ul>{items}</ul>')

    assert distilled_html == (
        '<ul>'
        '<li class="item">item 0</li>'
        '<li class="item">item 1</li>'
        '<li class="item">item 2</li>'
        '<!-- ...7 more siblings with the same tag and classes omitted -->'
        '</ul>'
    )


@pytest.mark.parametrize(
    'item',
    [
        pytest.param('<p class="card card--small">Item</p>', id='class'),
        pytest.param('<x--card>Item</x--card>', id='tag'),
    ],
)
def test_collapses_double_hyphen_names(item: str) -> None:
    """Siblings collapse when their class or tag has `--`, which an HTML comment can't contain."""
    distilled_html = PydanticAiSkeletonDistiller(keep_siblings=1).distill(f'<div>{item * 3}</div>')

    assert distilled_html == f'<div>{item}<!-- ...2 more siblings with the same tag and classes omitted --></div>'


def test_keeps_text_after_collapsed_run() -> None:
    """The text that follows a collapsed run stays after the marker."""
    distilled_html = PydanticAiSkeletonDistiller(keep_siblings=1).distill('<p><b>1</b>,<b>2</b>,<b>3</b> USD</p>')

    assert distilled_html == '<p><b>1</b>,<!-- ...2 more siblings with the same tag and classes omitted --> USD</p>'


@pytest.mark.parametrize(
    'content',
    [
        pytest.param('<h1>Item</h1>', id='tag'),
        pytest.param('<p class="price">Item</p>', id='class'),
        pytest.param('<p itemprop="price">Item</p>', id='itemprop'),
        pytest.param('<p itemtype="https://schema.org/Offer">Item</p>', id='itemtype'),
        pytest.param('<p property="price">Item</p>', id='property'),
        pytest.param('<p role="status">Item</p>', id='role'),
        pytest.param('<p type="price">Item</p>', id='type'),
    ],
)
def test_keeps_sibling_with_new_content(content: str) -> None:
    """A repeated sibling stays when it has an element that the ones before it don't, and only the first time."""
    plain = '<div class="col"><p>Item</p></div>'
    new = f'<div class="col">{content}</div>'
    marker = '<!-- ...2 more siblings with the same tag and classes omitted -->'

    distilled_html = PydanticAiSkeletonDistiller(keep_siblings=1).distill(
        f'<section>{plain * 3}{new}{plain}{new}</section>'
    )

    assert distilled_html == f'<section>{plain}{marker}{new}{marker}</section>'


@pytest.mark.parametrize(
    'attribute',
    [
        pytest.param('id', id='id'),
        pytest.param('name', id='name'),
        pytest.param('class', id='class'),
    ],
)
def test_collapses_items_with_numbered_parts(attribute: str) -> None:
    """The number of an item in an `id`, `name` or `class` inside it doesn't count as new content."""
    items = [f'<li><input {attribute}="quantity-{index}"></li>' for index in range(3)]
    distilled_html = PydanticAiSkeletonDistiller(keep_siblings=1).distill(f'<ul>{"".join(items)}</ul>')

    assert distilled_html == f'<ul>{items[0]}<!-- ...2 more siblings with the same tag and classes omitted --></ul>'


def test_collapses_items_like_any_kept_one() -> None:
    """An item collapses when any of the kept ones has the same elements, whatever the order of their classes."""
    kept_html = '<li><b>1</b></li><li><i class="a b">2</i></li>'
    distiller = PydanticAiSkeletonDistiller(keep_siblings=2)
    distilled_html = distiller.distill(f'<ul>{kept_html}<li><i class="b a">3</i></li></ul>')

    marker = '<!-- ...1 more siblings with the same tag and classes omitted -->'
    assert distilled_html == f'<ul>{kept_html}{marker}</ul>'


def test_collapses_items_with_comments() -> None:
    """A comment that a custom cleaner keeps inside an item doesn't count as new content."""
    distiller = PydanticAiSkeletonDistiller(cleaner=get_basic_http_cleaner(comments=False), keep_siblings=1)
    distilled_html = distiller.distill('<ul><li><b>1</b></li><li><!-- a --><b>2</b></li></ul>')

    marker = '<!-- ...1 more siblings with the same tag and classes omitted -->'
    assert distilled_html == f'<ul><li><b>1</b></li>{marker}</ul>'


def test_does_not_collapse_table_cells() -> None:
    """Each cell of a table row stays, since it's a separate column."""
    html = f'<table><tr>{"<th>Name</th>" * 3}</tr><tr>{"<td>Item</td>" * 3}</tr></table>'

    assert PydanticAiSkeletonDistiller(keep_siblings=1).distill(html) == html


def test_does_not_collapse_siblings_with_different_identity_attrs() -> None:
    # Same tag and class, but different identity attributes, not a repeating template.
    spans = ''.join(f'<span name="field-{index}">v</span>' for index in range(4))
    distilled_html = PydanticAiSkeletonDistiller(keep_siblings=2).distill(f'<div>{spans}</div>')

    assert distilled_html == (
        '<div>'
        '<span name="field-0">v</span>'
        '<span name="field-1">v</span>'
        '<span name="field-2">v</span>'
        '<span name="field-3">v</span>'
        '</div>'
    )


def test_does_not_collapse_siblings_with_different_ids() -> None:
    items = ''.join(f'<li class="item" id="item-{index}">v</li>' for index in range(4))
    distilled_html = PydanticAiSkeletonDistiller(keep_siblings=2).distill(f'<ul>{items}</ul>')

    assert distilled_html == (
        '<ul>'
        '<li class="item" id="item-0">v</li>'
        '<li class="item" id="item-1">v</li>'
        '<li class="item" id="item-2">v</li>'
        '<li class="item" id="item-3">v</li>'
        '</ul>'
    )


def test_does_not_collapse_scripts() -> None:
    scripts = '<script type="application/json">{"a":1}</script>' * 4
    distilled_html = PydanticAiSkeletonDistiller(keep_siblings=2).distill(f'<div>{scripts}</div>')

    assert distilled_html == (
        '<div>'
        '<script type="application/json">{"a":1}</script>'
        '<script type="application/json">{"a":1}</script>'
        '<script type="application/json">{"a":1}</script>'
        '<script type="application/json">{"a":1}</script>'
        '</div>'
    )


def test_does_not_collapse_layout_markers() -> None:
    distilled_html = PydanticAiSkeletonDistiller(keep_siblings=2).distill(f'<div>{"<br>" * 5}</div>')

    assert distilled_html == '<div><br><br><br><br><br></div>'


def test_redistills_for_oversize_without_cutting(caplog: pytest.LogCaptureFixture) -> None:
    text = 'a' * 50
    html = f'<div><p name="a">{text}</p><p name="b">{text}</p><p name="c">{text}</p></div>'

    with caplog.at_level(logging.WARNING, logger='crawlee.crawlers._pydantic_ai._skeleton_distiller'):
        distilled_html = PydanticAiSkeletonDistiller(max_text_len=20, max_size=120).distill(html)

    # The first distillation produces a skeleton of 134 chars, but the limit is 120 chars.
    # The second distillation uses more aggressive text truncation to 15 chars, so the result is 119 chars.
    assert distilled_html == (
        f'<div>'
        f'<p name="a">aaaaaaaaaaaaaaa{_TRUNCATION_MARKER}</p>'
        f'<p name="b">aaaaaaaaaaaaaaa{_TRUNCATION_MARKER}</p>'
        f'<p name="c">aaaaaaaaaaaaaaa{_TRUNCATION_MARKER}</p>'
        f'</div>'
    )
    assert not caplog.records


def test_redistill_keeps_one_sibling() -> None:
    """An oversized page keeps a single example of a repeated run."""
    item = '<p class="card">Item text</p>'
    distilled_html = PydanticAiSkeletonDistiller(keep_siblings=3, max_size=120).distill(f'<div>{item * 4}</div>')

    assert distilled_html == f'<div>{item}<!-- ...3 more siblings with the same tag and classes omitted --></div>'


def test_redistill_keeps_unlike_siblings() -> None:
    """Siblings with new content and table cells stay in an oversized page that fits once its text is cut shorter."""
    long_content = f'<b title="{"a" * 90}">Item</b>'
    kept_html = (
        f'<section><p>Item</p></section><section>{long_content}</section>'
        f'<table><tr><td>Name</td><td>{long_content}</td></tr></table>'
    )
    expected_html = f'<div>{kept_html}<p>{"a" * 25}{_TRUNCATION_MARKER}</p></div>'

    distiller = PydanticAiSkeletonDistiller(max_text_len=50, max_size=len(expected_html))
    distilled_html = distiller.distill(f'<div>{kept_html}<p>{"a" * 50}</p></div>')

    assert distilled_html == expected_html


def test_redistill_collapses_unlike_siblings(caplog: pytest.LogCaptureFixture) -> None:
    """Siblings with new content and table cells are collapsed too when the page doesn't fit otherwise."""
    long_content = f'<b title="{"a" * 90}">Item</b>'
    html = (
        '<div>'
        f'<section><p>Item</p></section><section>{long_content}</section>'
        f'<table><tr><td>Name</td><td>{long_content}</td></tr></table>'
        '</div>'
    )
    marker = '<!-- ...1 more siblings with the same tag and classes omitted -->'
    expected_html = f'<div><section><p>Item</p></section>{marker}<table><tr><td>Name</td>{marker}</tr></table></div>'

    with caplog.at_level(logging.WARNING, logger='crawlee.crawlers._pydantic_ai._skeleton_distiller'):
        distilled_html = PydanticAiSkeletonDistiller(max_size=len(expected_html)).distill(html)

    assert distilled_html == expected_html
    assert not caplog.records


@pytest.mark.parametrize(
    ('html', 'kept_html'),
    [
        pytest.param('<p><b>1</b><b>2</b></p>', '<p><b>1</b><b>2</b>', id='siblings'),
        pytest.param(
            f'<table><tr><td>{"a" * 50}</td><td>2</td></tr></table>',
            f'<table><tr><td>{"a" * 25}{_TRUNCATION_MARKER}</td><td>2</td>',
            id='cells',
        ),
    ],
)
def test_redistill_keeps_small_siblings(html: str, kept_html: str) -> None:
    """Siblings and table cells stay in an oversized page when they take less space than the marker."""
    distilled_html = PydanticAiSkeletonDistiller(max_text_len=50, max_size=len(kept_html)).distill(html)

    assert distilled_html == f'{kept_html}{_TRUNCATION_MARKER}'


def test_redistill_keeps_overrides() -> None:
    """An oversized page gets the overrides of a subclass, each of them once."""

    class CustomDistiller(PydanticAiSkeletonDistiller):
        def distill(self, html: str) -> str:
            return f'Page: {super().distill(html)}'

        def _reduce(self, tree: HtmlElement) -> None:
            super()._reduce(tree)
            for elem in tree.findall('nav'):
                tree.remove(elem)

    html = f'<div><nav>Menu</nav><p>{"a" * 50}</p></div>'
    distilled_html = CustomDistiller(max_text_len=40, max_size=50).distill(html)

    assert distilled_html == f'Page: <div><p>{"a" * 20}{_TRUNCATION_MARKER}</p></div>'


def test_redistill_keeps_own_settings() -> None:
    """Tighter settings for an oversized page don't carry over to the next page."""
    distiller = PydanticAiSkeletonDistiller(max_text_len=40, keep_siblings=2, max_size=80)
    distiller.distill(f'<div><p name="a">{"a" * 50}</p><p name="b">{"b" * 50}</p></div>')

    html = f'<div><p>{"a" * 40}</p><p>b</p></div>'
    assert distiller.distill(html) == html


def test_cutting_for_oversize(caplog: pytest.LogCaptureFixture) -> None:
    text = 'a' * 50
    html = f'<div><p name="a">{text}</p><p name="b">{text}</p><p name="c">{text}</p></div>'

    with caplog.at_level(logging.WARNING, logger='crawlee.crawlers._pydantic_ai._skeleton_distiller'):
        distilled_html = PydanticAiSkeletonDistiller(max_text_len=20, max_size=32).distill(html)

    assert distilled_html == f'<div><p name="a">aaaaaaaaaaaaaaa{_TRUNCATION_MARKER}'
    assert any('max_size' in record.message for record in caplog.records)
