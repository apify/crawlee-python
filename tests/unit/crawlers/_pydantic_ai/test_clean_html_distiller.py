from __future__ import annotations

import logging

import pytest
from lxml import etree  # ty: ignore[missing-module-member]
from parsel import Selector

from crawlee.crawlers import PydanticAiCleanHtmlDistiller, PydanticAiSkeletonDistiller, get_basic_http_cleaner
from crawlee.crawlers._pydantic_ai._prompts import _CLEAN_HTML_PROMPT_NOTES, _TRUNCATION_MARKER


def test_empty_html_input() -> None:
    distiller = PydanticAiCleanHtmlDistiller()
    assert distiller.distill('') == ''
    assert distiller.distill('   \n\t ') == ''


def test_prompt_notes() -> None:
    assert PydanticAiCleanHtmlDistiller().get_prompt_notes() == _CLEAN_HTML_PROMPT_NOTES
    assert PydanticAiCleanHtmlDistiller(prompt_notes=None).get_prompt_notes() is None
    assert PydanticAiCleanHtmlDistiller(prompt_notes='custom').get_prompt_notes() == 'custom'


def test_keeps_text_and_semantic_attributes() -> None:
    html = '<div class="card" itemprop="product" data-id="7"><a href="/p">Item</a></div>'
    distilled_html = PydanticAiCleanHtmlDistiller().distill(html)

    assert html == distilled_html


def test_drops_non_semantic_attributes() -> None:
    distilled_html = PydanticAiCleanHtmlDistiller().distill(
        '<div style="color:red" onclick="hack()" tabindex="2"><p>Item</p></div>'
    )

    assert distilled_html == '<div><p>Item</p></div>'


def test_drops_scripts_and_styles() -> None:
    distilled_html = PydanticAiCleanHtmlDistiller().distill(
        '<body><script>evil()</script><style>.a{color:red}</style><p>Item</p></body>'
    )

    assert distilled_html == '<div><p>Item</p></div>'


def test_drops_noise_tags() -> None:
    distiller = PydanticAiCleanHtmlDistiller()
    distilled_html = distiller.distill(
        '<div><svg><path/></svg><canvas>x</canvas><audio>x</audio><video>x</video>'
        '<template><p>{{title}}</p></template><p>Item</p></div>'
    )

    assert distilled_html == '<div><p>Item</p></div>'


@pytest.mark.parametrize(
    'html',
    [
        pytest.param('<div><noscript><img src="/a.jpg"></noscript></div>', id='noscript'),
        pytest.param('<div><object><p>Item</p></object></div>', id='object'),
        pytest.param('<div><embed src="/video"></embed></div>', id='embed'),
        pytest.param('<div><iframe src="/video"></iframe></div>', id='iframe'),
        pytest.param('<div><applet><p>Item</p></applet></div>', id='applet'),
        pytest.param('<div><marquee><p>Item</p></marquee></div>', id='marquee'),
    ],
)
def test_keeps_tags_selectors_can_match(html: str) -> None:
    """Tags that selectors can match on the page stay in place, with their content."""
    assert PydanticAiCleanHtmlDistiller().distill(html) == html


def test_keeps_image_inside_picture() -> None:
    """The image of a `<picture>` stays, although the parser nests it inside the `<source>` before it."""
    distilled_html = PydanticAiCleanHtmlDistiller().distill(
        '<picture><source srcset="/a.webp" type="image/webp"><img src="/a.jpg"></picture>'
    )

    assert distilled_html == '<picture><source type="image/webp"><img src="/a.jpg"></source></picture>'


def test_keeps_content_after_image_tag() -> None:
    """An `<image>` keeps its name and the content that the parser nests inside it."""
    distilled_html = PydanticAiCleanHtmlDistiller().distill('<div><image src="/a.jpg"><p>Item</p></div>')

    assert distilled_html == '<div><image src="/a.jpg"><p>Item</p></image></div>'


@pytest.mark.parametrize(
    'link',
    [
        pytest.param('<link itemprop="availability" href="https://schema.org/InStock">', id='microdata'),
        pytest.param('<link property="availability" href="https://schema.org/InStock">', id='rdfa'),
    ],
)
def test_keeps_links_with_structured_data(link: str) -> None:
    """A `<link>` in the page body stays only when it carries structured data."""
    distilled_html = PydanticAiCleanHtmlDistiller().distill(
        f'<div>{link}<link rel="preload" href="/a.js">text<p>Item</p></div>'
    )

    assert distilled_html == f'<div>{link}text<p>Item</p></div>'


@pytest.mark.parametrize(
    'distiller',
    [
        pytest.param(PydanticAiCleanHtmlDistiller(max_json_len=10), id='clean-html'),
        pytest.param(PydanticAiSkeletonDistiller(max_json_len=10), id='skeleton'),
    ],
)
@pytest.mark.parametrize(
    'content',
    [
        pytest.param(f'{"<div>" * 400}{"</div>" * 400}', id='deep-nesting'),
        pytest.param(f'<script type="application/json">{"1" * 10_000_001}</script>', id='huge-text'),
    ],
)
def test_keeps_page_after_huge_content(distiller: PydanticAiCleanHtmlDistiller, content: str) -> None:
    """Content after a deeply nested or very large element isn't lost."""
    distilled_html = distiller.distill(f'<html><body>{content}<p>Item</p></body></html>')

    assert distilled_html.endswith('<p>Item</p></body></html>')


@pytest.mark.parametrize(
    'distiller',
    [
        pytest.param(PydanticAiCleanHtmlDistiller(), id='clean-html'),
        pytest.param(PydanticAiSkeletonDistiller(), id='skeleton'),
    ],
)
@pytest.mark.parametrize(
    'char',
    [
        pytest.param('\x08', id='control-character'),
        pytest.param('\uffff', id='noncharacter'),
        pytest.param('\ud800', id='lone-surrogate'),
    ],
)
def test_replaces_invalid_characters(distiller: PydanticAiCleanHtmlDistiller, char: str) -> None:
    """Characters that lxml refuses to write become spaces in the text and attributes."""
    distilled_html = distiller.distill(f'<p class="a{char}b">c{char}d</p>')

    assert distilled_html == '<p class="a b">c d</p>'


@pytest.mark.parametrize(
    'declaration',
    [
        pytest.param('', id='meta'),
        pytest.param('<?xml version="1.0" encoding="iso-8859-1"?>', id='xml-declaration'),
    ],
)
def test_ignores_declared_encoding(declaration: str) -> None:
    """The encoding that a page names in `<meta>` or in an XML declaration isn't applied to it."""
    distilled_html = PydanticAiCleanHtmlDistiller().distill(
        f'{declaration}<html><head><meta charset="iso-8859-1"></head><body><p>10 \u20ac</p></body></html>'
    )

    assert distilled_html == '<html><head></head><body><p>10 \u20ac</p></body></html>'


@pytest.mark.parametrize(
    'distiller',
    [
        # With `javascript`, the cleaner deletes and rewrites attributes too.
        pytest.param(
            PydanticAiCleanHtmlDistiller(cleaner=get_basic_http_cleaner(javascript=True)),
            id='clean-html',
        ),
        pytest.param(
            PydanticAiSkeletonDistiller(cleaner=get_basic_http_cleaner(javascript=True)),
            id='skeleton',
        ),
    ],
)
@pytest.mark.parametrize(
    'attribute',
    [
        pytest.param('{{attrs}}', id='name'),
        pytest.param('{{prefix}}href="/a"', id='link-attribute'),
        pytest.param('{{prefix}}onclick="a()"', id='event-attribute'),
        pytest.param('{% if a %}', id='statement'),
    ],
)
def test_drops_placeholder_attributes(distiller: PydanticAiCleanHtmlDistiller, attribute: str) -> None:
    """Unrendered placeholders among the attributes are dropped, and the other attributes stay."""
    distilled_html = distiller.distill(f'<p id="a" {attribute} class="b">Item</p>')

    assert distilled_html == '<p id="a" class="b">Item</p>'


@pytest.mark.parametrize(
    'script_type',
    [
        pytest.param('application/ld+json', id='json-ld'),
        pytest.param('application/json', id='json'),
        pytest.param('application/ld+json; charset=utf-8', id='parameter'),
        pytest.param(' Application/JSON ', id='whitespace-and-case'),
    ],
)
def test_saves_json_script(script_type: str) -> None:
    """A script with a JSON type stays as it is, also when the type has a parameter, whitespace or uppercase letters."""
    html = f'<div><script type="{script_type}">{{"name":  "Phone"}}</script></div>'

    assert PydanticAiCleanHtmlDistiller().distill(html) == html


@pytest.mark.parametrize(
    'attribute',
    [
        pytest.param('src="data:image/png;base64,AAAABBBB"', id='src'),
        pytest.param('src="data: image/png;base64,AAAABBBB"', id='malformed-src'),
        pytest.param('data-src="data:image/svg+xml;charset=utf-8,%3Csvg/%3E"', id='lazy-src'),
        pytest.param('data-src=" DATA:,A"', id='no-media-type'),
    ],
)
def test_drops_data_uri_attribute(attribute: str) -> None:
    """Attributes that hold an inline `data:` URI are dropped."""
    distilled_html = PydanticAiCleanHtmlDistiller().distill(f'<img {attribute} alt="logo">')

    assert distilled_html == '<img alt="logo">'


@pytest.mark.parametrize(
    'value',
    [
        pytest.param('Data: 5 GB, calls: 100', id='space-after-colon'),
        pytest.param('Data:5,100 GB', id='no-space-after-colon'),
    ],
)
def test_keeps_text_starting_with_data(value: str) -> None:
    """A text attribute that starts with `Data:` isn't taken for a `data:` URI."""
    html = f'<p title="{value}">Item</p>'

    assert PydanticAiCleanHtmlDistiller().distill(html) == html


def test_limited_class_attribute() -> None:
    distilled_html = PydanticAiCleanHtmlDistiller(max_classes=2).distill('<div class="a b c d e">x</div>')

    assert distilled_html == '<div class="a b">x</div>'


def test_drops_empty_class_attribute() -> None:
    distilled_html = PydanticAiCleanHtmlDistiller().distill('<div class="   ">x</div>')

    assert distilled_html == '<div>x</div>'


@pytest.mark.parametrize(
    ('value', 'expected_value'),
    [
        pytest.param('x' * 50, f'xxxxx{_TRUNCATION_MARKER}', id='text'),
        pytest.param('https://example.com has news', f'https{_TRUNCATION_MARKER}', id='text-with-url'),
    ],
)
def test_truncates_long_attribute_values(value: str, expected_value: str) -> None:
    """Attribute values longer than `max_attr_len` are cut, also when they only start with a URL."""
    distilled_html = PydanticAiCleanHtmlDistiller(max_attr_len=5).distill(f'<p title="{value}">Item</p>')

    assert distilled_html == f'<p title="{expected_value}">Item</p>'


@pytest.mark.parametrize(
    'html',
    [
        pytest.param('<a href="/redirect?to=item">Item</a>', id='href'),
        pytest.param('<img src="images/item.jpg">', id='src'),
        pytest.param('<img data-src="https://example.com/item.jpg">', id='absolute-url'),
        pytest.param('<img data-src="HTTPS://example.com/item.jpg">', id='uppercase-scheme'),
        pytest.param('<img data-src="//example.com/item.jpg">', id='protocol-relative-url'),
        pytest.param('<a href="/search?q=about:item">Item</a>', id='scheme-inside-url'),
    ],
)
def test_keeps_long_urls(html: str) -> None:
    """`href`, `src` and absolute URLs longer than `max_attr_len` are kept in full."""
    assert PydanticAiCleanHtmlDistiller(max_attr_len=5).distill(html) == html


@pytest.mark.parametrize(
    'whitespace',
    [
        pytest.param(' ', id='space'),
        pytest.param('\t', id='tab'),
        pytest.param('\n', id='line-feed'),
        pytest.param('&#13;', id='carriage-return'),
        pytest.param('\n  ', id='several'),
    ],
)
def test_strips_whitespace_around_urls(whitespace: str) -> None:
    """Whitespace around the URL in `href` and `src` is dropped, also when Parsel has escaped it."""
    html = f'<a href="{whitespace}/item{whitespace}"><img src="{whitespace}/a.jpg{whitespace}"></a>'
    parsel_html = Selector(html).css('a').get(default='')

    for page in (html, parsel_html):
        assert PydanticAiCleanHtmlDistiller().distill(page) == '<a href="/item"><img src="/a.jpg"></a>'


@pytest.mark.skipif(
    etree.LIBXML_VERSION < (2, 14),
    reason='libxml2 before 2.14, which lxml ships on Windows, cuts the URL at the reference.',
)
def test_keeps_url_with_control_character() -> None:
    """A URL with a character reference that lxml refuses to write back doesn't break the page."""
    distilled_html = PydanticAiCleanHtmlDistiller().distill('<a href="/a&#8;b">Item</a>')

    assert distilled_html == '<a href="/a%08b">Item</a>'


def test_truncates_json_payload() -> None:
    distilled_html = PydanticAiCleanHtmlDistiller(max_json_len=5).distill(
        '<div><script type="application/json">{"long": "value here"}</script></div>'
    )

    assert distilled_html == f'<div><script type="application/json">{{"lon{_TRUNCATION_MARKER}</script></div>'


def test_keep_head_useful_tags() -> None:
    html = (
        '<html><head>'
        '<title>Page</title>'
        '<meta name="description" content="desc">'
        '<meta property="og:type" content="product">'
        '<meta itemprop="price" content="10">'
        '<meta charset="utf-8">'
        '<link rel="stylesheet" href="/a.css">'
        '<script type="application/ld+json">{"k": 1}</script>'
        '</head><body><p>Body</p></body></html>'
    )
    distilled_html = PydanticAiCleanHtmlDistiller().distill(html)

    assert distilled_html == (
        '<html><head>'
        '<title>Page</title>'
        '<meta name="description" content="desc">'
        '<meta property="og:type" content="product">'
        '<meta itemprop="price" content="10">'
        '<script type="application/ld+json">{"k": 1}</script>'
        '</head><body><p>Body</p></body></html>'
    )


def test_drops_head() -> None:
    distilled_html = PydanticAiCleanHtmlDistiller(keep_head=False).distill(
        '<html><head><title>Page</title><script type="application/ld+json">{"k": 1}</script></head>'
        '<body><p>Body</p></body></html>'
    )

    assert distilled_html == '<html><body><p>Body</p></body></html>'


@pytest.mark.parametrize(
    ('keep_head', 'expected_title'),
    [
        pytest.param(True, '<title>Page</title>', id='head-kept'),
        pytest.param(False, '', id='head-dropped'),
    ],
)
def test_keeps_page_content_in_head(*, keep_head: bool, expected_title: str) -> None:
    """Content that the parser puts into an unclosed `<head>` stays, with everything after it."""
    content = (
        '<main><p>Item</p></main><noscript><img src="/a.jpg"></noscript><link itemprop="url" href="/a">'
        '<meta itemprop="price" content="10"><script type="application/ld+json">{"k": 1}</script>'
    )
    distilled_html = PydanticAiCleanHtmlDistiller(keep_head=keep_head).distill(f'<title>Page</title>{content}')

    assert distilled_html == f'<html><head>{expected_title}{content}</head></html>'


def test_drops_head_noise() -> None:
    """Comments and tags that belong to `<head>` aren't taken for page content, whatever the cleaner leaves there."""
    cleaner = get_basic_http_cleaner(comments=False, kill_tags=[], scripts=False, style=False)
    distilled_html = PydanticAiCleanHtmlDistiller(cleaner=cleaner).distill(
        '<html><head><!-- x --><base href="/"><link itemprop="url" href="/a"><noscript>x</noscript><script>x</script>'
        '<style>x</style><template>x</template><title>Page</title></head><body><p>Body</p></body></html>'
    )

    assert distilled_html == '<html><head><title>Page</title></head><body><p>Body</p></body></html>'


def test_normalizes_whitespace() -> None:
    distilled_html = PydanticAiCleanHtmlDistiller().distill('<p>a    b\n\n\tc</p>')

    assert distilled_html == '<p>a b c</p>'


@pytest.mark.parametrize(
    'distiller',
    [
        pytest.param(PydanticAiCleanHtmlDistiller(cleaner=get_basic_http_cleaner(comments=False)), id='clean-html'),
        pytest.param(PydanticAiSkeletonDistiller(cleaner=get_basic_http_cleaner(comments=False)), id='skeleton'),
    ],
)
def test_normalizes_text_after_comment(distiller: PydanticAiCleanHtmlDistiller) -> None:
    """Whitespace is collapsed after a comment that a custom cleaner keeps, but not inside the comment."""
    distilled_html = distiller.distill('<p><!-- a    b -->c    d</p>')

    assert distilled_html == '<p><!-- a    b -->c d</p>'


def test_keeps_preformatted_whitespace() -> None:
    """Whitespace is kept inside `<pre>` and `<textarea>`, nested tags included, and collapsed after them."""
    preformatted = '<pre>a\n  b<code>c\n\td</code>\n  e</pre>'
    textarea = '<textarea>f\n  g</textarea>'
    distilled_html = PydanticAiCleanHtmlDistiller().distill(f'<div>{preformatted}\n  h{textarea}\n  i</div>')

    assert distilled_html == f'<div>{preformatted} h{textarea} i</div>'


def test_enforces_max_size(caplog: pytest.LogCaptureFixture) -> None:
    html = f'<div>{"<p>x</p>" * 500}</div>'
    with caplog.at_level(logging.WARNING, logger='crawlee.crawlers._pydantic_ai._clean_html_distiller'):
        out = PydanticAiCleanHtmlDistiller(max_size=50).distill(html)

    assert len(out) == 50 + len(_TRUNCATION_MARKER)
    assert out.endswith(_TRUNCATION_MARKER)
    assert any('max_size' in record.message for record in caplog.records)
