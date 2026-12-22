from __future__ import annotations

import time
from typing import TYPE_CHECKING

import pytest
from bs4 import BeautifulSoup
from parsel import Selector

from crawlee.crawlers._beautifulsoup._utils import html_to_text as html_to_text_beautifulsoup
from crawlee.crawlers._parsel._utils import html_to_text as html_to_text_parsel

if TYPE_CHECKING:
    from collections.abc import Callable

_EXPECTED_TEXT = (
    "Let's start with a simple text. \n"
    "The ships hung in the sky, much the way that bricks don't. \n"
    "These aren't the Droids you're looking for\n"
    "I'm sorry, Dave. I'm afraid I can't do that.\n"
    "I'm sorry, Dave. I'm afraid I can't do that.\n"
    'A1\tA2\tA3\t\n'
    'B1\tB2\tB3\tB 4\t\n'
    'This is some text with inline elements and HTML entities (>bla<) \n'
    'Test\n'
    'a\n'
    'few\n'
    'line\n'
    'breaks\n'
    'Spaces in an inline text should be completely ignored. \n'
    'But,\n'
    '    a pre-formatted\n'
    '                block  should  be  kept\n'
    '                                       pre-formatted.\n'
    'The Greatest Science Fiction Quotes Of All Time \n'
    "Don't know, I don't know such stuff. I just do eyes, ju-, ju-, just eyes... just genetic design, just eyes. You "
    'Nexus, huh? I design your eyes.'
)

_EXAMPLE_HTML = """
<html>
<head>
    <title>Title SHOULD NOT be converted</title>

    <!-- Comments SHOULD NOT be converted -->
</head>
<body with='some attributes'>
Let's start with a        simple text.
<p>
    The ships hung in the sky, much the <a class="click" href="https://example.com/a/b/first">way that</a> bricks don't.
</p>
<ul>
    <li>These aren't the Droids you're looking for</li>
    <li some="attribute"><a href="https://example.com/a/second">I'm sorry, Dave. I'm afraid I can't do that.</a></li>
    <li><a class="click" href="https://example.com/a/b/third">I'm sorry, Dave. I'm afraid I can't do that.</a></li>
</ul>

<img src="something" alt="This should be ignored" />

<!-- Comments SHOULD NOT be converted -->

<table>
    <tr class="something">
        <td>A1</td>
        <td attributes="are ignored">A2</td>
        <td>A3</td>
    </tr>
    <tr class="something">
        <td>B1</td>
        <td attributes="are ignored" even="second attribute">B2</td>
        <td>B3</td>
        <td>B     4</td>
    </tr>
</table>

<p>
    This is <b>some<i> text <b>with</b></i></b> inline <span>elements</span> and HTML&nbsp;entities (&gt;bla&lt;)
</p>

<div>
    Test<br>
    a<br />
    few<br>
    line<br>
    breaks<br>
</div>




    Spaces


    in


    an inline text                                should be


    completely ignored.



<pre>
But,
    a pre-formatted
                block  should  be  kept
                                       pre-formatted.
</pre>

<svg>
    These special elements SHOULD NOT BE CONVERTED.
</svg>

<script>
    // These special elements should be completely skipped.
    skipThis();
</script>

<style>
    /* These special elements should be completely skipped. */
    .skip_this {}
</style>

<canvas>
    This should be skipped too.
</canvas>

<a class="click" href="https://another.com/a/fifth">The Greatest Science Fiction Quotes Of All Time</a>
<p>
    Don't know, I don't know such stuff. I just do eyes, ju-, ju-, just eyes... just genetic design,
    just eyes. You Nexus, huh? I design your <a class="click" href="http://cool.com/">eyes</a>.
</p>
</body>
</html>
"""


@pytest.mark.parametrize(
    'html_to_text',
    [pytest.param(html_to_text_parsel, id='parsel'), pytest.param(html_to_text_beautifulsoup, id='beautifulsoup')],
)
@pytest.mark.parametrize(
    ('source', 'expected_text'),
    [
        pytest.param(_EXAMPLE_HTML, _EXPECTED_TEXT, id='complex-html'),
        pytest.param('   Plain    text     node    ', 'Plain text node', id='plain-text'),
        pytest.param('   \nPlain    text     node  \n  ', 'Plain text node', id='plain-text-with-newlines'),
        pytest.param('<h1>Header 1</h1> <h2>Header 2</h2>', 'Header 1\nHeader 2', id='headers'),
        pytest.param('<h1>Header 1</h1> <h2>Header 2</h2><br>', 'Header 1\nHeader 2', id='headers-one-br'),
        pytest.param('<h1>Header 1</h1> <h2>Header 2</h2><br><br>', 'Header 1\nHeader 2', id='headers-two-br'),
        pytest.param('<h1>Header 1</h1> <h2>Header 2</h2><br><br><br>', 'Header 1\nHeader 2', id='headers-three-br'),
        pytest.param(
            '<h1>Header 1</h1><br><h2>Header 2</h2><br><br><br>', 'Header 1\n\nHeader 2', id='br-between-headers'
        ),
        pytest.param(
            '<h1>Header 1</h1> <br> <h2>Header 2</h2><br><br><br>',
            'Header 1\n\nHeader 2',
            id='br-with-spaces-between-headers',
        ),
        pytest.param(
            '<h1>Header 1</h1>  \n <br>\n<h2>Header 2</h2><br><br><br>',
            'Header 1\n\nHeader 2',
            id='br-with-newlines-between-headers',
        ),
        pytest.param(
            '<h1>Header 1</h1>  \n <br>\n<br><h2>Header 2</h2><br><br><br>',
            'Header 1\n\n\nHeader 2',
            id='two-br-between-headers',
        ),
        pytest.param(
            '<h1>Header 1</h1>  \n <br>\n<br><br><h2>Header 2</h2><br><br><br>',
            'Header 1\n\n\n\nHeader 2',
            id='three-br-between-headers',
        ),
        pytest.param('<div><div>Div</div><p>Paragraph</p></div>', 'Div\nParagraph', id='nested-div-and-paragraph'),
        pytest.param('<div>Div1</div><!-- Some comments --><div>Div2</div>', 'Div1\nDiv2', id='skip-comments'),
        pytest.param('<div>Div1</div><style>Skip styles</style>', 'Div1', id='skip-style'),
        pytest.param('<script>Skip_scripts();</script><div>Div1</div>', 'Div1', id='skip-script'),
        pytest.param('<SCRIPT>Skip_scripts();</SCRIPT><div>Div1</div>', 'Div1', id='skip-uppercase-script'),
        pytest.param('<svg>Skip svg</svg><div>Div1</div>', 'Div1', id='skip-svg'),
        pytest.param('<canvas>Skip canvas</canvas><div>Div1</div>', 'Div1', id='skip-canvas'),
        pytest.param('<b>A  B  C  D  E\n\nF  G</b>', 'A B C D E F G', id='collapse-whitespace'),
        pytest.param('<pre>A  B  C  D  E\n\nF  G</pre>', 'A  B  C  D  E\n\nF  G', id='keep-pre-whitespace'),
        pytest.param(
            '<h1>Heading 1</h1><div><div><div><div>Deep  Div</div></div></div></div><h2>Heading       2</h2>',
            'Heading 1\nDeep Div\nHeading 2',
            id='deeply-nested-div',
        ),
        pytest.param(
            '<a>this_word</a>_should_<b></b>be_<span>one</span>', 'this_word_should_be_one', id='inline-elements-joined'
        ),
        pytest.param(
            '<span attributes="should" be="ignored">some <span>text</span></span>', 'some text', id='ignore-attributes'
        ),
        pytest.param(
            (
                """<table>
    <tr>
        <td>Cell    A1</td><td>Cell A2</td>
        <td>    Cell A3    </td>
    </tr>
    <tr>
        <td>Cell    B1</td><td>Cell B2</td>
    </tr>
</table>"""
            ),
            'Cell A1\tCell A2\tCell A3 \t\nCell B1\tCell B2',
            id='table',
        ),
        pytest.param('<span>&aacute; &eacute;</span>', 'á é', id='html-entities'),
        pytest.param(
            '<table><tr><th>A</th><th>B</th></tr><tr><td>1</td><td>2</td></tr></table>',
            'A\tB\t\n1\t2',
            id='table-header-cells',
        ),
        pytest.param(
            '<article>One</article><section>Two</section><header>Three</header><footer>Four</footer>',
            'One\nTwo\nThree\nFour',
            id='html5-block-elements',
        ),
        pytest.param('<dl><dt>Term</dt><dd>Definition</dd></dl>', 'Term\nDefinition', id='definition-list'),
        pytest.param('Above<hr>Below', 'Above\nBelow', id='horizontal-rule'),
        pytest.param(
            '<pre><code>def f():\n    return  1</code></pre>', 'def f():\n    return  1', id='keep-pre-code-whitespace'
        ),
        pytest.param('<p>Above</p><pre>\n\nfirst</pre>', 'Above\n\nfirst', id='pre-leading-newline'),
        pytest.param('a<pre> x</pre>', 'a\n x', id='pre-leading-space'),
        pytest.param('<p>x</p><pre><b>a</b>\nb</pre>', 'x\na\nb', id='pre-newline-after-element'),
        pytest.param(
            '<div>Before</div><template>Template</template><div>After</div>', 'Before\nAfter', id='skip-template'
        ),
        pytest.param('<div>Before</div><iframe>Fallback</iframe><div>After</div>', 'Before\nAfter', id='skip-iframe'),
        pytest.param(
            '<div>Before</div><noembed>No embed</noembed><div>After</div>', 'Before\nAfter', id='skip-noembed'
        ),
        pytest.param(
            '<div>Before</div><noframes>No frames</noframes><div>After</div>', 'Before\nAfter', id='skip-noframes'
        ),
        pytest.param('<html><body><p>a</p></body></html>\n<div>footer</div>', 'a', id='body-only'),
        pytest.param('<body><p>a</p><body><p>b</p></body></body>', 'a\nb', id='nested-bodies'),
    ],
)
def test_html_to_text(source: str, expected_text: str, html_to_text: Callable[[str], str]) -> None:
    assert html_to_text(source) == expected_text


@pytest.mark.parametrize(
    'html_to_text',
    [pytest.param(html_to_text_parsel, id='parsel'), pytest.param(html_to_text_beautifulsoup, id='beautifulsoup')],
)
@pytest.mark.parametrize(
    'tag',
    [
        pytest.param('article', id='article'),
        pytest.param('aside', id='aside'),
        pytest.param('caption', id='caption'),
        pytest.param('dd', id='dd'),
        pytest.param('details', id='details'),
        pytest.param('dialog', id='dialog'),
        pytest.param('dt', id='dt'),
        pytest.param('figcaption', id='figcaption'),
        pytest.param('figure', id='figure'),
        pytest.param('footer', id='footer'),
        pytest.param('header', id='header'),
        pytest.param('hgroup', id='hgroup'),
        pytest.param('legend', id='legend'),
        pytest.param('main', id='main'),
        pytest.param('menu', id='menu'),
        pytest.param('nav', id='nav'),
        pytest.param('section', id='section'),
        pytest.param('summary', id='summary'),
    ],
)
def test_html_to_text_block_tag(tag: str, html_to_text: Callable[[str], str]) -> None:
    """A block element between inline texts starts and ends with a new line."""
    assert html_to_text(f'a<{tag}>b</{tag}>c') == 'a\nb\nc'


@pytest.mark.parametrize(
    'html_to_text',
    [pytest.param(html_to_text_parsel, id='parsel'), pytest.param(html_to_text_beautifulsoup, id='beautifulsoup')],
)
def test_html_to_text_raises_on_wrong_input_type(html_to_text: Callable[[str], str]) -> None:
    with pytest.raises(TypeError):
        # Intentional wrong type test.
        html_to_text(1)  # ty: ignore[invalid-argument-type]


def test_html_to_text_parsel() -> None:
    assert html_to_text_parsel(Selector(_EXAMPLE_HTML)) == _EXPECTED_TEXT


def test_html_to_text_beautifulsoup() -> None:
    assert html_to_text_beautifulsoup(BeautifulSoup(_EXAMPLE_HTML, features='lxml')) == _EXPECTED_TEXT


@pytest.mark.parametrize(
    'html_to_text',
    [
        pytest.param(html_to_text_parsel, id='parsel'),
        pytest.param(html_to_text_beautifulsoup, id='beautifulsoup'),
    ],
)
def test_html_to_text_is_linear_in_node_count(html_to_text: Callable[[str], str]) -> None:
    """Converting four times as many sibling nodes takes about four times as long, not sixteen times."""

    def convert(repeats: int) -> float:
        source = '<html><body><div>' + '<i> a</i>' * repeats + '</div></body></html>'
        # CPU time of this process, so time spent descheduled by other xdist workers is not counted.
        started = time.process_time()
        text = html_to_text(source)
        elapsed = time.process_time() - started
        assert text == ' '.join(['a'] * repeats)
        return elapsed

    # Warm up the parser so one-off setup costs do not skew the small run.
    convert(1000)
    # Best of three per size, interleaved so that both sizes run under the same machine load.
    small_runs = list[float]()
    large_runs = list[float]()
    for _ in range(3):
        small_runs.append(convert(20_000))
        large_runs.append(convert(80_000))

    assert min(large_runs) / min(small_runs) < 10


@pytest.mark.parametrize('features', [pytest.param('lxml', id='lxml'), pytest.param('html5lib', id='html5lib')])
def test_html_to_text_beautifulsoup_pre_newline(features: str) -> None:
    """Only the newline right after `<pre>` is dropped, whether or not the parser drops it itself."""
    soup = BeautifulSoup('<p>x</p><pre>\n\nsecond</pre>', features=features)

    assert html_to_text_beautifulsoup(soup) == 'x\n\nsecond'


def test_html_to_text_parsel_multiple_bodies() -> None:
    """Every `<body>` of a document with more of them is converted."""
    source = '<html><body><p>a</p></body></html><html><body><p>b</p></body></html>'

    assert html_to_text_parsel(source) == 'a\nb'


def test_html_to_text_beautifulsoup_multiple_bodies() -> None:
    """Every `<body>` is converted. `html.parser` keeps all of them, lxml can drop the content after `</html>`."""
    source = '<html><body><p>a</p></body></html><html><body><p>b</p></body></html>'
    soup = BeautifulSoup(source, features='html.parser')

    assert html_to_text_beautifulsoup(soup) == 'a\nb'


def test_html_to_text_beautifulsoup_body_inside_head() -> None:
    """With `html.parser`, only the `<body>` is converted even when it ends up inside an unclosed `<head>`."""
    soup = BeautifulSoup('<html><head>stray<body><p>Hello</p></body></html>', features='html.parser')

    assert html_to_text_beautifulsoup(soup) == 'Hello'
