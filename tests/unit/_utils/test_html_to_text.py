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
        pytest.param('<template><div>Skip {{ template }}</div></template><div>Div1</div>', 'Div1', id='skip-template'),
        pytest.param(
            '<ul><template x-for="item in items"><li x-text="item.name">Placeholder</li></template>'
            '<li>Item 1</li></ul>',
            'Item 1',
            id='skip-template-in-list',
        ),
        pytest.param(
            '<div>Div1</div><iframe src="/map">Your browser does not support iframes.</iframe><div>Div2</div>',
            'Div1\nDiv2',
            id='skip-iframe',
        ),
        pytest.param('<div>Div1</div><noembed>Install the plugin</noembed>', 'Div1', id='skip-noembed'),
        pytest.param('<div>Div1</div><noframes><p>This page uses frames.</p></noframes>', 'Div1', id='skip-noframes'),
        pytest.param(
            '<html><frameset><noframes><body>This page uses frames.</body></noframes></frameset></html>',
            '',
            id='skip-noframes-with-body',
        ),
        pytest.param('<b>A  B  C  D  E\n\nF  G</b>', 'A B C D E F G', id='collapse-whitespace'),
        pytest.param('<pre>A  B  C  D  E\n\nF  G</pre>', 'A  B  C  D  E\n\nF  G', id='keep-pre-whitespace'),
        pytest.param('<pre><code>A  B\n  C</code></pre>', 'A  B\n  C', id='keep-pre-code-whitespace'),
        pytest.param('<pre>A  <b>B\n  <i>C  D</i></b></pre>', 'A  B\n  C  D', id='keep-nested-pre-whitespace'),
        pytest.param(
            '<pre><code><span>a</span><br><span>    b</span></code></pre>',
            'a\n    b',
            id='keep-pre-leading-spaces-after-br',
        ),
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
        pytest.param(
            '<table><tr><th>Name</th><th>Phone</th></tr><tr><td>Alice</td><td>555-1234</td></tr></table>',
            'Name\tPhone\t\nAlice\t555-1234',
            id='table-headers',
        ),
        pytest.param(
            '<section>Call 555-1234</section><section>9876 Main St</section>',
            'Call 555-1234\n9876 Main St',
            id='sections',
        ),
        pytest.param(
            '<header>Head</header><nav>Menu</nav><main><article>One</article><article>Two</article></main>'
            '<aside>Side</aside><footer>Foot</footer>',
            'Head\nMenu\nOne\nTwo\nSide\nFoot',
            id='html5-landmarks',
        ),
        pytest.param('A<hr>B', 'A\nB', id='hr'),
        pytest.param('<dl><dt>Term</dt><dd>Definition</dd></dl>', 'Term\nDefinition', id='definition-list'),
        pytest.param(
            '<figure><img src="x.png"><figcaption>Caption</figcaption></figure>After',
            'Caption\nAfter',
            id='figure-and-figcaption',
        ),
        pytest.param('<details><summary>Summary</summary>Details</details>', 'Summary\nDetails', id='details-summary'),
        pytest.param('<span>&aacute; &eacute;</span>', 'á é', id='html-entities'),
    ],
)
def test_html_to_text(source: str, expected_text: str, html_to_text: Callable[[str], str]) -> None:
    assert html_to_text(source) == expected_text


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


def test_html_to_text_converts_only_body_when_present() -> None:
    """When a `<body>` element exists, elements outside it (such as `<head>`) are excluded."""
    html = '<html><head><p>Head text</p></head><body><p>Body text</p></body></html>'

    assert html_to_text_beautifulsoup(BeautifulSoup(html, features='html.parser')) == 'Body text'
    assert html_to_text_parsel(Selector(text=html, type='xml')) == 'Body text'


def test_html_to_text_converts_fragment_without_body() -> None:
    """Documents without a `<body>` element convert from their root elements."""
    html = '<h1>Text outside of body</h1>'

    assert html_to_text_beautifulsoup(BeautifulSoup(html, features='html.parser')) == 'Text outside of body'
    assert html_to_text_parsel(Selector(text=html, type='xml')) == 'Text outside of body'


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
