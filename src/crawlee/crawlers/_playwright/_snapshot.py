from __future__ import annotations

import asyncio
import re
import secrets
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from datetime import timedelta
    from logging import Logger

    from playwright.async_api import JSHandle, Page

IFRAME_REPLACEMENT_CLASS = 'crawlee-iframe-replacement'
"""The class of the `<div>` element that takes the place of an iframe in a page snapshot."""

# Runs in the browser, in a single call, so the HTML and the collected iframes describe the same state of the page.
# The page is serialized from a copy in an inert document, so nothing on the page changes and nothing in the copy runs
# or loads. In the copy, every collected iframe keeps its tag and gets an attribute with its index. The attribute name
# holds a random token, so it can't clash with the page's own attributes.
_SNAPSHOT_SCRIPT = """
([attribute, expandShadowRoots, collectIframes]) => {
    const iframes = [];

    // Shadow roots are only searched when their content gets into the snapshot.
    function collect(root) {
        for (const element of root.querySelectorAll(expandShadowRoots ? '*' : 'iframe')) {
            if (element.localName === 'iframe') {
                iframes.push(element);
            }
            if (expandShadowRoots && element.shadowRoot) {
                collect(element.shadowRoot);
            }
        }
    }

    if (collectIframes) {
        collect(document);
    }
    iframes.forEach((iframe, index) => iframe.setAttribute(attribute, String(index)));

    const copy = document.implementation.createHTMLDocument('');
    const root = copy.importNode(document.documentElement, true);

    // Appends the content of every open shadow root to the copy of its host.
    function expand(original, clone) {
        for (let index = 0; index < original.children.length; index++) {
            expand(original.children[index], clone.children[index]);
        }
        for (const node of original.shadowRoot?.childNodes ?? []) {
            const imported = clone.appendChild(copy.importNode(node, true));
            if (node.nodeType === Node.ELEMENT_NODE) {
                expand(node, imported);
            }
        }
    }

    try {
        if (expandShadowRoots) {
            expand(document.documentElement, root);
        }
    } finally {
        iframes.forEach((iframe) => iframe.removeAttribute(attribute));
    }

    // The copy has no scripting, so its serializer would escape the raw text of each `<noscript>` element. The text is
    // swapped for a comment and put back after serializing, so `<noscript>` comes out as in `page.content()`.
    const noscripts = [];
    for (const element of root.querySelectorAll('noscript')) {
        if (element.children.length === 0) {
            const text = element.textContent;
            element.replaceChildren(copy.createComment(`${attribute}-noscript-${noscripts.length}`));
            noscripts.push(text);
        }
    }
    const marker = new RegExp(`<!--${attribute}-noscript-([0-9]+)-->`, 'g');
    const html = root.outerHTML.replace(marker, (_, index) => noscripts[Number(index)]);

    // Same doctype handling as `page.content()`.
    const doctype = document.doctype ? new XMLSerializer().serializeToString(document.doctype) : '';
    return { html: doctype + html, iframes };
}
"""

# Runs in the iframe. A document without a `body`, such as an SVG or XML document, gives its root element instead.
_IFRAME_CONTENT_SCRIPT = """
() => document.body ? document.body.innerHTML : (document.documentElement?.outerHTML ?? '')
"""


@dataclass(frozen=True)
class PageSnapshot:
    """The HTML of a rendered page, and the content of its iframes.

    Every iframe whose content was read keeps its tag in `html`, marked with `iframe_attribute` set to its key in
    `iframe_contents`. Use `parse` to get the page with each of these iframes replaced by its content.
    """

    html: str
    iframe_attribute: str
    iframe_contents: dict[str, str]

    def html_with_iframe_contents(self) -> str:
        """Get `html` with the marked iframes replaced by their content, as a string.

        Used for static parsers whose parse results can't be changed. When an iframe sits in a paragraph, an HTML
        parser closes the paragraph at the replacement `<div>`, so `parse` changes the parsed tree instead if it can.
        """
        # The serializer quotes every attribute value with `"`, and a value can hold a `>`.
        attributes = r'(?:[^>"]|"[^"]*")*?'
        pattern = re.compile(
            rf'<iframe\b{attributes}\s{self.iframe_attribute}="(\d+)"{attributes}>.*?</iframe>', re.DOTALL
        )
        return pattern.sub(lambda match: _replacement_html(self.iframe_contents[match.group(1)]), self.html)

    async def parse(self, parse_text: Callable[[str], Awaitable[Any]]) -> Any:
        """Parse the page with `parse_text` and replace the marked iframes with their content.

        For a `BeautifulSoup` or `parsel.Selector` result, the content of each iframe is parsed with `parse_text` as a
        document of its own, the same way as the page, and all of its nodes are moved into the parsed tree in place of
        the iframe. So the elements around each iframe keep their structure, and a stray tag in the content of an
        iframe can't change the rest of the page. Other results are parsed from `html_with_iframe_contents`.
        """
        parsed = await parse_text(self.html)
        if not self.iframe_contents:
            return parsed
        if await _replace_in_beautifulsoup(parsed, self, parse_text) or await _replace_in_parsel(
            parsed, self, parse_text
        ):
            return parsed
        return await parse_text(self.html_with_iframe_contents())


def _replacement_html(contents: str) -> str:
    return f'<div class="{IFRAME_REPLACEMENT_CLASS}">{contents}</div>'


def _document_html(contents: str) -> str:
    # The explicit `<body>` keeps a leading `<script>` or `<style>` in `body`, where a parser would put it in `<head>`.
    return f'<html><body>{contents}</body></html>'


async def _replace_in_beautifulsoup(
    parsed: object, snapshot: PageSnapshot, parse_text: Callable[[str], Awaitable[Any]]
) -> bool:
    try:
        from bs4 import BeautifulSoup, Doctype, Tag  # noqa: PLC0415 # The extra may not be installed.
    except ImportError:
        return False
    if not isinstance(parsed, BeautifulSoup):
        return False

    for iframe in parsed.find_all('iframe', attrs={snapshot.iframe_attribute: True}):
        key = str(iframe[snapshot.iframe_attribute])
        document = await parse_text(_document_html(snapshot.iframe_contents[key]))
        if not isinstance(document, BeautifulSoup):
            del iframe[snapshot.iframe_attribute]
            continue

        # Every node of the document, with `html`, `head` and `body` left out. A stray `</body>` or `</html>` in the
        # content can leave nodes after `body`, or in a second `html` element.
        nodes = []
        for node in list(document.contents):
            if isinstance(node, Doctype):
                continue
            if isinstance(node, Tag) and node.name == 'html':
                for child in list(node.contents):
                    if isinstance(child, Tag) and child.name in ('head', 'body'):
                        nodes.extend(child.contents)
                    else:
                        nodes.append(child)
            else:
                nodes.append(node)

        replacement = parsed.new_tag('div', attrs={'class': IFRAME_REPLACEMENT_CLASS})
        replacement.extend([node.extract() for node in nodes])
        iframe.replace_with(replacement)
    return True


async def _replace_in_parsel(
    parsed: object, snapshot: PageSnapshot, parse_text: Callable[[str], Awaitable[Any]]
) -> bool:
    try:
        from lxml import html as lxml_html  # noqa: PLC0415 # The extra may not be installed.
        from parsel import Selector  # noqa: PLC0415
    except ImportError:
        return False
    if not isinstance(parsed, Selector) or parsed.type != 'html':
        return False

    for iframe in parsed.root.xpath(f'//iframe[@{snapshot.iframe_attribute}]'):
        key = iframe.get(snapshot.iframe_attribute)
        document = await parse_text(_document_html(snapshot.iframe_contents[key]))
        if not isinstance(document, Selector) or document.type != 'html':
            del iframe.attrib[snapshot.iframe_attribute]
            continue

        # Every node of the document, with `html`, `head` and `body` left out. In lxml, the text in an element before
        # its first child is its `text`, and the text after an element is its `tail`, which moves with the element.
        replacement = lxml_html.Element('div', {'class': IFRAME_REPLACEMENT_CLASS})
        root = document.root
        _append_text(replacement, root.text)
        for child in list(root):
            if child.tag in ('head', 'body'):
                _append_text(replacement, child.text)
                for node in list(child):
                    replacement.append(node)
                _append_text(replacement, child.tail)
            else:
                replacement.append(child)

        # The text after the iframe belongs to it in lxml, so it moves to the replacement.
        replacement.tail = iframe.tail
        iframe.getparent().replace(iframe, replacement)
    return True


def _append_text(element: Any, text: str | None) -> None:
    if not text:
        return
    if len(element):
        element[-1].tail = (element[-1].tail or '') + text
    else:
        element.text = (element.text or '') + text


async def take_page_snapshot(
    page: Page,
    *,
    logger: Logger,
    timeout: timedelta,
    ignore_shadow_roots: bool = False,
    ignore_iframes: bool = False,
) -> PageSnapshot:
    """Take a snapshot of the rendered page, including the content of open shadow roots and iframes.

    Unlike `page.content()`, the content of open shadow roots is appended to its host element, and the content of the
    iframes in the page and in its open shadow roots is read, so `PageSnapshot.parse` can put it in place of each
    iframe. Iframes inside an iframe and the shadow roots of an iframe's document stay as they are.

    Args:
        page: The Playwright page.
        logger: Logs a warning for each iframe whose content can't be read. Such an iframe is left as it is.
        timeout: How long to wait for the content of each iframe. The iframes are read at the same time.
        ignore_shadow_roots: Leave out the content of shadow roots.
        ignore_iframes: Leave iframes as they are, without their content.
    """
    attribute = f'data-crawlee-iframe-{secrets.token_hex(8)}'
    collect_iframes = not ignore_iframes and len(page.frames) > 1
    snapshot = await page.evaluate_handle(_SNAPSHOT_SCRIPT, [attribute, not ignore_shadow_roots, collect_iframes])
    try:
        html: str = await (await snapshot.get_property('html')).json_value()
        contents: dict[str, str] = {}
        if collect_iframes:
            iframes = await (await snapshot.get_property('iframes')).get_properties()
            results = await asyncio.gather(
                *(_read_iframe(handle, timeout=timeout, logger=logger) for handle in iframes.values())
            )
            contents = {key: result for key, result in zip(iframes, results, strict=True) if result is not None}
    finally:
        await snapshot.dispose()

    # The iframes that weren't read stay as they were, without the attribute.
    marks = re.compile(rf'\s{attribute}="(\d+)"')
    html = marks.sub(lambda match: match.group(0) if match.group(1) in contents else '', html)
    return PageSnapshot(html=html, iframe_attribute=attribute, iframe_contents=contents)


async def _read_iframe(handle: JSHandle, *, timeout: timedelta, logger: Logger) -> str | None:
    try:
        element = handle.as_element()
        frame = await element.content_frame() if element else None
        if frame is None:
            return None
        contents: str = await asyncio.wait_for(frame.evaluate(_IFRAME_CONTENT_SCRIPT), timeout.total_seconds())
    except Exception as exc:
        logger.warning('Failed to extract iframe content: %r', exc)
        return None
    return contents
