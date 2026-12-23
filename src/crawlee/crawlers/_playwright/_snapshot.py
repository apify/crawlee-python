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
# The iframe's document runs scripts, so the content of its `<noscript>` elements is raw text, which a static parser
# reads as markup. That text can hold stray tags, such as `</div>` or `</body>`, that would break the element the
# content is put into. So each such `<noscript>` is parsed in a copy without scripting, which gives its content as
# elements and drops the stray tags, the same way a browser without scripting reads it.
_IFRAME_CONTENT_SCRIPT = """
() => {
    if (!document.body) {
        return document.documentElement?.outerHTML ?? '';
    }
    const raw = (element) => element.children.length === 0 && element.textContent !== '';
    if (![...document.body.querySelectorAll('noscript')].some(raw)) {
        return document.body.innerHTML;
    }
    const copy = document.implementation.createHTMLDocument('');
    const body = copy.importNode(document.body, true);
    for (const element of body.querySelectorAll('noscript')) {
        if (raw(element)) {
            element.innerHTML = element.textContent;
        }
    }
    return body.innerHTML;
}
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
        pattern = re.compile(rf'<iframe\b[^>]*?\s{self.iframe_attribute}="(\d+)"[^>]*>.*?</iframe>', re.DOTALL)
        return pattern.sub(lambda match: _replacement_html(self.iframe_contents[match.group(1)]), self.html)

    async def parse(self, parse_text: Callable[[str], Awaitable[Any]]) -> Any:
        """Parse the page with `parse_text` and replace the marked iframes with their content.

        The content is swapped in the parsed tree of a `BeautifulSoup` or `parsel.Selector` result, so the elements
        around each iframe keep their structure. Other results are parsed from `html_with_iframe_contents`.
        """
        parsed = await parse_text(self.html)
        if not self.iframe_contents or _replace_in_beautifulsoup(parsed, self) or _replace_in_parsel(parsed, self):
            return parsed
        return await parse_text(self.html_with_iframe_contents())


def _replacement_html(contents: str) -> str:
    return f'<div class="{IFRAME_REPLACEMENT_CLASS}">{contents}</div>'


def _replace_in_beautifulsoup(parsed: object, snapshot: PageSnapshot) -> bool:
    try:
        from bs4 import BeautifulSoup  # noqa: PLC0415 # The extra may not be installed.
    except ImportError:
        return False
    if not isinstance(parsed, BeautifulSoup):
        return False

    for iframe in parsed.find_all('iframe', attrs={snapshot.iframe_attribute: True}):
        key = str(iframe[snapshot.iframe_attribute])
        fragment = BeautifulSoup(_replacement_html(snapshot.iframe_contents[key]), parsed.builder.NAME)
        replacement = fragment.find('div', class_=IFRAME_REPLACEMENT_CLASS)
        if replacement is None:
            del iframe[snapshot.iframe_attribute]
            continue
        iframe.replace_with(replacement.extract())
    return True


def _replace_in_parsel(parsed: object, snapshot: PageSnapshot) -> bool:
    try:
        from lxml import html as lxml_html  # noqa: PLC0415 # The extra may not be installed.
        from parsel import Selector  # noqa: PLC0415
    except ImportError:
        return False
    if not isinstance(parsed, Selector) or parsed.type != 'html':
        return False

    for iframe in parsed.root.xpath(f'//iframe[@{snapshot.iframe_attribute}]'):
        key = iframe.get(snapshot.iframe_attribute)
        replacement = lxml_html.fragment_fromstring(_replacement_html(snapshot.iframe_contents[key]))
        # The text after an element belongs to the element in lxml, so it moves to the replacement.
        replacement.tail = iframe.tail
        iframe.getparent().replace(iframe, replacement)
    return True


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
