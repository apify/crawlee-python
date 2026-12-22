from __future__ import annotations

import secrets
from logging import getLogger
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from playwright.async_api import Page

logger = getLogger(__name__)

# Runs in the browser, in a single call, so the HTML and the collected iframes describe the same state of the page.
# The page is serialized from a copy in an inert document, so nothing on the page changes and nothing in the copy runs
# or loads. Every collected iframe is replaced in the copy by a comment marker, which is later swapped for the iframe's
# content, or put back as it was when the content can't be read.
_SNAPSHOT_SCRIPT = """
([marker, expandShadowRoots, collectIframes]) => {
    const attribute = 'data-crawlee-iframe-id';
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

    const originals = [];
    for (const element of root.querySelectorAll(`[${attribute}]`)) {
        const index = Number(element.getAttribute(attribute));
        element.removeAttribute(attribute);
        originals[index] = element.outerHTML;
        element.replaceWith(copy.createComment(`${marker}-${index}`));
    }

    // Same doctype handling as `page.content()`.
    const doctype = document.doctype ? new XMLSerializer().serializeToString(document.doctype) : '';
    return { html: doctype + root.outerHTML, iframes, originals };
}
"""


async def get_page_html(page: Page, *, ignore_shadow_roots: bool = False, ignore_iframes: bool = False) -> str:
    """Get the HTML of the rendered page, including the content of open shadow roots and iframes.

    Unlike `page.content()`, the content of open shadow roots is appended to its host element, and every iframe is
    replaced by a `<div class="crawlee-iframe-replacement">` element holding the body of the iframe's document. An
    iframe whose content can't be read is left as it is.

    Args:
        page: The Playwright page.
        ignore_shadow_roots: Leave out the content of shadow roots.
        ignore_iframes: Leave iframes as they are, without their content.
    """
    marker = f'crawlee-iframe-{secrets.token_hex(8)}'
    collect_iframes = not ignore_iframes and len(page.frames) > 1
    snapshot = await page.evaluate_handle(_SNAPSHOT_SCRIPT, [marker, not ignore_shadow_roots, collect_iframes])
    try:
        html: str = await (await snapshot.get_property('html')).json_value()
        originals: list[str] = await (await snapshot.get_property('originals')).json_value()
        replacements = list(originals)

        if collect_iframes:
            iframes = await (await snapshot.get_property('iframes')).get_properties()
            for key, handle in iframes.items():
                try:
                    index = int(key)
                    element = handle.as_element()
                    frame = await element.content_frame() if element else None
                    if frame is None:
                        continue
                    try:
                        contents = await frame.locator('body').first.inner_html()
                    except Exception:
                        contents = await frame.content()
                    replacements[index] = f'<div class="crawlee-iframe-replacement">{contents}</div>'
                except Exception as exc:
                    logger.warning('Failed to extract iframe content: %s', exc)
    finally:
        await snapshot.dispose()

    for index, replacement in enumerate(replacements):
        html = html.replace(f'<!--{marker}-{index}-->', replacement, 1)
    return html
