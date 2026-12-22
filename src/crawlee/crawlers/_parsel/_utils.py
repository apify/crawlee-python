from __future__ import annotations

import re

from parsel import Selector

from crawlee._utils.html_to_text import (
    _ANY_CONSECUTIVE_WHITE_SPACES,
    _LEADING_NEWLINE,
    BLOCK_TAGS,
    CELL_TAGS,
    SKIP_TAGS,
)


def html_to_text(source: str | Selector) -> str:
    """Convert markup string or `Selector` to newline-separated plain text without tags using Parsel.

    Args:
        source: Input markup string or `Selector` object.

    Returns:
        Newline separated plain text without tags.
    """
    if isinstance(source, str):
        selector = Selector(text=source)
    elif isinstance(source, Selector):
        selector = source
    else:
        raise TypeError('Source must be either a string or a `Selector` object.')

    parts: list[str] = []
    # Last emitted character, so the whitespace checks never have to read the growing output back.
    last = ''

    def push(part: str) -> None:
        nonlocal last
        if part:
            parts.append(part)
            last = part[-1]

    def _extract_text(elements: list[Selector], *, in_pre: bool = False, pre_start: bool = False) -> None:
        """Extract text content from HTML elements while preserving formatting.

        Perform custom HTML parsing to match the behavior of the JavaScript version of Crawlee. Handles whitespace
        compression and block-level tag formatting.

        Args:
            elements: A list of selectors representing the HTML elements.
            in_pre: Whether the elements are inside a `<pre>` block, where whitespace is kept.
            pre_start: Whether the elements are the children of a `<pre>` element.
        """
        for index, element in enumerate(elements):
            tag = element.root.tag if hasattr(element.root, 'tag') else None

            if tag is None:
                if in_pre:
                    # Keep white spaces inside pre block, including nested elements like `<pre><code>`
                    text = str(element.root)
                    if index == 0 and pre_start:
                        # Strip the single newline right after `<pre>` that lxml keeps and browsers drop. Parsel text
                        # nodes are plain strings without a parent, so the position comes from the caller.
                        text = _LEADING_NEWLINE.sub('', text)
                    push(text)
                    continue
                # Compress white spaces outside of pre block
                compr = re.sub(_ANY_CONSECUTIVE_WHITE_SPACES, ' ', element.root)
                # If text is empty or ends with a whitespace, don't add the leading whitespace
                if compr.startswith(' ') and (not last or last.isspace()):
                    compr = compr[1:]
                push(compr)

            if tag in SKIP_TAGS or not isinstance(tag, str):
                continue

            if tag == 'br':
                push('\n')
            elif tag in CELL_TAGS:
                _extract_text(element.xpath('./node()'), in_pre=in_pre)
                push('\t')
            else:
                is_block_tag = tag in BLOCK_TAGS

                if is_block_tag and last and last != '\n':
                    push('\n')

                _extract_text(element.xpath('./node()'), in_pre=in_pre or tag == 'pre', pre_start=tag == 'pre')

                if is_block_tag and last != '\n':
                    push('\n')

    # Like JS, convert only the body when there is one. Malformed documents can have more bodies. A nested body is
    # converted as part of the outer one.
    bodies = selector.xpath('//body[not(ancestor::body)]')
    _extract_text(bodies or selector.xpath('/*'))

    return ''.join(parts).strip()
