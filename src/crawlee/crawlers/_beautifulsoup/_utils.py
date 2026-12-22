from __future__ import annotations

import re
from typing import TYPE_CHECKING

from bs4 import BeautifulSoup, NavigableString, PageElement, Tag

from crawlee._utils.html_to_text import (
    _ANY_CONSECUTIVE_WHITE_SPACES,
    _LEADING_NEWLINE,
    BLOCK_TAGS,
    CELL_TAGS,
    SKIP_TAGS,
)

if TYPE_CHECKING:
    from collections.abc import Iterable


def html_to_text(source: str | Tag) -> str:
    """Convert markup string or `BeautifulSoup` to newline separated plain text without tags using BeautifulSoup.

    Args:
        source: Input markup string or `BeautifulSoup` object.

    Returns:
        Newline separated plain text without tags.
    """
    if isinstance(source, str):
        soup = BeautifulSoup(source, features='lxml')
    elif isinstance(source, BeautifulSoup):
        soup = source
    else:
        raise TypeError('Source must be either a string or a `BeautifulSoup` object.')

    # lxml and `html.parser` keep the newline right after `<pre>` that browsers drop, html5lib drops it already.
    strip_pre_newline = soup.builder.NAME != 'html5lib'

    parts: list[str] = []
    # Last emitted character, so the whitespace checks never have to read the growing output back.
    last = ''

    def push(part: str) -> None:
        nonlocal last
        if part:
            parts.append(part)
            last = part[-1]

    def _page_element_to_text(page_elements: Iterable[PageElement], *, in_pre: bool = False) -> None:
        """Extract and process text content from a collection of HTML elements.

        Convert page elements into plain text while preserving structure. Handle whitespace compression,
        skip unwanted elements, and format block elements correctly.
        """
        for page_element in page_elements:
            if isinstance(page_element, (Tag, NavigableString)):
                if isinstance(page_element, NavigableString):
                    if in_pre:
                        # Keep white spaces inside pre block, including nested elements like `<pre><code>`
                        text = page_element.get_text()
                        parent = page_element.parent
                        if (
                            strip_pre_newline
                            and isinstance(parent, Tag)
                            and parent.name.lower() == 'pre'
                            and parent.contents[0] is page_element
                        ):
                            text = _LEADING_NEWLINE.sub('', text)
                        push(text)
                        continue
                    compr = re.sub(_ANY_CONSECUTIVE_WHITE_SPACES, ' ', page_element.get_text())
                    # If text is empty or ends with a whitespace, don't add the leading whitespace
                    if compr.startswith(' ') and (not last or last.isspace()):
                        compr = compr[1:]
                    push(compr)
                elif page_element.name.lower() in SKIP_TAGS:
                    # Skip comments and special elements
                    pass
                elif page_element.name.lower() == 'br':
                    push('\n')
                elif page_element.name.lower() in CELL_TAGS:
                    _page_element_to_text(page_element.children, in_pre=in_pre)
                    push('\t')
                else:
                    # Block elements must be surrounded by newlines(unless beginning of text)
                    is_block_tag = page_element.name.lower() in BLOCK_TAGS
                    if is_block_tag and last and last != '\n':
                        push('\n')
                    _page_element_to_text(page_element.children, in_pre=in_pre or page_element.name.lower() == 'pre')
                    if is_block_tag and last != '\n':
                        push('\n')

    # Like JS, convert only the body when there is one. Malformed documents can have more bodies. A nested body is
    # converted as part of the outer one.
    bodies = [body for body in soup.find_all('body') if body.find_parent('body') is None]
    _page_element_to_text(bodies or soup.children)

    return ''.join(parts).strip()
