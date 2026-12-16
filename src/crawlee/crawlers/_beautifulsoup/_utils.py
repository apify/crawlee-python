from __future__ import annotations

from typing import TYPE_CHECKING

from bs4 import BeautifulSoup, NavigableString, PageElement, Tag

from crawlee._utils.html_to_text import _ANY_CONSECUTIVE_WHITE_SPACES, _LEADING_NEWLINE, BLOCK_TAGS, SKIP_TAGS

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

    parts: list[str] = []
    # Last emitted character, so the whitespace checks never have to read the growing output back.
    last = ''

    def push(part: str) -> None:
        nonlocal last
        if part:
            parts.append(part)
            last = part[-1]

    def _page_element_to_text(
        page_elements: Iterable[PageElement],
        *,
        in_pre: bool = False,
        parent_is_pre: bool = False,
    ) -> None:
        """Extract and process text content from a collection of HTML elements.

        Convert page elements into plain text while preserving structure. Handle whitespace compression,
        skip unwanted elements, and format block elements correctly.
        """
        for idx, page_element in enumerate(page_elements):
            if isinstance(page_element, NavigableString):
                text = page_element.get_text()
                if in_pre:
                    # Strip a single newline right after `<pre>` that lxml and html.parser keep.
                    compr = _LEADING_NEWLINE.sub('', text, count=1) if parent_is_pre and idx == 0 else text
                else:
                    compr = _ANY_CONSECUTIVE_WHITE_SPACES.sub(' ', text)
                    if compr.startswith(' ') and (not last or last.isspace()):
                        compr = compr[1:]
                push(compr)
            elif isinstance(page_element, Tag):
                tag_name = page_element.name.lower()
                if tag_name in SKIP_TAGS:
                    continue
                if tag_name == 'br':
                    push('\n')
                elif tag_name in {'td', 'th'}:
                    _page_element_to_text(page_element.children, in_pre=in_pre)
                    push('\t')
                else:
                    # Block elements must be surrounded by newlines (unless at the beginning of text).
                    is_block_tag = tag_name in BLOCK_TAGS
                    if is_block_tag and last and last != '\n':
                        push('\n')
                    is_pre = tag_name == 'pre'
                    _page_element_to_text(page_element.children, in_pre=in_pre or is_pre, parent_is_pre=is_pre)
                    if is_block_tag and last != '\n':
                        push('\n')

    # If the HTML document has a body (outside any skipped tag), convert only that.
    body = soup.body
    if body is not None and not any(parent.name and parent.name.lower() in SKIP_TAGS for parent in body.parents):
        _page_element_to_text([body])
    else:
        _page_element_to_text(soup.children)

    return ''.join(parts).strip()
