from __future__ import annotations

from parsel import Selector

from crawlee._utils.html_to_text import _ANY_CONSECUTIVE_WHITE_SPACES, _LEADING_NEWLINE, BLOCK_TAGS, SKIP_TAGS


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

    def _extract_text(
        elements: list[Selector],
        *,
        in_pre: bool = False,
        parent_is_pre: bool = False,
    ) -> None:
        """Extract text content from HTML elements while preserving formatting.

        Perform custom HTML parsing to match the behavior of the JavaScript version of Crawlee. Handles whitespace
        compression and block-level tag formatting.

        Args:
            elements: A list of selectors representing the HTML elements.
            in_pre: Whether traversal is inside a `<pre>` element.
            parent_is_pre: Whether the direct parent of `elements` is a `<pre>` element.
        """
        for idx, element in enumerate(elements):
            tag = element.root.tag if hasattr(element.root, 'tag') else None

            if tag is None:
                text = element.root
                if in_pre:
                    # Strip a single newline right after `<pre>` that lxml keeps.
                    compr = _LEADING_NEWLINE.sub('', text, count=1) if parent_is_pre and idx == 0 else text
                else:
                    compr = _ANY_CONSECUTIVE_WHITE_SPACES.sub(' ', text)
                    if compr.startswith(' ') and (not last or last.isspace()):
                        compr = compr[1:]
                push(compr)
                continue

            if not isinstance(tag, str):
                continue

            tag_name = tag.lower()
            if tag_name in SKIP_TAGS:
                continue

            if tag_name == 'br':
                push('\n')
            elif tag_name in {'td', 'th'}:
                _extract_text(element.xpath('./node()'), in_pre=in_pre)
                push('\t')
            else:
                is_block_tag = tag_name in BLOCK_TAGS

                if is_block_tag and last and last != '\n':
                    push('\n')

                is_pre = tag_name == 'pre'
                _extract_text(element.xpath('./node()'), in_pre=in_pre or is_pre, parent_is_pre=is_pre)

                if is_block_tag and last != '\n':
                    push('\n')

    # If the HTML document has a body (outside any skipped tag), convert only that; otherwise convert the root.
    body = [
        el
        for el in selector.xpath('descendant-or-self::body')
        if not any(
            isinstance(ancestor.tag, str) and ancestor.tag.lower() in SKIP_TAGS for ancestor in el.root.iterancestors()
        )
    ]
    _extract_text(body or selector.xpath('/*'))

    return ''.join(parts).strip()
