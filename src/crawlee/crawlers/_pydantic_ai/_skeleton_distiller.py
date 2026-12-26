from __future__ import annotations

import re
from copy import copy
from itertools import groupby
from logging import getLogger
from typing import TYPE_CHECKING, ClassVar

from lxml import etree  # ty: ignore[missing-module-member]
from typing_extensions import override

from crawlee._utils.docs import docs_group

from ._base_distiller import _WHITESPACE_RE
from ._clean_html_distiller import PydanticAiCleanHtmlDistiller
from ._prompts import _SKELETON_PROMPT_NOTES, _TRUNCATION_MARKER
from ._utils import _NOISE_TAGS, get_basic_http_cleaner

if TYPE_CHECKING:
    from lxml.html import HtmlElement
    from lxml_html_clean import Cleaner


# Attributes that give an element an identity rather than mark it as one instance of a repeating pattern.
_IDENTITY_ATTRS = ('id', 'itemprop', 'itemtype', 'name', 'property', 'role', 'type')

# Attributes that tell apart the elements inside repeated siblings. `id` and `name` aren't among them, since they often
# hold the number of the item, so every item would look different.
_CONTENT_ATTRS = ('itemprop', 'itemtype', 'property', 'role', 'type')

# Matches a number in a class name, such as `wp-image-123`, which often identifies the item too.
_NUMBER_RE = re.compile(r'\d+')

# Tags of table cells. Cells of a row look alike, but each of them is a separate column.
_CELL_TAGS = frozenset({'td', 'th'})

# Tags that are never collapsed even when their signature repeats. `<br>` and `<hr>` are layout markers.
_NEVER_COLLAPSE_TAGS = frozenset({'br', 'hr'})

logger = getLogger(__name__)


@docs_group('Other')
class PydanticAiSkeletonDistiller(PydanticAiCleanHtmlDistiller):
    """Distiller that produces a DOM skeleton used to ask an LLM for CSS selectors.

    The skeleton is built from the page by removing nodes, attributes, and class tokens, or by truncating text. With the
    default `cleaner`, elements inside `<body>` are never renamed or re-parented. So a selector the LLM builds from
    their tags, classes and nesting also matches the original page.

    This is the default distiller for `PydanticAiSelectorExtractor`. See `PydanticAiCleanHtmlDistiller` for the
    direct-extraction variant that keeps the full page text.

    On top of the base cleaning:

    - text nodes are truncated to `max_text_len`, so the model sees samples
      rather than full content.
    - JSON payloads are cut to their first `max_json_len` characters.
    - runs of repeated siblings are collapsed to the first `keep_siblings`
      items plus a comment marker. Siblings with a distinct identity attribute
      (`name`, `property`, `itemprop`, ...) are kept, since a run of `<meta>`
      tags is not a repeating template. A later sibling is kept too when it holds
      an element that the ones before it don't have, and so are table cells.
    - if the result still exceeds `max_size`, it is re-distilled with tighter
      settings, which can collapse siblings with new elements and table cells
      too. Cutting the output is the last resort.

    ### Usage

    ```python
    from crawlee.crawlers import PydanticAiSkeletonDistiller

    distiller = PydanticAiSkeletonDistiller(max_text_len=80)
    skeleton = distiller.distill('<html>...</html>')
    ```
    """

    _keep_full_urls: ClassVar[bool] = False

    def __init__(
        self,
        *,
        cleaner: Cleaner | None = None,
        max_text_len: int = 50,
        max_json_len: int | None = 1_000,
        keep_siblings: int = 3,
        max_classes: int = 5,
        max_attr_len: int = 100,
        keep_head: bool = True,
        max_size: int | None = 60_000,
        pretty: bool = False,
        prompt_notes: str | None = _SKELETON_PROMPT_NOTES,
    ) -> None:
        """Initialize a new instance.

        Args:
            cleaner: A custom `lxml_html_clean.Cleaner`. The default one keeps `<template>`, unlike the result of
                `get_basic_http_cleaner()`.
            max_text_len: Cap on a text node, in characters.
            max_json_len: Cap on JSON payload length, or `None` to keep in full.
            keep_siblings: How many leading siblings to keep when a repeated run is collapsed.
            max_classes: How many class tokens to keep per element.
            max_attr_len: Cap on attribute value length, in characters. It applies to URLs too.
            keep_head: Whether to keep a reduced `<head>`. Page content that the HTML parser puts into it is kept either
                way.
            max_size: Hard cap on the skeleton, in characters. Up to two tightening re-distillations run first. If the
                result is still too big, the tail is dropped and replaced with the truncation marker.
            pretty: Whether to pretty-print the serialized HTML.
            prompt_notes: Override for the default prompt notes. Pass `None` to send no notes to the LLM.
        """
        if keep_siblings < 1:
            raise ValueError('keep_siblings must be at least 1, so each repeated run keeps one example.')

        super().__init__(
            # Selectors also match inside `<template>`, so the LLM has to see it.
            cleaner=cleaner or get_basic_http_cleaner(kill_tags=_NOISE_TAGS),
            max_classes=max_classes,
            max_attr_len=max_attr_len,
            max_json_len=max_json_len,
            keep_head=keep_head,
            max_size=max_size,
            pretty=pretty,
            prompt_notes=prompt_notes,
        )
        self._max_text_len = max_text_len
        self._keep_siblings = keep_siblings
        self._keep_unlike_siblings = True

    @override
    def _reduce(self, tree: HtmlElement) -> None:
        """Apply base reduction, then collapse repeated sibling runs.

        Args:
            tree: The cleaned lxml tree.
        """
        super()._reduce(tree)
        self._collapse_repeated_siblings(tree)

    def _truncate_text(self, text: str | None) -> str | None:
        """Collapse whitespace, then cap the text length.

        Args:
            text: The text to normalize, or `None`.
        """
        if not text:
            return text

        truncated_text = _WHITESPACE_RE.sub(' ', text)
        if len(truncated_text) > self._max_text_len:
            return truncated_text[: self._max_text_len].rstrip() + _TRUNCATION_MARKER

        return truncated_text

    @override
    def _normalize_text(self, tree: HtmlElement) -> None:
        """Collapse whitespace and truncate text to short samples.

        Args:
            tree: The lxml tree.
        """
        for elem in tree.iter():
            # A comment that a custom cleaner keeps stays as it is, but the text after it belongs to the page.
            if isinstance(elem.tag, str) and not self._is_json_script(elem):
                elem.text = self._truncate_text(elem.text)

            elem.tail = self._truncate_text(elem.tail)

    def _collapse_repeated_siblings(self, tree: HtmlElement) -> None:
        """Collapse runs of equivalent siblings to the first few plus a marker.

        Args:
            tree: The lxml tree.
        """

        def signature(el: HtmlElement) -> tuple:
            return (
                el.tag,
                tuple(sorted((el.get('class') or '').split())),
                tuple(el.get(attr) for attr in _IDENTITY_ATTRS),
            )

        for parent in list(tree.iter()):
            if not isinstance(parent.tag, str):
                continue

            children = [child for child in parent if isinstance(child.tag, str)]
            for sig, group_iter in groupby(children, key=signature):
                group = list(group_iter)

                if len(group) <= self._keep_siblings or sig[0] == 'script' or sig[0] in _NEVER_COLLAPSE_TAGS:
                    continue

                if self._keep_unlike_siblings and sig[0] in _CELL_TAGS:
                    continue

                for dropped in self._find_dropped_siblings(group):
                    # The marker doesn't name the tag and classes, since a comment can't contain `--`, which is common
                    # in BEM class names. The last kept sibling right before it shows them.
                    marker = etree.Comment(f' ...{len(dropped)} more siblings with the same tag and classes omitted ')

                    # Keep the text that follows the run.
                    marker.tail = dropped[-1].tail
                    parent.replace(dropped[-1], marker)

                    for elem in dropped[:-1]:
                        parent.remove(elem)

    def _find_dropped_siblings(self, group: list[HtmlElement]) -> list[list[HtmlElement]]:
        """Return the siblings to drop, as runs between the kept ones.

        Args:
            group: A run of equivalent siblings, longer than `keep_siblings`.
        """
        kept, rest = group[: self._keep_siblings], group[self._keep_siblings :]
        if not self._keep_unlike_siblings:
            return [rest]

        seen_content = {content for sibling in kept for content in self._describe_content(sibling)}
        runs: list[list[HtmlElement]] = [[]]
        for sibling in rest:
            content = self._describe_content(sibling)
            if content <= seen_content:
                runs[-1].append(sibling)
            else:
                seen_content |= content
                runs.append([])

        return [run for run in runs if run]

    def _describe_content(self, elem: HtmlElement) -> set[tuple]:
        """Describe the elements inside `elem`, regardless of their order and number."""
        content = set()
        for child in elem.iterdescendants():
            if not isinstance(child.tag, str):
                continue

            classes = _NUMBER_RE.sub('', child.get('class') or '').split()
            attrs = tuple(child.get(attr) for attr in _CONTENT_ATTRS)
            content.add((child.tag, frozenset(classes), attrs))

        return content

    @override
    def _enforce_max_size(self, distilled_html: str, html: str) -> str:
        """Tighten the skeleton if it exceeds `max_size`, and cut as a last resort.

        Args:
            distilled_html: The skeleton output to size-check.
            html: The original markup, re-distilled with tighter settings when the budget is breached.
        """
        if self._max_size is None or len(distilled_html) <= self._max_size:
            return distilled_html

        # The skeleton is too big, re-distill with tighter settings. A copy keeps the overrides of a subclass and leaves
        # this instance unchanged for concurrent calls.
        tighter = copy(self)
        tighter._max_text_len = max(self._max_text_len // 2, 15)  # noqa: SLF001
        tighter._keep_siblings = 1  # noqa: SLF001
        tighter_distilled_html = tighter._distill_in_full(html)  # noqa: SLF001

        # Collapse the siblings that differ from the kept ones and the table cells too. The markers can take more space
        # than small siblings, such as cells with a number, so the shortest skeleton wins, even the first one.
        if len(tighter_distilled_html) > self._max_size:
            tighter._keep_unlike_siblings = False  # noqa: SLF001
            collapsed_html = tighter._distill_in_full(html)  # noqa: SLF001
            tighter_distilled_html = min(tighter_distilled_html, collapsed_html, distilled_html, key=len)

        # Still too big, cut mid-stream and warn.
        if len(tighter_distilled_html) > self._max_size:
            logger.warning(
                (
                    'Skeleton exceeds max_size even after tightening (%s > %s). The tail of the page '
                    'is cut off and invisible to the LLM. Raise `max_size` or set `max_json_len`.'
                ),
                len(tighter_distilled_html),
                self._max_size,
            )
            return tighter_distilled_html[: self._max_size] + _TRUNCATION_MARKER

        return tighter_distilled_html
