from __future__ import annotations

import re
from logging import getLogger
from typing import TYPE_CHECKING, ClassVar

import lxml.html
from typing_extensions import override

from crawlee._utils.docs import docs_group

from ._base_distiller import _WHITESPACE_RE, BasePydanticAiHtmlDistiller
from ._prompts import _CLEAN_HTML_PROMPT_NOTES, _TRUNCATION_MARKER
from ._utils import get_basic_http_cleaner

if TYPE_CHECKING:
    from lxml.html import HtmlElement
    from lxml_html_clean import Cleaner


# Attributes that carry selector targets or semantic meaning for an LLM.
_SEMANTIC_ATTRS = frozenset(
    {
        'alt',
        'aria-label',
        'class',
        'content',
        'datetime',
        'for',
        'href',
        'id',
        'itemprop',
        'itemtype',
        'lang',
        'name',
        'placeholder',
        'property',
        'role',
        'src',
        'title',
        'type',
        'value',
    }
)

# Tags that belong to `<head>`. Any other child starts the page content, which the HTML parser puts there when a page
# omits `</head>` and `<body>` and the content starts with a tag such as `<main>`.
_HEAD_TAGS = frozenset({'base', 'link', 'meta', 'noscript', 'script', 'style', 'template', 'title'})

# Attributes that always hold a URL.
_URL_ATTRS = frozenset({'href', 'src'})

# Whitespace after a URL, as lxml writes it when it serializes a page.
_ESCAPED_WHITESPACE = ('%09', '%0A', '%0D', '%20')

# Matches a value that is a single absolute URL, such as `data-src` or `content` of an `og:image` meta tag.
_ABSOLUTE_URL_RE = re.compile(r'(?:https?:)?//\S+', re.IGNORECASE)

# Matches the beginning of a `data:` URI up to its payload, but not a text such as `Data: 5 GB, calls: 100`.
_DATA_URI_RE = re.compile(r'\s*data:(?:[\w.+-]+/[\w.+-]+)?(?:;[^,]*)?,', re.IGNORECASE)

# Tags whose line breaks and indentation are part of the content.
_PREFORMATTED_TAGS = ('pre', 'textarea')

# Characters that can't be encoded, or that lxml refuses to write back to the tree.
_INVALID_XML_CHARS_RE = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]')

logger = getLogger(__name__)


@docs_group('Other')
class PydanticAiCleanHtmlDistiller(BasePydanticAiHtmlDistiller):
    """Distiller that produces cleaned, structure-preserving HTML for direct LLM extraction.

    The full page text survives, so the data to extract lives inside the produced document. Tags, nesting, and
    semantic attributes (`class`, `itemprop`, `datetime`) are kept so the model can tell fields apart.

    JSON scripts are kept in full by default. For sites where a JSON-LD or framework blob is itself the data, this
    is the cheapest path. Such blobs can reach hundreds of kilobytes, so set `max_json_len` for them.

    This is the default distiller for `PydanticAiDirectExtractor`. See `PydanticAiSkeletonDistiller` for the
    selector-generation variant.

    ### Usage

    ```python
    from crawlee.crawlers import PydanticAiCleanHtmlDistiller

    distiller = PydanticAiCleanHtmlDistiller(max_json_len=5_000)
    distilled_html = distiller.distill('<html>...</html>')
    ```
    """

    _keep_full_urls: ClassVar[bool] = True
    """Whether URLs are exempt from `max_attr_len`."""

    def __init__(
        self,
        *,
        cleaner: Cleaner | None = None,
        max_classes: int = 5,
        max_attr_len: int = 300,
        max_json_len: int | None = None,
        keep_head: bool = True,
        max_size: int | None = 400_000,
        pretty: bool = False,
        prompt_notes: str | None = _CLEAN_HTML_PROMPT_NOTES,
    ) -> None:
        """Initialize a new instance.

        Args:
            cleaner: A custom `lxml_html_clean.Cleaner`.
            max_classes: How many class tokens to keep per element.
            max_attr_len: Cap on attribute value length, in characters. It doesn't apply to `href`, `src` and absolute
                URLs.
            max_json_len: Cap on JSON payload length, or `None` to keep in full.
            keep_head: Whether to keep a reduced `<head>` containing `<title>`, semantic `<meta>` and JSON scripts. Page
                content that the HTML parser puts into `<head>` is kept either way.
            max_size: Hard cap on the distilled document, in characters. When breached, the tail is dropped and
                replaced with the truncation marker.
            pretty: Whether to pretty-print the serialized HTML.
            prompt_notes: Override for the default prompt notes. Pass `None` to send no notes to the LLM.
        """
        super().__init__(prompt_notes=prompt_notes)
        self._cleaner = cleaner or get_basic_http_cleaner()
        self._max_classes = max_classes
        self._max_attr_len = max_attr_len
        self._max_json_len = max_json_len
        self._keep_head = keep_head
        self._max_size = max_size
        self._pretty = pretty

    @override
    def distill(self, html: str) -> str:
        """Convert raw HTML to the cleaned, structure-preserving representation.

        Args:
            html: The raw HTML markup.
        """
        if not html or not html.strip():
            return ''

        distilled_html = self._distill_in_full(html)

        result = self._enforce_max_size(distilled_html, html)

        logger.debug('%s distilled %s chars to %s chars.', type(self).__name__, len(html), len(result))

        return result

    def _distill_in_full(self, html: str) -> str:
        """Run the distillation passes without enforcing `max_size`.

        Args:
            html: The raw HTML markup.
        """
        tree = self._parse_and_clean(html)
        self._reduce(tree)
        return self._serialize(tree)

    def _parse_and_clean(self, html: str) -> HtmlElement:
        """Parse raw HTML and run the cleaning stage in place.

        Args:
            html: The raw HTML markup.
        """
        html = _INVALID_XML_CHARS_RE.sub(' ', html)

        # Without `huge_tree`, the parser silently drops the rest of a deeply nested or very large page. The input is
        # bytes, since lxml refuses a string with an XML declaration that names an encoding.
        parser = lxml.html.HTMLParser(encoding='utf-8', huge_tree=True)
        tree = lxml.html.fromstring(html.encode(), parser=parser)

        self._drop_placeholder_attributes(tree)

        self._protect_json_scripts(tree)

        images = list(tree.iter('image'))

        self._cleaner(tree)

        # The cleaner renames `<image>` to `<img>`, which is serialized without the content nested inside it.
        for image in images:
            image.tag = 'image'

        self._unprotect_json_scripts(tree)

        return tree

    def _drop_placeholder_attributes(self, tree: HtmlElement) -> None:
        """Drop attributes whose name starts with `{`, such as an unrendered `{{attrs}}`.

        Args:
            tree: The parsed lxml tree.
        """
        for elem in tree.iter():
            if not isinstance(elem.tag, str) or not any(name.startswith('{') for name in elem.attrib):
                continue

            # lxml reads `{` as the start of a namespace, so such an attribute can't be deleted by its name.
            kept_attributes = {name: value for name, value in elem.attrib.items() if not name.startswith('{')}
            elem.attrib.clear()
            elem.attrib.update(kept_attributes)

    def _reduce(self, tree: HtmlElement) -> None:
        """Apply reduction passes to the cleaned tree in place.

        Args:
            tree: The cleaned lxml tree.
        """
        self._reduce_head(tree)
        self._reduce_links(tree)
        self._filter_attributes(tree)
        self._truncate_json_scripts(tree)
        self._normalize_text(tree)

    def _reduce_head(self, tree: HtmlElement) -> None:
        """Reduce `<head>` to its useful children, or drop it, but keep the page content inside it.

        Args:
            tree: The lxml tree.
        """
        head = tree.find('head')
        if head is None:
            return

        for child in head:
            # The page content starts here, so everything after it belongs to the page too.
            if isinstance(child.tag, str) and child.tag not in _HEAD_TAGS:
                break

            is_useful_metadata = (
                child.tag == 'title'
                or self._is_json_script(child)
                # meta with `name`, `property` or `itemprop` carries structured data, everything else is noise.
                or (child.tag == 'meta' and (child.get('name') or child.get('property') or child.get('itemprop')))
            )
            if not (self._keep_head and is_useful_metadata):
                head.remove(child)

        if not self._keep_head and len(head) == 0:
            head.getparent().remove(head)

    def _reduce_links(self, tree: HtmlElement) -> None:
        """Drop `<link>` elements without structured data, such as preloads.

        Args:
            tree: The lxml tree.
        """
        for link in list(tree.iter('link')):
            if not (link.get('itemprop') or link.get('property')):
                link.drop_tree()

    def _filter_attributes(self, tree: HtmlElement) -> None:
        """Drop attributes outside the semantic allowlist, truncate long values.

        Args:
            tree: The lxml tree.
        """
        for elem in tree.iter():
            if not isinstance(elem.tag, str):
                continue

            for name in list(elem.attrib):
                if name in _SEMANTIC_ATTRS or name.startswith(('aria-', 'data-')):
                    value = elem.attrib[name]

                    # Inline `data:` URIs (base64 images and the like) are pure noise for an LLM.
                    if self._is_data_uri(name, value):
                        del elem.attrib[name]
                        continue

                    if name in _URL_ATTRS and value != self._strip_url(value):
                        value = self._strip_url(value)
                        elem.attrib[name] = value

                    if name == 'class':
                        kept_classes = ' '.join(value.split()[: self._max_classes])
                        if kept_classes:
                            elem.attrib[name] = kept_classes
                        else:
                            del elem.attrib[name]
                    elif len(value) > self._max_attr_len and not (self._keep_full_urls and self._is_url(name, value)):
                        elem.attrib[name] = f'{value[: self._max_attr_len]}{_TRUNCATION_MARKER}'
                else:
                    del elem.attrib[name]

    def _is_data_uri(self, name: str, value: str) -> bool:
        """Check if the attribute holds an inline `data:` URI, which can be malformed in `href` and `src`."""
        if name in _URL_ATTRS:
            return value.lstrip().lower().startswith('data:')
        return _DATA_URI_RE.match(value) is not None

    def _strip_url(self, value: str) -> str:
        """Drop the whitespace around a URL, also when it's escaped after the URL."""
        url = value.strip()
        end = len(url)
        while url.endswith(_ESCAPED_WHITESPACE, 0, end):
            end -= 3
        return url[:end]

    def _is_url(self, name: str, value: str) -> bool:
        """Check if the attribute holds a single URL."""
        return name in _URL_ATTRS or _ABSOLUTE_URL_RE.fullmatch(value) is not None

    def _truncate_json_scripts(self, tree: HtmlElement) -> None:
        """Cap JSON script payloads to `max_json_len` characters, when set.

        Args:
            tree: The lxml tree.
        """
        if self._max_json_len is None:
            return
        for elem in tree.iter('script'):
            if self._is_json_script(elem) and elem.text and len(elem.text) > self._max_json_len:
                # Truncated JSON is invalid JSON, but its beginning is enough for the LLM to anchor selectors or read
                # top-level fields.
                elem.text = elem.text[: self._max_json_len] + _TRUNCATION_MARKER

    def _normalize_text(self, tree: HtmlElement) -> None:
        """Collapse whitespace runs in text and tail content, except inside preformatted tags.

        Args:
            tree: The lxml tree.
        """
        preformatted = {child for elem in tree.iter(*_PREFORMATTED_TAGS) for child in elem.iterdescendants()}

        for elem in tree.iter():
            if elem in preformatted:
                continue

            # A comment that a custom cleaner keeps stays as it is, but the text after it belongs to the page.
            is_element = isinstance(elem.tag, str)
            if is_element and elem.text and elem.tag not in _PREFORMATTED_TAGS and not self._is_json_script(elem):
                elem.text = _WHITESPACE_RE.sub(' ', elem.text)
            if elem.tail:
                elem.tail = _WHITESPACE_RE.sub(' ', elem.tail)

    def _serialize(self, tree: HtmlElement) -> str:
        """Serialize the lxml tree to an HTML string.

        Args:
            tree: The lxml tree.
        """
        return lxml.html.tostring(tree, encoding='unicode', pretty_print=self._pretty)

    def _enforce_max_size(
        self,
        distilled_html: str,
        html: str,  # noqa: ARG002 exposed for subclasses that prefer re-distillation
    ) -> str:
        """Apply the size budget by cutting the tail and appending the marker.

        Args:
            distilled_html: The distilled output to size-check.
            html: The original markup.
        """
        if self._max_size is not None and len(distilled_html) > self._max_size:
            # No safe way to cut HTML mid-stream without breaking the structure.
            logger.warning(
                (
                    '%s output exceeds max_size (%s > %s). The tail of the page is cut off and '
                    'invisible to the LLM. Raise `max_size` or set `max_json_len`.'
                ),
                type(self).__name__,
                len(distilled_html),
                self._max_size,
            )
            return distilled_html[: self._max_size] + _TRUNCATION_MARKER

        return distilled_html
