from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, TypeAlias, TypedDict

from crawlee._utils.docs import docs_group

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator
    from typing import NotRequired

    from bs4 import Tag
    from parsel import Selector

MicrodataValue: TypeAlias = 'str | MicrodataItem'
"""The value of a microdata property, either text or a nested item."""

# The attribute that holds the property value, by element name. Other elements use their text content.
_VALUE_ATTRIBUTES = {
    'meta': 'content',
    'audio': 'src',
    'embed': 'src',
    'iframe': 'src',
    'img': 'src',
    'source': 'src',
    'track': 'src',
    'video': 'src',
    'a': 'href',
    'area': 'href',
    'link': 'href',
    'object': 'data',
    'data': 'value',
    'meter': 'value',
}


@docs_group('Other')
class MicrodataItem(TypedDict):
    """A single microdata item extracted from a document."""

    type: NotRequired[list[str]]
    """Tokens of the item's `itemtype` attribute. Missing when the item has no type."""

    id: NotRequired[str]
    """The item's `itemid` attribute. Missing when the item has no ID."""

    properties: dict[str, MicrodataValue | list[MicrodataValue]]
    """Values keyed by `itemprop` name, a list where the property repeats."""


@docs_group('Functions')
def extract_microdata(source: str | Tag | Selector) -> list[MicrodataItem]:
    """Extract all microdata items, such as schema.org products or articles, from an HTML document.

    It follows the [microdata processing model](https://html.spec.whatwg.org/multipage/microdata.html). Text values are
    trimmed and their inner whitespace is collapsed. URL values are returned as they are in the document, not resolved
    against its base URL.

    Args:
        source: Raw HTML, a `BeautifulSoup` object or a Parsel `Selector`. Raw HTML needs the `parsel` or
            the `beautifulsoup` extra.

    Returns:
        The top-level items in document order. Nested items are the property values of their parent.
    """
    elements = _load_elements(source)

    elements_by_id: dict[str, _Element] = {}
    for element in elements:
        element_id = element.attributes.get('id')
        if element_id:
            # Browsers resolve a duplicate ID to its first element.
            elements_by_id.setdefault(element_id, element)

    return [
        _parse_item(element, elements_by_id, ancestors=[])
        for element in elements
        if 'itemscope' in element.attributes and 'itemprop' not in element.attributes
    ]


@dataclass(eq=False)
class _Element:
    """An HTML element, independent of the library that parsed it."""

    position: int
    """Position of the element in document order."""

    name: str
    attributes: dict[str, str]
    children: list[_Element | str] = field(default_factory=list)


def _load_elements(source: str | Tag | Selector) -> list[_Element]:
    """Convert the source to a flat list of its elements in document order."""
    try:
        from parsel import Selector  # noqa: PLC0415
    except ImportError:
        pass
    else:
        if isinstance(source, str):
            source = Selector(text=source, type='html')
        if isinstance(source, Selector):
            if not hasattr(source.root, 'iterchildren'):
                raise TypeError('The `Selector` must select an HTML element.')
            return _build_elements(source.root, _iter_lxml_children, _describe_lxml_element)

    try:
        from bs4 import BeautifulSoup, Tag  # noqa: PLC0415
    except ImportError:
        pass
    else:
        if isinstance(source, str):
            source = BeautifulSoup(source, features='lxml')
        if isinstance(source, Tag):
            return _build_elements(source, _iter_bs4_children, _describe_bs4_element)

    if isinstance(source, str):
        raise ImportError(  # noqa: TRY004
            "Extracting microdata from raw HTML needs the optional 'parsel' or 'beautifulsoup' extra, "
            "e.g. pip install 'crawlee[parsel]'"
        )
    raise TypeError('Source must be a string, a `BeautifulSoup` object or a Parsel `Selector`.')


def _build_elements(
    root: Any,
    iter_children: Callable[[Any], Iterable[Any]],
    describe: Callable[[Any], tuple[str, dict[str, str]]],
) -> list[_Element]:
    """Convert a parsed tree to a flat list of its elements in document order.

    The content of `<template>` is left out. Parsers keep it as child nodes, but in a browser it is an inert fragment
    outside of the document.
    """
    elements: list[_Element] = []
    pending: list[tuple[Any, _Element | None]] = [(root, None)]

    while pending:
        node, parent = pending.pop()

        if isinstance(node, str):
            if parent is not None:
                parent.children.append(str(node))
            continue

        name, attributes = describe(node)
        element = _Element(position=len(elements), name=name.lower(), attributes=attributes)
        elements.append(element)
        if parent is not None:
            parent.children.append(element)

        if element.name != 'template':
            children = list(iter_children(node))
            pending.extend((child, element) for child in reversed(children))

    return elements


def _iter_lxml_children(node: Any) -> Iterator[Any]:
    if node.text:
        yield node.text
    for child in node.iterchildren():
        # Comments and processing instructions have a function as their tag.
        if isinstance(child.tag, str):
            yield child
        if child.tail:
            yield child.tail


def _describe_lxml_element(node: Any) -> tuple[str, dict[str, str]]:
    return node.tag, dict(node.attrib)


def _iter_bs4_children(node: Tag) -> Iterator[Any]:
    from bs4.element import CData, PreformattedString  # noqa: PLC0415

    for child in node.children:
        # Comments, doctypes and processing instructions are preformatted strings, but not a part of the text.
        if isinstance(child, PreformattedString) and not isinstance(child, CData):
            continue
        yield child


def _describe_bs4_element(node: Tag) -> tuple[str, dict[str, str]]:
    # Attributes such as `class` are parsed to lists.
    attributes = {
        name: value if isinstance(value, str) else ' '.join(value or ()) for name, value in node.attrs.items()
    }
    return node.name, attributes


def _parse_item(element: _Element, elements_by_id: dict[str, _Element], ancestors: list[_Element]) -> MicrodataItem:
    item: MicrodataItem = {'properties': {}}

    # `itemref` can point back at an enclosing item, which the specification treats as an error.
    if element in ancestors:
        return item

    item_type = _unique_tokens(element.attributes.get('itemtype'))
    if item_type:
        item['type'] = item_type

    item_id = element.attributes.get('itemid', '').strip()
    if item_id:
        item['id'] = item_id

    for property_element in _find_property_elements(element, elements_by_id):
        value: MicrodataValue
        if 'itemscope' in property_element.attributes:
            value = _parse_item(property_element, elements_by_id, [*ancestors, element])
        else:
            value = _get_text_value(property_element)

        for name in _unique_tokens(property_element.attributes.get('itemprop')):
            _add_property(item['properties'], name, value)

    return item


def _find_property_elements(scope: _Element, elements_by_id: dict[str, _Element]) -> list[_Element]:
    """Find the elements with the properties of an item, in document order."""
    referenced = [elements_by_id.get(element_id) for element_id in _unique_tokens(scope.attributes.get('itemref'))]
    pending: list[_Element | str | None] = [*scope.children, *referenced]
    found: list[_Element] = []
    # A reference can point at an element that is already reached another way. Each one counts once.
    visited: set[int] = set()

    while pending:
        element = pending.pop()
        if not isinstance(element, _Element) or element.position in visited:
            continue
        visited.add(element.position)

        if 'itemprop' in element.attributes:
            found.append(element)

        # A nested item owns everything below it.
        if 'itemscope' not in element.attributes:
            pending.extend(element.children)

    return sorted(found, key=lambda element: element.position)


def _get_text_value(element: _Element) -> str:
    value_attribute = _VALUE_ATTRIBUTES.get(element.name)
    if value_attribute:
        return element.attributes.get(value_attribute, '')

    if element.name == 'time' and 'datetime' in element.attributes:
        return element.attributes['datetime']

    parts: list[str] = []
    pending: list[_Element | str] = [element]
    while pending:
        node = pending.pop()
        if isinstance(node, str):
            parts.append(node)
        else:
            pending.extend(reversed(node.children))

    return ' '.join(''.join(parts).split())


def _add_property(
    properties: dict[str, MicrodataValue | list[MicrodataValue]],
    name: str,
    value: MicrodataValue,
) -> None:
    if name not in properties:
        properties[name] = value
        return

    existing = properties[name]
    if isinstance(existing, list):
        existing.append(value)
    else:
        properties[name] = [existing, value]


def _unique_tokens(value: str | None) -> list[str]:
    """Split a space-separated attribute value to its unique tokens, in order."""
    return list(dict.fromkeys((value or '').split()))
