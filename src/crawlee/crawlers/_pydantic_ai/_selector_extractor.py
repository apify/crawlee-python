from __future__ import annotations

import asyncio
import hashlib
import itertools
import json
import logging
import re
import types
from collections import defaultdict
from contextlib import AsyncExitStack
from enum import Enum
from functools import lru_cache
from logging import getLogger
from typing import TYPE_CHECKING, Annotated, Literal, Union, get_args, get_origin

from cssselect import SelectorError
from pydantic import BaseModel, BeforeValidator, Field, PrivateAttr, ValidationError
from pydantic_ai import Agent, ModelRetry
from pydantic_ai.exceptions import UnexpectedModelBehavior
from pydantic_ai.usage import RunUsage

from crawlee._utils.context import ensure_context
from crawlee._utils.docs import docs_group
from crawlee._utils.log import LoggerOnce
from crawlee._utils.recoverable_state import RecoverableState
from crawlee.crawlers._parsel._utils import html_to_text

from ._base_extractor import BasePydanticAiHtmlExtractor
from ._prompts import _SELECTOR_INSTRUCTIONS
from ._skeleton_distiller import PydanticAiSkeletonDistiller

if TYPE_CHECKING:
    from types import TracebackType
    from typing import Any, Self

    from parsel import Selector
    from pydantic.fields import FieldInfo
    from pydantic_ai.models import Model
    from pydantic_ai.usage import UsageLimits

    from ._types import IPydanticAiHtmlDistiller, IPydanticAiHtmlExtractor, PydanticAiUsageStats, TSchema

logger = getLogger(__name__)

# Matches a value pseudo-element (`::text` or `::attr(name)`) at the end of a selector.
_LEAF_PSEUDO_RE = re.compile(r'::(?:text|attr\([^()]*\))\s*$')

# Matches the `::attr(name)` pseudo-element at the end of a selector.
_ATTR_PSEUDO_RE = re.compile(r'::attr\([^()]*\)\s*$')


class _BlankText(str):
    """The empty string for a required field whose selector matches only blank text. An empty attribute is a value."""

    __slots__ = ()


class _NamedSelector(BaseModel):
    """The selector of one item field, as the model returns it."""

    name: str = Field(description='Name of the schema field.')
    selector: str = Field(
        description=(
            'Parsel CSS selector. For data fields it ends with ::text for a short value or with ::attr(...) for an '
            'attribute. Without them, a data field gets the whole text of every matched element, so for a longer '
            'text, such as an article body, it selects the element that holds all of it, or its parts when there is '
            'no such element. For item-group fields it is a container selector matching every item element, '
            'without ::text or ::attr.'
        )
    )


class _NamedFieldSelector(_NamedSelector):
    """The selector of one schema field, as the model returns it."""

    fields: list[_NamedSelector] | None = Field(
        default=None,
        description=(
            'Sub-selectors for the item fields. Set only for item-group fields. '
            'Each one is written relative to one item container.'
        ),
    )


def _index_by_name(value: Any) -> Any:
    """Turn a list of named selectors into a mapping. The persisted cache already holds a mapping."""
    if not isinstance(value, list):
        return value
    named_selectors = [_NamedFieldSelector.model_validate(item) for item in value]
    return {named.name: named.model_dump(exclude={'name'}) for named in named_selectors}


class FieldSelector(BaseModel):
    """One node of a selector map. It is a leaf selector or an item group. It mirrors the user schema shape."""

    selector: str
    fields: Annotated[dict[str, FieldSelector] | None, BeforeValidator(_index_by_name)] = None


# The docstrings of this class and of the two named selector classes reach the model as schema descriptions.
class SelectorMap(BaseModel):
    """LLM output for `PydanticAiSelectorExtractor`. A tree of Parsel CSS selectors that mirrors the user schema."""

    # The model returns lists of named selectors. Native structured output doesn't support an object with free-form
    # keys, so the model could only return an empty one.
    selectors: Annotated[
        dict[str, FieldSelector],
        BeforeValidator(_index_by_name, json_schema_input_type=list[_NamedFieldSelector]),
    ] = Field(
        description=(
            'One entry per schema field. A leaf field has one selector. '
            'An item-group field has a container selector with sub-selectors.'
        )
    )

    # The tag and class names of the pages on which the model confirmed this map. Kept in memory only.
    _known_markup: set[str] = PrivateAttr(default_factory=set)
    # When this map was last used in this run. The least recently used one is evicted first. Kept in memory only.
    _last_used: int = PrivateAttr(default=0)


class SelectorCacheState(BaseModel):
    """Persisted selector cache of one `PydanticAiSelectorExtractor`.

    Each key is a `(schema, scope, cache_tag)` digest. Each value is the list
    of selector maps learned for that bucket, one per markup variant.
    """

    selectors: dict[str, list[SelectorMap]] = Field(default_factory=dict)


class _FieldKind(Enum):
    """The selector-mapping shape of a single schema field."""

    LEAF = 'leaf'
    """A scalar value extracted by one leaf selector."""

    LIST_SCALAR = 'list_scalar'
    """A list or set of scalars extracted by one leaf selector matching many nodes."""

    LIST_MODEL = 'list_model'
    """A list of items. Maps to a container selector plus relative sub-selectors."""

    NESTED_MODEL = 'nested_model'
    """A single nested model. Maps to a container selector plus relative sub-selectors."""

    LIST_UNION = 'list_union'
    """Unsupported: a list of a union type (a match cannot pick a member)."""

    LIST_OF_LISTS = 'list_of_lists'
    """Unsupported: a list nested inside a list."""

    MAPPING = 'mapping'
    """Unsupported: a `dict`-typed field."""

    UNSUPPORTED = 'unsupported'
    """Unsupported: any other parametrized annotation (tuple, set, ...)."""


@lru_cache(maxsize=128)
def _unwrap_optional(annotation: Any) -> Any:
    """Return `X` for `X | None`, the annotation unchanged otherwise."""
    origin = get_origin(annotation)
    if origin is Union or origin is types.UnionType:
        args = [a for a in get_args(annotation) if a is not type(None)]
        if len(args) == 1:
            return args[0]
    return annotation


@lru_cache(maxsize=128)
def _is_union(annotation: Any) -> bool:
    """Return whether `annotation` is a non-Optional union."""
    origin = get_origin(annotation)
    return origin is Union or origin is types.UnionType


@lru_cache(maxsize=128)
def _is_nullable(annotation: Any) -> bool:
    """Return whether `annotation` admits `None` (e.g. `X | None`)."""
    origin = get_origin(annotation)
    if origin is Union or origin is types.UnionType:
        return any(arg is type(None) for arg in get_args(annotation))
    return False


def _field_is_optional(info: FieldInfo) -> bool:
    """Return whether a field's selector may be omitted."""
    return not info.is_required() or _is_nullable(info.annotation)


@lru_cache(maxsize=128)
def _classify_field(annotation: Any) -> tuple[_FieldKind, type[BaseModel] | None]:
    """Classify a field annotation into its selector-mapping shape.

    Single source of truth for the field-shape introspection shared by the capability gate, the prompt renderer
    and the selector applier. Optional wrappers (`X | None`) are stripped first, so `str | None` is a leaf and
    `list[Item] | None` is a list of models.

    Args:
        annotation: The raw field annotation, possibly `Optional`.
    """
    annotation = _unwrap_optional(annotation)
    origin = get_origin(annotation)

    if origin in (list, set):
        args = get_args(annotation)
        item = _unwrap_optional(args[0]) if args else str
        # `list[A | B]` is ambiguous: a match can't be tied to a specific union member, so treat it as unsupported.
        if _is_union(item):
            return _FieldKind.LIST_UNION, None
        if isinstance(item, type) and issubclass(item, BaseModel):
            return _FieldKind.LIST_MODEL, item
        if get_origin(item) in (list, set):
            return _FieldKind.LIST_OF_LISTS, None
        return _FieldKind.LIST_SCALAR, None
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return _FieldKind.NESTED_MODEL, annotation
    if origin is dict:
        return _FieldKind.MAPPING, None
    # A `Literal` constrains a value to a fixed set. It is extracted as a leaf string and validated by Pydantic.
    if origin is Literal:
        return _FieldKind.LEAF, None
    if origin is not None:
        return _FieldKind.UNSUPPORTED, None
    return _FieldKind.LEAF, None


def _is_omittable(info: FieldInfo) -> bool:
    """Return whether a required field is a list, a set or a nested item, which can be empty when the page lacks it."""
    kind, _ = _classify_field(info.annotation)
    return kind is not _FieldKind.LEAF and not _field_is_optional(info)


def _has_value(raw: Any) -> bool:
    """Return whether an extracted value, or any value nested in it, is neither missing nor a blank text."""
    if isinstance(raw, dict):
        return any(_has_value(value) for value in raw.values())
    if isinstance(raw, list):
        return any(_has_value(value) for value in raw)
    return raw is not None and not isinstance(raw, _BlankText)


def _covers_required_fields(items: list[dict[str, Any]], schema: type[BaseModel], *, allow_empty: bool) -> bool:
    """Return whether each required field of `schema` has a value in at least one of the raw `items`.

    With `allow_empty`, the fields that the model may omit need no value.
    """
    for name, info in schema.model_fields.items():
        kind, inner = _classify_field(info.annotation)
        values = [item[name] for item in items if item.get(name) is not None]

        needs_value = not _field_is_optional(info) and not (allow_empty and _is_omittable(info))
        if needs_value and not _has_value(values):
            return False

        if inner is None:
            continue
        if kind is _FieldKind.LIST_MODEL:
            values = [item for value in values for item in value]
        if values and not _covers_required_fields(values, inner, allow_empty=allow_empty):
            return False
    return True


def _markup_names(selector: Selector) -> set[str]:
    """Return the names of all tags and classes under `selector`."""
    names: set[str] = set()
    if isinstance(selector.root, str):  # a scope that ends with `::text` or `::attr(...)`
        return names
    for element in selector.root.iter('*'):
        names.add(element.tag)
        names.update(f'.{name}' for name in element.get('class', '').split())
    return names


@lru_cache(maxsize=128)
def _schema_shape(schema: type[BaseModel]) -> tuple[Any, ...]:
    """Return the selector-relevant shape: `((name, kind, is_optional, inner_shape_or_None), ...)` in declaration order.

    A map learned for an optional field can lack its selector, so it doesn't suit a schema that requires the field.
    """
    shape: list[Any] = []
    for field_name, field_info in schema.model_fields.items():
        kind, inner_model = _classify_field(field_info.annotation)
        is_optional = _field_is_optional(field_info)
        if inner_model is None:
            shape.append((field_name, kind.value, is_optional, None))
            continue
        inner_shape = tuple(
            (inner_name, _classify_field(inner_info.annotation)[0].value, _field_is_optional(inner_info))
            for inner_name, inner_info in inner_model.model_fields.items()
        )
        shape.append((field_name, kind.value, is_optional, inner_shape))
    return tuple(shape)


@lru_cache(maxsize=128)
def _build_cache_digest(schema: type[BaseModel], scope: str | None, cache_tag: str | None) -> str:
    """Build the digest identifying a `(schema, scope, cache_tag)` bucket.

    Scope and tag are part of the identity. The same schema extracted from a different region or page kind gets
    its own selector bucket.
    """
    return hashlib.sha256(
        json.dumps(_schema_shape(schema)).encode()
        + b'\x00'
        + (scope or '').encode()
        + b'\x00'
        + (cache_tag or '').encode()
    ).hexdigest()[:16]


@lru_cache(maxsize=128)
def _unsupported_schema_reason(schema: type[BaseModel], depth: int = 0) -> str | None:
    """Return why `schema` cannot be served by cached selectors, or `None`.

    Supported shapes are scalar leaves, lists of scalars, lists of models with leaf-only fields, and single
    nested models with leaf-only fields. Run before generation to avoid spending LLM retries on an impossible
    schema.

    Args:
        schema: The schema to check.
        depth: Current recursion depth.
    """
    for name, info in schema.model_fields.items():
        kind, model = _classify_field(info.annotation)

        if kind is _FieldKind.LIST_UNION:
            return f'field {name!r} is a list of a union type'
        if kind is _FieldKind.LIST_OF_LISTS:
            return f'field {name!r} is a list of lists'
        if kind is _FieldKind.MAPPING:
            return f'field {name!r} is a mapping'
        if kind is _FieldKind.UNSUPPORTED:
            return f'field {name!r} has an unsupported annotation {info.annotation!r}'

        if kind in (_FieldKind.LIST_MODEL, _FieldKind.NESTED_MODEL) and model is not None:
            if depth >= 1:
                noun = 'item lists' if kind is _FieldKind.LIST_MODEL else 'models'
                return f'field {name!r} nests {noun} deeper than one level'
            reason = _unsupported_schema_reason(model, depth + 1)
            if reason is not None:
                return reason
    return None


@docs_group('Other')
class PydanticAiSelectorExtractor(BasePydanticAiHtmlExtractor):
    """Extractor that learns reusable CSS selectors and reuses them for free.

    On each call it first tries the cached selector maps and extracts with no LLM call when one fits. A map fits when
    the data it finds is valid for the schema and has a value for every required field that doesn't accept `None`, lists
    and nested items included, and for at least one field overall. A required field of an item needs a value in at least
    one of the items. On a miss the extractor asks the model for a new map, validates it against the live page, and
    caches it. A bucket keeps several maps, so A/B-tested markup variants can coexist.

    A page can lack a required list or nested item. When the model finds no content for it, the field is empty and the
    map isn't cached. A cached map that finds the rest of the data can serve later pages without the field, with no LLM
    call, unless the page has a tag or a class that is new for this map in the current run. For such a page the model is
    asked again, and the map learns the new tags and classes if it finds the same data.

    A default hides a change of the markup. When the selector of a field with a default stops matching, the field gets
    the default and the model isn't asked.

    The cache is a `RecoverableState` persisted to a `KeyValueStore`. It loads when the extractor is first entered
    with `async with` and is saved when it's exited, so `extract` needs an entered extractor.

    With a `fallback` extractor, unsupported schemas and generation failures degrade to it. Infrastructure errors
    such as credentials, HTTP, and usage limits propagate.

    See the `IPydanticAiHtmlExtractor` protocol for the common extractor interface, and `PydanticAiDirectExtractor` for
    a per-page variant with no selector cache.

    ### Usage

    ```python
    from pydantic import BaseModel
    from pydantic_ai.models.openai import OpenAIChatModel
    from pydantic_ai.providers.openai import OpenAIProvider

    from crawlee.crawlers import PydanticAiDirectExtractor, PydanticAiSelectorExtractor


    class Product(BaseModel):
        name: str
        price: str | None


    model = OpenAIChatModel('gpt-5.4-nano', provider=OpenAIProvider(api_key='...'))
    extractor = PydanticAiSelectorExtractor(model=model, fallback=PydanticAiDirectExtractor(model=model))

    async with extractor:
        product = await extractor.extract('<html>...</html>', Product, cache_tag='product')
    ```
    """

    _MAX_RENDER_DEPTH = 5
    """Hard cap on `_format_fields` recursion depth."""

    _MAX_WAITING_GENERATIONS = 2
    """How many calls per bucket may generate selectors at once after waiting for another generation."""

    def __init__(
        self,
        model: str | Model,
        *,
        kvs_cache_key: str | None = None,
        distiller: IPydanticAiHtmlDistiller | None = None,
        instructions: str = _SELECTOR_INSTRUCTIONS,
        retries: int = 3,
        max_variants: int = 5,
        fallback: IPydanticAiHtmlExtractor | None = None,
        usage_limits: UsageLimits | None = None,
        persistence: bool = True,
    ) -> None:
        """Initialize a new instance.

        Args:
            model: A provider-prefixed name (e.g. `'openai:gpt-5.4-nano'`) or a pydantic-ai `Model`.
            kvs_cache_key: Name of the `KeyValueStore` record holding the selector cache. Defaults to
                `'CRAWLEE_AI_SELECTORS'`.
            distiller: The HTML distiller shaping the LLM input. Defaults to `PydanticAiSkeletonDistiller`.
            instructions: Base selector-generation instructions. The distiller's prompt notes are appended
                automatically.
            retries: How many times the model may fix failing selectors within one generation.
            max_variants: Cap on cached selector maps per bucket.
            fallback: Extractor to degrade to when generation fails or the schema shape is unsupported. The selector
                extractor enters and exits it together with itself, so don't enter it yourself.
            usage_limits: Optional pydantic-ai `UsageLimits` applied to every generation run.
            persistence: Whether the selector cache is persisted. Disable for ephemeral runs or tests.
        """
        if max_variants < 1:
            raise ValueError('max_variants must be at least 1, so each bucket can keep one selector map.')

        super().__init__(
            model,
            distiller=distiller or PydanticAiSkeletonDistiller(),
            instructions=instructions,
            usage_limits=usage_limits,
        )
        self._retries = retries
        self._max_variants = max_variants
        self._fallback = fallback
        self._persistence = persistence
        self._exit_stack = AsyncExitStack()

        self._selector_cache: RecoverableState[SelectorCacheState] = RecoverableState(
            default_state=SelectorCacheState(),
            persist_state_key=kvs_cache_key or 'CRAWLEE_AI_SELECTORS',
            persistence_enabled=persistence,
            logger=logger,
        )
        self._locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._waiting_slots: defaultdict[str, asyncio.Semaphore] = defaultdict(
            lambda: asyncio.Semaphore(self._MAX_WAITING_GENERATIONS)
        )
        self._use_counter = itertools.count(1)
        self._logger_once = LoggerOnce(logger)

    def set_ai_usage(self, value: PydanticAiUsageStats) -> None:
        """Adopt `value` and, while the extractor is entered, share it with the fallback chain."""
        super().set_ai_usage(value)
        if self.active:
            self._share_usage_with_fallback()

    def _share_usage_with_fallback(self) -> None:
        """Make the fallback chain accumulate into this extractor's `ai_usage`."""
        if self._fallback is not None:
            self._fallback.set_ai_usage(self._ai_usage)

    async def __aenter__(self) -> Self:
        """Enter the fallback chain and initialize the selector cache.

        Raises:
            RuntimeError: If the extractor or its fallback is already active.
        """
        await super().__aenter__()

        async with AsyncExitStack() as stack:
            stack.push_async_callback(super().__aexit__, None, None, None)

            if self._fallback is not None:
                await stack.enter_async_context(self._fallback)
                # Shared after a successful entry, so the fallback counts into whichever extractor holds it.
                self._share_usage_with_fallback()

            await self._selector_cache.initialize()
            stack.push_async_callback(self._selector_cache.teardown)
            self._exit_stack = stack.pop_all()

        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        """Persist the selector cache one final time, detach from events, and exit the fallback chain.

        Raises:
            RuntimeError: If the extractor is not active.
        """
        if not self.active:
            raise RuntimeError(f'The {type(self).__name__} is not active.')

        await self._exit_stack.__aexit__(exc_type, exc_value, exc_traceback)

    @ensure_context
    async def extract(
        self,
        content: str | Selector,
        schema: type[TSchema],
        *,
        scope: str | None = None,
        cache_tag: str | None = None,
        additional_instructions: str | None = None,
    ) -> TSchema:
        """Extract `schema` from `content` using cached or freshly generated selectors.

        Args:
            content: Raw HTML or a parsed Parsel `Selector`.
            schema: The Pydantic model describing the desired output.
            scope: Optional CSS selector restricting extraction to the first matching subtree.
            cache_tag: Optional tag identifying the page kind. Selectors are cached per `(schema, scope, cache_tag)`.
                A shared tag (the `None` default) buckets unlike pages together, overflowing the cache fast.
            additional_instructions: Extra instructions appended for this call only.

        Raises:
            RuntimeError: If the extractor isn't entered with `async with`.
            ValueError: When the schema shape is unsupported and no fallback is configured, or when `scope` matches
                nothing.
        """
        selector = self._as_selector(content)

        if scope is not None:
            # Everything below runs against this subtree, so generated selectors cannot match content outside the scope.
            selector = self._resolve_scope(selector, scope)

        # Reject unsupported schema shapes before any cache or LLM work.
        reason = _unsupported_schema_reason(schema)
        if reason is not None:
            if self._fallback is not None:
                logger.info(
                    'Schema %s is not supported by cached selectors (%s). Delegating to the fallback extractor.',
                    schema.__name__,
                    reason,
                )
                return await self._delegate_to_fallback(selector, schema, cache_tag, additional_instructions)
            raise ValueError(
                f'PydanticAiSelectorExtractor does not support this schema shape: {reason}. '
                'Configure a fallback extractor or use PydanticAiDirectExtractor for it.'
            )

        cache_digest = _build_cache_digest(schema, scope, cache_tag)
        variants = self._selector_cache.current_value.selectors.setdefault(cache_digest, [])

        extracted = self._extract_from_cache(variants, selector, schema)
        if extracted is not None:
            logger.debug('Cache hit for %s (tag=%r); extracted with no model call.', schema.__name__, cache_tag)
            return extracted

        lock = self._locks[cache_digest]
        waited = lock.locked()
        try:
            async with lock:
                # A concurrent miss may have generated selectors while we waited for the lock, so check the cache again.
                extracted = self._extract_from_cache(variants, selector, schema)
                if extracted is not None:
                    logger.debug('Cache hit for %s (tag=%r) after waiting on the lock.', schema.__name__, cache_tag)
                    return extracted
                if not waited:
                    return await self._extract_with_new_selectors(
                        variants,
                        selector,
                        schema,
                        cache_tag=cache_tag,
                        additional_instructions=additional_instructions,
                    )
            # The generation we waited for left no selectors that fit this page. A few slots keep such pages from
            # queueing for one model call after another, and from all calling the model at once for the same markup.
            async with self._waiting_slots[cache_digest]:
                extracted = self._extract_from_cache(variants, selector, schema)
                if extracted is not None:
                    logger.debug('Cache hit for %s (tag=%r) after waiting for a slot.', schema.__name__, cache_tag)
                    return extracted
                return await self._extract_with_new_selectors(
                    variants,
                    selector,
                    schema,
                    cache_tag=cache_tag,
                    additional_instructions=additional_instructions,
                )
        except UnexpectedModelBehavior:
            if self._fallback is None:
                raise
            logger.info(
                'Selector generation failed for %s (tag=%r). Delegating to the fallback extractor.',
                schema.__name__,
                cache_tag,
            )
        return await self._delegate_to_fallback(selector, schema, cache_tag, additional_instructions)

    def _extract_from_cache(
        self,
        variants: list[SelectorMap],
        selector: Selector,
        schema: type[TSchema],
    ) -> TSchema | None:
        """Extract with a cached selector map, or return `None` when the model has to be asked.

        A page without a required list or item looks like one with changed markup or another layout. A map serves it
        only when the map is known to suit all tags and classes of the page.
        """
        extracted = self._try_cached_variants(variants, selector, schema)
        if extracted is not None:
            return extracted

        page_markup = _markup_names(selector)
        suitable = [variant for variant in variants if page_markup <= variant._known_markup]  # noqa: SLF001
        extracted = self._try_cached_variants(suitable, selector, schema, allow_empty=True)
        if extracted is not None:
            logger.debug(
                'The page has no value for a required list or item of %s and no new markup, so the field stays empty.',
                schema.__name__,
            )
        return extracted

    async def _extract_with_new_selectors(
        self,
        variants: list[SelectorMap],
        selector: Selector,
        schema: type[TSchema],
        *,
        cache_tag: str | None,
        additional_instructions: str | None,
    ) -> TSchema:
        """Generate a selector map for the page, extract with it, and add it to `variants` when it covers the page."""
        logger.debug('Cache miss for %s (tag=%r); generating selectors.', schema.__name__, cache_tag)
        selector_map = await self._generate_selectors(selector, schema, additional_instructions)

        raw = self._apply_fields(selector_map.selectors, selector, schema)
        # Checked before the validation, since a `before` validator of the schema can change `raw` in place.
        is_covered = self._is_page_covered(raw, schema)
        if not is_covered:
            self._confirm_cached_variant(variants, raw, selector, schema)
        extracted = schema.model_validate(raw, by_name=True)
        if not is_covered:
            self._logger_once.log(
                'The page has no value for a required field of %s (tag=%r), or for any of its fields, so its selectors '
                'are not cached. More such pages can cost a model call each.',
                schema.__name__,
                cache_tag,
                key=f'{schema.__module__}.{schema.__qualname__}:{cache_tag}',
                level=logging.WARNING,
            )
            return extracted

        # A concurrent call may have cached selectors that fit this page. A second map for the same markup would push
        # out the other variants.
        if self._try_cached_variants(variants, selector, schema) is None:
            variants.append(selector_map)
            selector_map._known_markup = _markup_names(selector)  # noqa: SLF001
            selector_map._last_used = next(self._use_counter)  # noqa: SLF001
            # `variants` is a live reference into the cached state, so trim it in place. Reassigning would shadow it
            # instead of updating the cache.
            while len(variants) > self._max_variants:
                evicted = min(variants, key=lambda variant: variant._last_used)  # noqa: SLF001
                variants.remove(evicted)

            logger.debug(
                'Cached new selectors for %s (tag=%r); %s variant(s) in bucket.',
                schema.__name__,
                cache_tag,
                len(variants),
            )
        return extracted

    def _confirm_cached_variant(
        self,
        variants: list[SelectorMap],
        raw: dict[str, Any],
        selector: Selector,
        schema: type[BaseModel],
    ) -> None:
        """Add the markup of the page to the cached map that finds the same data as the model's answer `raw`.

        A map of another layout can find a value for every required scalar too, only a wrong one. When several maps
        find the same data, the one that finds the most fields gets the markup.
        """
        best_map: SelectorMap | None = None
        best_count = -1
        for variant in variants:
            try:
                cached_raw = self._apply_fields(variant.selectors, selector, schema)
            except (ValueError, SelectorError):
                continue
            # Such a map can't serve the page, for example when it finds an optional item without its required field.
            if not self._is_page_covered(cached_raw, schema, allow_empty=True):
                continue
            count = sum(_has_value(value) for value in cached_raw.values())
            if count > best_count and self._is_same_data(cached_raw, raw, schema):
                best_map, best_count = variant, count

        if best_map is not None:
            best_map._known_markup |= _markup_names(selector)  # noqa: SLF001

    @staticmethod
    def _is_same_data(cached_raw: dict[str, Any], raw: dict[str, Any], schema: type[BaseModel]) -> bool:
        """Return whether a cached map finds the same data as the model's answer, except for missing optional fields.

        Items have to be the same in full, their optional fields included.
        """
        for name, info in schema.model_fields.items():
            cached_value = cached_raw.get(name)
            is_missing_optional = _field_is_optional(info) and not _has_value(cached_value)
            if cached_value != raw.get(name) and not is_missing_optional:
                return False
        return True

    async def _delegate_to_fallback(
        self,
        selector: Selector,
        schema: type[TSchema],
        cache_tag: str | None,
        additional_instructions: str | None,
    ) -> TSchema:
        if self._fallback is None:
            raise RuntimeError('Cannot delegate to a fallback extractor because none is configured.')
        # The scope was already applied to `selector`, so the fallback gets the subtree and no scope.
        return await self._fallback.extract(
            selector,
            schema,
            cache_tag=cache_tag,
            additional_instructions=additional_instructions,
        )

    def _try_cached_variants(
        self,
        variants: list[SelectorMap],
        selector: Selector,
        schema: type[TSchema],
        *,
        allow_empty: bool = False,
    ) -> TSchema | None:
        """Extract with the cached map that finds the most required fields, or return `None` when no map fits.

        On a tie the map learned first wins, so a map learned on an unusual page doesn't replace a proven one. With
        `allow_empty`, tied maps that find different required scalars belong to different layouts, so none of them fits.

        Args:
            variants: The cached selector maps, in the order in which they were learned.
            selector: The page.
            schema: The Pydantic model describing the desired output.
            allow_empty: Whether a map also fits when it finds no value for a required list or item.
        """
        required = {name: info for name, info in schema.model_fields.items() if not _field_is_optional(info)}
        scalar_names = [name for name, info in required.items() if not _is_omittable(info)]
        best: TSchema | None = None
        best_map: SelectorMap | None = None
        best_count = -1
        best_scalars: list[Any] = []
        is_ambiguous = False
        for selector_map in variants:
            try:
                raw = self._apply_fields(selector_map.selectors, selector, schema)
                if not self._is_page_covered(raw, schema, allow_empty=allow_empty):
                    continue
                count = sum(_has_value(raw.get(name)) for name in required)
                scalars = [raw.get(name) for name in scalar_names]
                extracted = schema.model_validate(raw, by_name=True)
            except (ValidationError, ValueError, SelectorError):
                continue  # belongs to a different template variant or is malformed

            if count > best_count:
                best, best_map, best_count, best_scalars = extracted, selector_map, count, scalars
                is_ambiguous = False
            elif count == best_count and scalars != best_scalars:
                is_ambiguous = True
            if not allow_empty:
                break  # the map finds every required field

        if best_map is None or is_ambiguous:
            return None
        best_map._last_used = next(self._use_counter)  # noqa: SLF001
        return best

    @staticmethod
    def _is_page_covered(raw: dict[str, Any], schema: type[BaseModel], *, allow_empty: bool = False) -> bool:
        """Return whether `raw` has a value for every required field and for at least one field overall.

        Validation alone accepts an empty list for a required field, and an empty page for a schema with only optional
        fields. With `allow_empty`, required lists and items need no value.
        """
        return _has_value(raw) and _covers_required_fields([raw], schema, allow_empty=allow_empty)

    async def _generate_selectors(
        self,
        selector: Selector,
        schema: type[TSchema],
        additional_instructions: str | None,
    ) -> SelectorMap:
        agent: Agent[None, SelectorMap] = Agent(
            self._model,
            output_type=SelectorMap,
            instructions=self._base_instructions,
            retries=self._retries,
        )

        @agent.output_validator
        def _validate(plan: SelectorMap) -> SelectorMap:
            self._check_fields_covered(plan, schema)
            self._check_selectors_compile_and_match(plan, selector, schema)
            self._check_apply_succeeds(plan, selector, schema)
            return plan

        skeleton = await asyncio.to_thread(self._distiller.distill, selector.get())
        # The output type is `SelectorMap`, so the user schema never reaches the model through a tool. The prompt
        # spells it out instead, paid once per markup variant.
        prompt = f'Fields to extract:\n{self._format_fields(schema)}\n\nPage skeleton:\n{skeleton}'

        run_usage = RunUsage()
        try:
            result = await agent.run(
                prompt,
                instructions=additional_instructions,
                usage_limits=self._usage_limits,
                usage=run_usage,
            )
        finally:
            self._ai_usage.add(run_usage)

        logger.debug(
            'Selector generation for %s used %s request(s), %s input + %s output tokens.',
            schema.__name__,
            run_usage.requests,
            run_usage.input_tokens,
            run_usage.output_tokens,
        )
        return result.output

    @staticmethod
    def _check_fields_covered(plan: SelectorMap, schema: type[BaseModel]) -> None:
        """Raise `ModelRetry` when the plan misses a required schema field.

        A required list or item may be missing, which is how the model says that the page has none.
        """
        missing = [
            name
            for name, info in schema.model_fields.items()
            if name not in plan.selectors and not _field_is_optional(info) and not _is_omittable(info)
        ]
        if missing:
            raise ModelRetry(f'No selector provided for required fields: {missing}')

    @staticmethod
    def _is_leaf_selector_form(selector: str) -> bool:
        """Whether a selector targets a value (ends with `::text` or `::attr(...)`)."""
        return _LEAF_PSEUDO_RE.search(selector) is not None

    @staticmethod
    def _check_selector_compiles(field: str, css: str, scope: Selector) -> None:
        """Raise `ModelRetry` when `css` is not a valid Parsel CSS selector."""
        try:
            scope.css(css)
        except (SelectorError, ValueError) as exc:
            raise ModelRetry(
                f'The selector for field {field} is not valid Parsel CSS ({exc}). Use plain CSS, optionally ending '
                'with ::text or ::attr(...). Sub-selectors must be RELATIVE to one item container.'
            ) from exc

    def _check_selectors_compile_and_match(
        self, plan: SelectorMap, selector: Selector, schema: type[BaseModel]
    ) -> None:
        """Raise `ModelRetry` on invalid CSS, wrong container form, or no matches.

        A selector matching nothing is rejected here so a useless map is not cached. Optional fields are exempt:
        their content may be genuinely absent, so a missing or empty match is allowed for them. An item group that
        matches elements but no value in them is rejected, since the model can omit it.
        """
        empty: list[str] = []
        for name, info in schema.model_fields.items():
            field_selector = plan.selectors.get(name)
            if field_selector is None:
                continue
            self._check_selector_compiles(repr(name), field_selector.selector, selector)

            kind, inner = _classify_field(info.annotation)
            if inner is None:
                if not _field_is_optional(info) and not self._select_values(field_selector.selector, selector):
                    empty.append(name)
                continue

            # A container with ::text/::attr yields text nodes instead of elements, breaking `_apply_fields` on item
            # groups. Flag it so the model fixes the form, not a downstream symptom.
            if self._is_leaf_selector_form(field_selector.selector) or not field_selector.fields:
                raise ModelRetry(
                    f'Field {name!r} is an item group. Its container selector must select item ELEMENTS, so it must '
                    'not end with ::text or ::attr(...), and `fields` must hold a sub-selector for each item field, '
                    'relative to one item.'
                )
            matched = selector.css(field_selector.selector)
            if not matched:
                if not _field_is_optional(info):
                    empty.append(name)
                continue
            # Turns a vague "field required" error into a targeted "this relative selector matches nothing in an item".
            # Only the first match of a single nested item is extracted.
            items = matched if kind is _FieldKind.LIST_MODEL else matched[:1]
            has_value = False
            for sub_name, sub_info in inner.model_fields.items():
                sub = field_selector.fields.get(sub_name)
                if sub is None:
                    continue
                self._check_selector_compiles(f'{name!r}[].{sub_name!r}', sub.selector, items[0])
                if any(self._select_values(sub.selector, item) for item in items):
                    has_value = True
                elif not _field_is_optional(sub_info):
                    empty.append(f'{name}[].{sub_name}')
            if not has_value:
                empty.append(name)
        if empty:
            raise ModelRetry(
                f'Selectors found no value on this page for fields: {empty}. Anchor them to elements that actually '
                'exist in the document and hold the value, with ::attr(name) when it is in an attribute, or with '
                '::text when it is in a `title` element. If the page has no content for a list or item field, '
                'omit its selector instead of picking unrelated elements.'
            )

    def _check_apply_succeeds(
        self,
        plan: SelectorMap,
        selector: Selector,
        schema: type[BaseModel],
    ) -> None:
        """Raise `ModelRetry` when applying the plan produces schema-invalid data."""
        raw = self._apply_fields(plan.selectors, selector, schema)
        try:
            schema.model_validate(raw, by_name=True)
        except ValidationError as exc:
            failures = '; '.join(f'{".".join(map(str, error["loc"]))}: {error["msg"]}' for error in exc.errors())
            raise ModelRetry(
                f'Applying the selectors to the live page produced invalid data: {failures}. '
                'Adjust the failing selectors.'
            ) from exc

    def _apply_fields(
        self,
        fields: dict[str, FieldSelector],
        scope: Selector,
        schema: type[BaseModel],
    ) -> dict[str, Any]:
        """Apply one level of the selector tree relative to `scope`.

        Item-group fields recurse. A field with no value is left out, so its default applies or the validation reports
        it. The exceptions are required fields that have an empty value of their own: `None` for a nullable field, `[]`
        for a list, an item without values for a nested model, and an empty string for a selector that matches only
        blank text.
        """
        raw: dict[str, Any] = {}
        for name, info in schema.model_fields.items():
            field_selector = fields.get(name)
            value = None if field_selector is None else self._extract_field(field_selector, scope, info)
            if value is not None:
                raw[name] = value
            elif not info.is_required():
                continue
            elif _is_nullable(info.annotation):
                raw[name] = None
            elif _is_omittable(info):
                kind, inner = _classify_field(info.annotation)
                is_item = kind is _FieldKind.NESTED_MODEL and inner is not None
                raw[name] = self._apply_fields({}, scope, inner) if is_item else []
            elif field_selector is not None and scope.css(field_selector.selector):
                raw[name] = _BlankText()
        return raw

    def _extract_field(self, field_selector: FieldSelector, scope: Selector, info: FieldInfo) -> Any:
        """Return the raw value of one field, or `None` when its selector finds none."""
        kind, inner = _classify_field(info.annotation)

        if inner is not None:
            matched = scope.css(field_selector.selector)
            if kind is _FieldKind.NESTED_MODEL:
                matched = matched[:1]
            items = [self._apply_fields(field_selector.fields or {}, element, inner) for element in matched]
            # An element without values is a placeholder, such as `<li>No reviews yet</li>`. An optional field keeps it,
            # since its default would hide that the selector of a required item field stopped matching.
            if not items or (_is_omittable(info) and not _has_value(items)):
                return None
            return items if kind is _FieldKind.LIST_MODEL else items[0]

        values = self._select_values(field_selector.selector, scope)
        if not values:
            return None
        if kind is _FieldKind.LIST_SCALAR:
            return values
        if self._is_leaf_selector_form(field_selector.selector):
            return values[0]
        return '\n'.join(values)

    @staticmethod
    def _select_values(css: str, scope: Selector) -> list[str]:
        """Return the values a data selector finds in `scope`, without blank texts.

        A matched text node or attribute gives its own value. A matched element gives its whole text.
        """
        matched = scope.css(css)
        roots = {node.root for node in matched}
        # An empty attribute, such as `alt=""`, is a value.
        keep_blank = _ATTR_PSEUDO_RE.search(css) is not None

        values: list[str] = []
        for node in matched:
            if isinstance(node.root, str):
                value = node.root.strip()
                if value or keep_blank:
                    values.append(value)
            # The text of an element inside another matched one is already a part of the outer text.
            elif roots.isdisjoint(node.root.iterancestors()):
                # Whitespace is kept inside `<pre>`, and the element alone doesn't show that it was in one.
                source = f'<pre>{node.get()}</pre>' if node.xpath('ancestor::pre') else node.get()
                text = html_to_text(source)
                if text:
                    values.append(text)
        return values

    def _format_fields(self, schema: type[BaseModel]) -> str:
        """Render the schema fields as an indented text block for the prompt.

        The selector agent's output type is `SelectorMap`, so the user schema is invisible to the model. This spells
        out the field names, types, item-group structure, and descriptions.

        Args:
            schema: The Pydantic model whose fields to render.

        Raises:
            ValueError: When recursion exceeds `_MAX_RENDER_DEPTH`.
        """

        def render(model: type[BaseModel], indent: int) -> list[str]:
            if indent > self._MAX_RENDER_DEPTH:
                raise ValueError(f'Schema rendering exceeded depth {self._MAX_RENDER_DEPTH}')
            pad = '  ' * indent
            lines: list[str] = []
            for name, info in model.model_fields.items():
                description = f': {info.description}' if info.description else ''
                kind, inner = _classify_field(info.annotation)
                if kind is _FieldKind.LIST_MODEL and inner is not None:
                    lines.append(f'{pad}- {name} (list of items, each with:){description}')
                    lines.extend(render(inner, indent + 1))
                elif kind is _FieldKind.NESTED_MODEL and inner is not None:
                    lines.append(f'{pad}- {name} (item with:){description}')
                    lines.extend(render(inner, indent + 1))
                else:
                    annotation = _unwrap_optional(info.annotation)
                    type_name = annotation.__name__ if isinstance(annotation, type) else str(annotation)
                    lines.append(f'{pad}- {name} ({type_name}){description}')
            return lines

        return '\n'.join(render(schema, 0))
