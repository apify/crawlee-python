from __future__ import annotations

import asyncio
import hashlib
import json
import re
import types
from collections import defaultdict
from contextlib import AsyncExitStack
from enum import Enum
from functools import lru_cache
from logging import getLogger
from typing import TYPE_CHECKING, Literal, Union, cast, get_args, get_origin

from cssselect import SelectorError
from pydantic import BaseModel, Field, ValidationError
from pydantic_ai import Agent, ModelRetry
from pydantic_ai.exceptions import UnexpectedModelBehavior
from pydantic_ai.usage import RunUsage

from crawlee._utils.context import ensure_context
from crawlee._utils.docs import docs_group
from crawlee._utils.recoverable_state import RecoverableState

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

    from ._types import (
        PydanticAiHtmlDistillerInterface,
        PydanticAiHtmlExtractorInterface,
        PydanticAiUsageStats,
        TSchema,
    )

logger = getLogger(__name__)

# Matches a value pseudo-element (`::text` or `::attr(name)`) at the end of a selector.
_LEAF_PSEUDO_RE = re.compile(r'::(?:text|attr\([^()]*\))\s*$')


class FieldSelector(BaseModel):
    """One node of a selector map. It is a leaf selector or an item group. It mirrors the user schema shape."""

    selector: str = Field(
        description=(
            'Parsel CSS selector. For data fields it must end with ::text or ::attr(...). '
            'For item-group fields it is a container selector matching every item element, '
            'without ::text or ::attr.'
        )
    )
    fields: dict[str, FieldSelector] | None = Field(
        default=None,
        description=(
            'Sub-selectors for the item fields. Set only for item-group fields. '
            'Each one is written relative to one item container.'
        ),
    )


class SelectorMap(BaseModel):
    """LLM output for `PydanticAiSelectorExtractor`. A tree of Parsel CSS selectors that mirrors the user schema."""

    selectors: dict[str, FieldSelector] = Field(
        description=(
            'Maps each schema field name to its selector. A leaf field maps to one selector. '
            'An item-group field maps to a container selector with sub-selectors.'
        )
    )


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


@lru_cache(maxsize=128)
def _schema_shape(schema: type[BaseModel]) -> tuple[Any, ...]:
    """Return the selector-relevant shape: `((name, kind, inner_shape_or_None), ...)` in declaration order."""
    shape: list[Any] = []
    for field_name, field_info in schema.model_fields.items():
        kind, inner_model = _classify_field(field_info.annotation)
        if inner_model is None:
            shape.append((field_name, kind.value, None))
            continue
        inner_shape = tuple(
            (inner_name, _classify_field(inner_info.annotation)[0].value)
            for inner_name, inner_info in inner_model.model_fields.items()
        )
        shape.append((field_name, kind.value, inner_shape))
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

    On each call it first tries the cached selector maps and extracts with no LLM call when one fits. On a miss it
    asks the model for a new map, validates it against the live page, and caches it. A bucket keeps several maps,
    so A/B-tested markup variants can coexist.

    The cache is a `RecoverableState` persisted to a `KeyValueStore`. It loads when the extractor is first entered
    with `async with` and is saved when it's exited, so `extract` needs an entered extractor.

    With a `fallback` extractor, unsupported schemas and generation failures degrade to it. Infrastructure errors
    such as credentials, HTTP, and usage limits propagate.

    See the `PydanticAiHtmlExtractorInterface` protocol for the common extractor interface, and
    `PydanticAiDirectExtractor` for a per-page variant with no selector cache.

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

    def __init__(
        self,
        model: str | Model,
        *,
        kvs_cache_key: str | None = None,
        distiller: PydanticAiHtmlDistillerInterface | None = None,
        instructions: str = _SELECTOR_INSTRUCTIONS,
        retries: int = 3,
        max_variants: int = 5,
        fallback: PydanticAiHtmlExtractorInterface | None = None,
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

        extracted = self._try_cached_variants(variants, selector, schema)
        if extracted is not None:
            logger.debug('Cache hit for %s (tag=%r); extracted with no model call.', schema.__name__, cache_tag)
            return extracted

        async with self._locks[cache_digest]:
            # A concurrent miss may have generated selectors while we waited for the lock, so check the cache again.
            extracted = self._try_cached_variants(variants, selector, schema)
            if extracted is not None:
                logger.debug('Cache hit for %s (tag=%r) after waiting on the lock.', schema.__name__, cache_tag)
                return extracted

            logger.debug('Cache miss for %s (tag=%r); generating selectors.', schema.__name__, cache_tag)
            try:
                selector_map = await self._generate_selectors(selector, schema, additional_instructions)
            except UnexpectedModelBehavior:
                if self._fallback is not None:
                    logger.info(
                        'Selector generation failed for %s (tag=%r). Delegating to the fallback extractor.',
                        schema.__name__,
                        cache_tag,
                    )
                    return await self._delegate_to_fallback(selector, schema, cache_tag, additional_instructions)
                raise

            variants.insert(0, selector_map)
            # `variants` is a live reference into the cached state, so trim it in place. Reassigning would shadow it
            # instead of updating the cache.
            del variants[self._max_variants :]

            logger.debug(
                'Cached new selectors for %s (tag=%r); %s variant(s) in bucket.',
                schema.__name__,
                cache_tag,
                len(variants),
            )
            return self._apply_selectors(selector_map, selector, schema)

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
    ) -> TSchema | None:
        for index, selector_map in enumerate(variants):
            try:
                extracted = self._apply_selectors(selector_map, selector, schema)
            except (ValidationError, ValueError, SelectorError):
                continue  # belongs to a different template variant or is malformed
            if index > 0:
                # Move-to-front so this variant is tried first next time.
                variants.insert(0, variants.pop(index))
            return extracted
        return None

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
        """Raise `ModelRetry` when the plan misses a required schema field."""
        missing = [
            name
            for name, info in schema.model_fields.items()
            if name not in plan.selectors and not _field_is_optional(info)
        ]
        if missing:
            raise ModelRetry(f'No selector provided for required fields: {missing}')

    @staticmethod
    def _is_leaf_selector_form(selector: str) -> bool:
        """Whether a selector targets a value (ends with `::text` or `::attr(...)`)."""
        return _LEAF_PSEUDO_RE.search(selector) is not None

    def _check_selectors_compile_and_match(
        self, plan: SelectorMap, selector: Selector, schema: type[BaseModel]
    ) -> None:
        """Raise `ModelRetry` on invalid CSS, wrong selector form, or no matches.

        A selector matching nothing is rejected here so a useless map is not cached. Optional fields are exempt:
        their content may be genuinely absent, so a missing or empty match is allowed for them.
        """
        optional = {name for name, info in schema.model_fields.items() if _field_is_optional(info)}
        empty: list[str] = []
        for name, field_selector in plan.selectors.items():
            is_container = field_selector.fields is not None
            is_leaf_form = self._is_leaf_selector_form(field_selector.selector)
            # A container with ::text/::attr yields text nodes instead of elements, breaking `_apply_fields` on item
            # groups. A leaf without that form yields whole elements instead of a value. Flag both so the model
            # fixes the form, not a downstream symptom.
            if is_container and is_leaf_form:
                raise ModelRetry(
                    f'The container selector for field {name!r} must not end with ::text or ::attr(...); '
                    'that form is only for leaf fields. A container selects item ELEMENTS, and sub-selectors '
                    'extract leaves relative to each item.'
                )
            if not is_container and not is_leaf_form:
                raise ModelRetry(
                    f'The selector for leaf field {name!r} must end with ::text or ::attr(...) so it yields a '
                    'value, not an element. Append ::text for the element text or ::attr(name) for an attribute.'
                )
            try:
                matched = selector.css(field_selector.selector)
            except SelectorError as exc:
                raise ModelRetry(
                    f'The selector for field {name!r} is not valid Parsel CSS ({exc}). '
                    'Use plain CSS ending with ::text or ::attr(...).'
                ) from exc
            if not matched:
                if name not in optional:
                    empty.append(name)
                continue
            # Check sub-selectors against the first matched item. Cheap, and turns a vague "field required" error
            # into a targeted "this relative selector matches nothing in an item".
            for sub_name, sub in (field_selector.fields or {}).items():
                if not self._is_leaf_selector_form(sub.selector):
                    raise ModelRetry(
                        f'The selector for field {name!r}[].{sub_name!r} must end with ::text or ::attr(...); '
                        'sub-selectors extract leaf values relative to one item container.'
                    )
                try:
                    sub_matched = matched[0].css(sub.selector)
                except SelectorError as exc:
                    raise ModelRetry(
                        f'The selector for field {name!r}[].{sub_name!r} is not valid Parsel CSS ({exc}). '
                        'Use plain CSS ending with ::text or ::attr(...). '
                        'Sub-selectors must be RELATIVE to one item container.'
                    ) from exc
                if not sub_matched:
                    empty.append(f'{name}[].{sub_name}')
        if empty:
            raise ModelRetry(
                f'Selectors matched no elements on this page for fields: {empty}. '
                'Anchor them to elements that actually exist in the document.'
            )

    def _check_apply_succeeds(
        self,
        plan: SelectorMap,
        selector: Selector,
        schema: type[BaseModel],
    ) -> None:
        """Raise `ModelRetry` when applying the plan produces schema-invalid data."""
        try:
            self._apply_selectors(plan, selector, cast('type[TSchema]', schema))
        except ValidationError as exc:
            failures = '; '.join(f'{".".join(map(str, error["loc"]))}: {error["msg"]}' for error in exc.errors())
            raise ModelRetry(
                f'Applying the selectors to the live page produced invalid data: {failures}. '
                'Adjust the failing selectors.'
            ) from exc

    def _apply_selectors(
        self,
        plan: SelectorMap,
        selector: Selector,
        schema: type[TSchema],
    ) -> TSchema:
        """Run `plan` against `selector` and build a validated `schema` instance."""
        return schema.model_validate(self._apply_fields(plan.selectors, selector, schema), by_name=True)

    def _apply_fields(
        self,
        fields: dict[str, FieldSelector],
        scope: Selector,
        schema: type[BaseModel],
    ) -> dict[str, Any]:
        """Apply one level of the selector tree relative to `scope`.

        Item-group fields recurse. A field with no selector falls back to its default, or to `None` when nullable.
        """
        raw: dict[str, Any] = {}
        for name, info in schema.model_fields.items():
            field_selector = fields.get(name)
            if field_selector is None:
                # No selector: fill None for a nullable field, otherwise leave it out so its default applies.
                if info.is_required() and _is_nullable(info.annotation):
                    raw[name] = None
                continue
            kind, inner = _classify_field(info.annotation)

            if kind is _FieldKind.LIST_MODEL and inner is not None:
                raw[name] = [
                    self._apply_fields(field_selector.fields or {}, element, inner)
                    for element in scope.css(field_selector.selector)
                ]
            elif kind is _FieldKind.NESTED_MODEL and inner is not None:
                matched = scope.css(field_selector.selector)
                if matched:
                    raw[name] = self._apply_fields(field_selector.fields or {}, matched[0], inner)
                elif _is_nullable(info.annotation):
                    raw[name] = None  # nullable region absent on this page
                else:
                    raw[name] = {}  # required region absent: let the inner schema accept or reject `{}`
            elif kind is _FieldKind.LIST_SCALAR:
                raw[name] = [value.strip() for value in scope.css(field_selector.selector).getall()]
            else:
                value = scope.css(field_selector.selector).get()
                raw[name] = value.strip() if isinstance(value, str) else value
        return raw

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
