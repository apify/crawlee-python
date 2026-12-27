from __future__ import annotations

import asyncio
import json
import logging
from typing import TYPE_CHECKING, Literal
from unittest.mock import AsyncMock

import pytest
from pydantic import BaseModel, Field, create_model, model_validator
from pydantic_ai.exceptions import UnexpectedModelBehavior
from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart
from pydantic_ai.models.function import FunctionModel
from pydantic_ai.models.test import TestModel
from pydantic_ai.profiles import ModelProfile

from crawlee.crawlers import PydanticAiDirectExtractor, PydanticAiSelectorExtractor, PydanticAiUsageStats
from crawlee.storages import KeyValueStore

if TYPE_CHECKING:
    from collections.abc import Callable
    from typing import Any

    from pydantic_ai.messages import ModelMessage
    from pydantic_ai.models import Model
    from pydantic_ai.models.function import AgentInfo

    from crawlee.crawlers import IPydanticAiHtmlExtractor


class _Item(BaseModel):
    name: str


class _Posts(BaseModel):
    posts: list[_Item]


class _Nested(BaseModel):
    title: str
    item: _Item | None = None


class _WithDefault(BaseModel):
    title: str
    tag: str = 'default'


class _NullableDefault(BaseModel):
    title: str
    tag: str | None = 'default'


class _NullableNote(BaseModel):
    title: str
    note: str | None


class _Aliased(BaseModel):
    name: str = Field(alias='display_name')


class _Collections(BaseModel):
    items: list[str]
    unique: set[str]


class _Status(BaseModel):
    status: Literal['in_stock', 'sold_out']


class _Mapping(BaseModel):
    data: dict[str, str]


class _Page(BaseModel):
    title: str
    posts: list[_Item]


class _Note(BaseModel):
    note: str | None = None


class _RequiredNote(BaseModel):
    note: str | None


class _Tagged(BaseModel):
    title: str
    tags: list[str]


class _FilledTags(_Tagged):
    @model_validator(mode='before')
    @classmethod
    def _fill_tags(cls, data: dict[str, Any]) -> dict[str, Any]:
        data['tags'] = data['tags'] or ['general']
        return data


class _DefaultTags(BaseModel):
    title: str
    tags: list[str] = ['general']


class _Meta(BaseModel):
    author: str | None = None


class _WithMeta(BaseModel):
    title: str
    meta: _Meta


class _WithOptionalMeta(BaseModel):
    title: str
    meta: _Meta | None = None


class _NullableMeta(BaseModel):
    author: str | None


class _WithNullableMeta(BaseModel):
    title: str
    meta: _NullableMeta


class _WithItem(BaseModel):
    title: str
    item: _Item


class _TaggedNote(_Tagged):
    note: str | None = None


class _TaggedSizes(_TaggedNote):
    sizes: list[str]


class _MetaList(BaseModel):
    meta: list[_Meta]


class _WithDefaultMetaList(BaseModel):
    title: str
    meta: list[_Meta] = []


class _Image(BaseModel):
    alt: str


class _Priced(BaseModel):
    name: str
    price: str | None = None


class _TaggedOffers(_Tagged):
    offers: list[_Priced]


class _TaggedOptionalItem(_Tagged):
    item: _Item | None = None


class _Product(BaseModel):
    name: str
    badge: str | None = None
    label: str = 'none'
    sizes: list[str]


class _Products(BaseModel):
    products: list[_Product]


class _DefaultSizesProduct(_Product):
    sizes: list[str] = []


class _DefaultSizesProducts(BaseModel):
    products: list[_DefaultSizesProduct]


NAME_HTML = '<div><span class="n">X</span></div>'
LIST_HTML = '<ul><li class="r"><a class="t" href="/a">A</a></li><li class="r"><a class="t" href="/b">B</a></li></ul>'

NAME_SELECTORS = {'selectors': {'name': {'selector': '.n::text'}}}
TITLE_SELECTORS = {'title': {'selector': 'h1::text'}}
TAGGED_SELECTORS = {**TITLE_SELECTORS, 'tags': {'selector': '.tag::text'}}
POSTS_SELECTORS = {'selectors': {'posts': {'selector': 'li.r', 'fields': {'name': {'selector': '.t::text'}}}}}


def _named(selectors: Any) -> Any:
    """Turn a mapping of selectors into a list of named ones, the form that the output schema asks the model for."""
    if not isinstance(selectors, dict):
        return selectors
    return [{'name': name, **node, 'fields': _named(node.get('fields'))} for name, node in selectors.items()]


def _plan_response(plan: dict[str, Any], info: AgentInfo) -> ModelResponse:
    """Build the response of a model that returns the given selector map."""
    args = {'selectors': _named(plan['selectors'])}
    return ModelResponse(parts=[ToolCallPart(tool_name=info.output_tools[0].name, args=args)])


def _model(*plans: dict[str, Any]) -> FunctionModel:
    """Build a model that returns the given selector maps in order, repeating the last for any further calls."""
    state = {'index': 0}

    def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        _messages = messages
        plan = plans[min(state['index'], len(plans) - 1)]
        state['index'] += 1
        return _plan_response(plan, info)

    return FunctionModel(respond)


def _products_plan(sizes: str) -> dict[str, Any]:
    fields = {'name': {'selector': 'b::text'}, 'sizes': {'selector': sizes}}
    return {'products': {'selector': 'li', 'fields': fields}}


def _meta_plan(author: str) -> dict[str, Any]:
    return {**TITLE_SELECTORS, 'meta': {'selector': 'p', 'fields': {'author': {'selector': author}}}}


def _extractor(
    model: str | Model | None = None,
    *,
    fallback: IPydanticAiHtmlExtractor | None = None,
    retries: int = 3,
    max_variants: int = 5,
) -> PydanticAiSelectorExtractor:
    return PydanticAiSelectorExtractor(
        model or TestModel(),
        persistence=False,
        fallback=fallback,
        retries=retries,
        max_variants=max_variants,
    )


@pytest.mark.parametrize(
    ('annotation', 'match'),
    [
        pytest.param(dict[str, str], 'mapping', id='dict'),
        pytest.param(list[int | str], 'list of a union', id='list-of-union'),
        pytest.param(list[list[str]], 'list of lists', id='list-of-lists'),
        pytest.param(tuple[int, ...], 'unsupported annotation', id='tuple'),
        pytest.param(int | str, 'unsupported annotation', id='scalar-union'),
        pytest.param(_Posts, 'deeper than one level', id='deep-nesting'),
    ],
)
async def test_rejects_unsupported_schema(annotation: Any, match: str) -> None:
    # The schema shape is checked before any model call, so an unsupported one raises with the reason.
    schema = create_model('_Unsupported', field=(annotation, ...))

    async with _extractor() as extractor:
        with pytest.raises(ValueError, match=match):
            await extractor.extract('<div></div>', schema)


async def test_extracts_scalar() -> None:
    async with _extractor(_model(NAME_SELECTORS)) as extractor:
        result = await extractor.extract(NAME_HTML, _Item)

    assert result == _Item(name='X')


async def test_extracts_collection_of_scalars() -> None:
    plan = {'selectors': {'items': {'selector': '.a::text'}, 'unique': {'selector': '.b::text'}}}
    html = '<div><span class="a">x</span><span class="a">y</span><span class="b">p</span><span class="b">p</span></div>'

    async with _extractor(_model(plan)) as extractor:
        result = await extractor.extract(html, _Collections)

    # The list keeps order and duplicates; the set is deduplicated.
    assert result == _Collections(items=['x', 'y'], unique={'p'})


@pytest.mark.parametrize(
    ('selector', 'html', 'expected'),
    [
        pytest.param(
            'article p',
            '<article><p>First <a>link</a>\n  rest.</p><p>Second</p></article>',
            'First link rest.\nSecond',
            id='whole-text-of-elements',
        ),
        pytest.param(
            'article li, article p',
            '<article><p>Intro</p><ul><li><p>Point</p></li></ul></article>',
            'Intro\nPoint',
            id='nested-matches',
        ),
        pytest.param(
            'pre code',
            '<pre><code>def f():\n    <i>return</i> 1</code></pre>',
            'def f():\n    return 1',
            id='element-inside-pre',
        ),
        pytest.param('h1::text, h2', '<h1>Title</h1><h2>Sub <b>title</b></h2>', 'Title\nSub title', id='mixed-forms'),
        pytest.param('h1, a::attr(href)', '<h1>Big <b>title</b></h1>', 'Big title', id='element-before-attribute'),
        pytest.param('i::text', '<i>$10</i><i>$5</i>', '$10', id='first-text-node'),
        pytest.param('h1 ::text', '<h1>\n<b>Title</b>\n</h1>', 'Title', id='blank-text-node-first'),
        pytest.param('img::attr(alt)', '<img alt=""><img alt="Other">', '', id='blank-attribute'),
    ],
)
async def test_extracts_text(selector: str, html: str, expected: str) -> None:
    """A `str` field gets the first value that isn't blank text, or the whole text of the matched elements."""
    async with _extractor(_model({'selectors': {'name': {'selector': selector}}}), retries=0) as extractor:
        result = await extractor.extract(html, _Item)

    assert result.name == expected


async def test_extracts_list_of_whole_texts() -> None:
    """A list field gets the whole text of each matched element as one item, without the blank ones."""
    plan = {'selectors': {'items': {'selector': 'li'}, 'unique': {'selector': 'li'}}}
    html = '<ul><li>Fast <b>CPU</b></li><li> </li><li>16 GB</li></ul>'

    async with _extractor(_model(plan), retries=0) as extractor:
        result = await extractor.extract(html, _Collections)

    assert result.items == ['Fast CPU', '16 GB']


async def test_extracts_list_of_items() -> None:
    async with _extractor(_model(POSTS_SELECTORS)) as extractor:
        result = await extractor.extract(LIST_HTML, _Posts)

    assert result == _Posts(posts=[_Item(name='A'), _Item(name='B')])


async def test_extracts_literal_field() -> None:
    plan = {'selectors': {'status': {'selector': '.s::text'}}}

    async with _extractor(_model(plan)) as extractor:
        result = await extractor.extract('<div><span class="s">in_stock</span></div>', _Status)

    assert result == _Status(status='in_stock')


async def test_extracts_field_with_alias() -> None:
    # The selector map is keyed by the field name, so by-name validation lets a schema with an alias accept it.
    async with _extractor(_model(NAME_SELECTORS)) as extractor:
        results = [await extractor.extract(NAME_HTML, _Aliased) for _ in range(2)]

    assert [result.name for result in results] == ['X', 'X']
    # The second extract is served from the cache.
    assert extractor.ai_usage.requests == 1


async def test_reuses_cached_plan() -> None:
    extractor = _extractor(_model(NAME_SELECTORS))

    async with extractor:
        assert await extractor.extract(NAME_HTML, _Item, cache_tag='test') == _Item(name='X')
        assert await extractor.extract(NAME_HTML, _Item, cache_tag='test') == _Item(name='X')

    # The second extract is served from the cache, so the model was consulted only once.
    assert extractor.ai_usage.requests == 1


async def test_concurrent_generate() -> None:
    extractor = _extractor(_model(NAME_SELECTORS))

    async with extractor:
        results = await asyncio.gather(
            extractor.extract(NAME_HTML, _Item, cache_tag='test'),
            extractor.extract(NAME_HTML, _Item, cache_tag='test'),
        )

    assert results == [_Item(name='X'), _Item(name='X')]
    assert extractor.ai_usage.requests == 1


async def test_cached_plan_for_optional_field() -> None:
    plan = {
        'selectors': {
            'title': {'selector': 'h1::text'},
            'item': {'selector': '.item', 'fields': {'name': {'selector': '.n::text'}}},
        }
    }
    extractor = _extractor(_model(plan))

    async with extractor:
        first_call = await extractor.extract(
            '<div><h1>T</h1><div class="item"><span class="n">X</span></div></div>', _Nested, cache_tag='test'
        )
        # The second page has no item, but the cached plan is still valid and returns None for the optional field.
        second_call = await extractor.extract('<div><h1>T2</h1></div>', _Nested, cache_tag='test')

    assert first_call == _Nested(title='T', item=_Item(name='X'))
    assert second_call == _Nested(title='T2', item=None)
    assert extractor.ai_usage.requests == 1


@pytest.mark.parametrize(
    ('schema', 'expected'),
    [
        pytest.param(_WithDefault, _WithDefault(title='T', tag='default'), id='with-default'),
        pytest.param(_NullableNote, _NullableNote(title='T', note=None), id='nullable'),
    ],
)
async def test_omits_selector_for_optional_field(schema: type[BaseModel], expected: BaseModel) -> None:
    plan = {'selectors': {'title': {'selector': 'h1::text'}}}
    extractor = _extractor(_model(plan))

    async with extractor:
        result = await extractor.extract('<div><h1>T</h1></div>', schema, cache_tag='test')

    assert result == expected
    assert extractor.ai_usage.requests == 1


@pytest.mark.parametrize(
    ('schema', 'expected'),
    [
        pytest.param(_WithDefault, _WithDefault(title='T2', tag='default'), id='scalar'),
        pytest.param(_NullableDefault, _NullableDefault(title='T2', tag='default'), id='nullable'),
        pytest.param(_DefaultTags, _DefaultTags(title='T2', tags=['general']), id='list'),
    ],
)
async def test_cached_plan_keeps_default(schema: type[BaseModel], expected: BaseModel) -> None:
    """A cached selector that matches nothing leaves the field with a default at its default."""
    tag = {'selector': '.tag::text'}
    extractor = _extractor(_model({'selectors': {'title': {'selector': 'h1::text'}, 'tag': tag, 'tags': tag}}))

    async with extractor:
        await extractor.extract('<h1>T</h1><i class="tag">new</i>', schema, cache_tag='test')
        result = await extractor.extract('<h1>T2</h1>', schema, cache_tag='test')

    assert result == expected
    assert extractor.ai_usage.requests == 1


@pytest.mark.parametrize(
    ('schema', 'plans', 'pages', 'expected'),
    [
        pytest.param(
            _Page,
            [
                {'title': {'selector': 'h1::text'}, **POSTS_SELECTORS['selectors']},
                {
                    'title': {'selector': 'h1::text'},
                    'posts': {'selector': '.card', 'fields': {'name': {'selector': 'b::text'}}},
                },
            ],
            [f'<h1>T</h1>{LIST_HTML}', '<h1>T</h1><div class="card"><b>C</b></div>'],
            _Page(title='T', posts=[_Item(name='C')]),
            id='required-list',
        ),
        pytest.param(
            _Note,
            [{'note': {'selector': '.a::text'}}, {'note': {'selector': '.b::text'}}],
            ['<i class="a">A</i>', '<i class="b">B</i>'],
            _Note(note='B'),
            id='every-optional-field',
        ),
        pytest.param(
            _RequiredNote,
            [{'note': {'selector': '.a::text'}}, {'note': {'selector': '.b::text'}}],
            ['<i class="a">A</i>', '<i class="b">B</i>'],
            _RequiredNote(note='B'),
            id='every-nullable-field',
        ),
        pytest.param(
            _Item,
            [{'name': {'selector': 'h1::text'}}, {'name': {'selector': 'h1 b::text'}}],
            ['<h1>A</h1>', '<h1> <b>B</b></h1>'],
            _Item(name='B'),
            id='blank-text',
        ),
        pytest.param(
            _Products,
            [_products_plan('.size::text'), _products_plan('.dim::text')],
            ['<li><b>A</b><i class="size">S</i></li>', '<li><b>B</b></li><li><b>C</b><i class="dim">M</i></li>'],
            _Products(products=[_Product(name='B', sizes=[]), _Product(name='C', sizes=['M'])]),
            id='required-list-in-items',
        ),
        pytest.param(
            _Posts,
            [
                POSTS_SELECTORS['selectors'],
                {'posts': {'selector': 'li.r', 'fields': {'name': {'selector': '.t::text, b::text'}}}},
            ],
            [LIST_HTML, '<li class="r"><a class="t">A</a></li><li class="r"><b>B</b></li>'],
            _Posts(posts=[_Item(name='A'), _Item(name='B')]),
            id='required-field-in-one-item',
        ),
    ],
)
async def test_regenerates_on_empty_match(
    schema: type[BaseModel], plans: list[dict[str, Any]], pages: list[str], expected: BaseModel
) -> None:
    """Cached selectors that miss a required field or the whole page make the model generate new ones."""
    responses = [{'selectors': plan} for plan in plans]
    extractor = _extractor(_model(*responses))

    async with extractor:
        await extractor.extract(pages[0], schema, cache_tag='test')
        result = await extractor.extract(pages[1], schema, cache_tag='test')

    assert result == expected
    assert extractor.ai_usage.requests == 2


async def test_cached_plan_for_empty_optional_item() -> None:
    """A cached plan fits a page where an optional item has no values, even if the page has new markup."""
    extractor = _extractor(_model({'selectors': _meta_plan('i::text')}))

    async with extractor:
        await extractor.extract('<h1>T</h1><p><i>Ann</i></p>', _WithOptionalMeta, cache_tag='test')
        result = await extractor.extract('<h1>T2</h1><p class="new"></p>', _WithOptionalMeta, cache_tag='test')

    assert result == _WithOptionalMeta(title='T2', meta=_Meta())
    assert extractor.ai_usage.requests == 1


async def test_renamed_field_of_optional_item() -> None:
    """A page where an optional item lacks its required value is sent to the model."""
    plans = [
        {**TITLE_SELECTORS, 'item': {'selector': 'p', 'fields': {'name': {'selector': selector}}}}
        for selector in ('.old::text', '.new::text')
    ]
    extractor = _extractor(_model({'selectors': plans[0]}, {'selectors': plans[1]}))

    async with extractor:
        await extractor.extract('<h1>T</h1><p><i class="old">A</i></p>', _Nested, cache_tag='test')
        result = await extractor.extract('<h1>T</h1><p><i class="new">B</i></p>', _Nested, cache_tag='test')

    assert result == _Nested(title='T', item=_Item(name='B'))


async def test_cached_plan_for_blank_attribute() -> None:
    """An empty attribute is a value, so the plan that finds it is cached and fits the next such page."""
    extractor = _extractor(_model({'selectors': {'alt': {'selector': 'img::attr(alt)'}}}))

    async with extractor:
        results = [await extractor.extract('<img alt="">', _Image, cache_tag='test') for _ in range(2)]

    assert results == [_Image(alt='')] * 2
    assert extractor.ai_usage.requests == 1


async def test_plan_without_matches_not_cached() -> None:
    """A plan generated on a page with none of the optional fields doesn't take a place in the cache."""
    note_plan = {'selectors': {'note': {'selector': '.a::text'}}}
    extractor = _extractor(_model(note_plan, {'selectors': {}}), max_variants=1)

    async with extractor:
        await extractor.extract('<i class="a">A</i>', _Note, cache_tag='test')
        empty = await extractor.extract('<p>x</p>', _Note, cache_tag='test')
        again = await extractor.extract('<i class="a">A2</i>', _Note, cache_tag='test')

    assert empty == _Note(note=None)
    assert again == _Note(note='A2')
    # The empty page needed the second generation. The third page is served by the plan of the first one.
    assert extractor.ai_usage.requests == 2


@pytest.mark.parametrize(
    ('schema', 'plan', 'omitted_plan', 'pages', 'expected'),
    [
        pytest.param(
            _Tagged,
            TAGGED_SELECTORS,
            TITLE_SELECTORS,
            ['<h1>T</h1><i class="tag">a</i>', '<h1 class="new">T2</h1>'],
            _Tagged(title='T2', tags=[]),
            id='list',
        ),
        pytest.param(
            _FilledTags,
            TAGGED_SELECTORS,
            TITLE_SELECTORS,
            ['<h1>T</h1><i class="tag">a</i>', '<h1 class="new">T2</h1>'],
            _FilledTags(title='T2', tags=['general']),
            id='list-filled-by-schema',
        ),
        pytest.param(
            _Products,
            _products_plan('.size::text'),
            {'products': {'selector': 'li', 'fields': {'name': {'selector': 'b::text'}}}},
            ['<li><b>A</b><i class="size">S</i></li>', '<li class="new"><b>B</b></li>'],
            _Products(products=[_Product(name='B', sizes=[])]),
            id='list-in-items',
        ),
        pytest.param(
            _WithMeta,
            _meta_plan('i::text'),
            TITLE_SELECTORS,
            ['<h1>T</h1><p><i>Ann</i></p>', '<h1 class="new">T2</h1>'],
            _WithMeta(title='T2', meta=_Meta()),
            id='item',
        ),
        pytest.param(
            _WithNullableMeta,
            _meta_plan('i::text'),
            TITLE_SELECTORS,
            ['<h1>T</h1><p><i>Ann</i></p>', '<h1 class="new">T2</h1>'],
            _WithNullableMeta(title='T2', meta=_NullableMeta(author=None)),
            id='item-with-nullable-field',
        ),
    ],
)
async def test_empty_required_field(
    schema: type[BaseModel],
    plan: dict[str, Any],
    omitted_plan: dict[str, Any],
    pages: list[str],
    expected: BaseModel,
) -> None:
    """A required list or item that the model omits is empty, and that plan doesn't replace the cached one."""
    extractor = _extractor(_model({'selectors': plan}, {'selectors': omitted_plan}), max_variants=1)

    async with extractor:
        first = await extractor.extract(pages[0], schema, cache_tag='test')
        empty = await extractor.extract(pages[1], schema, cache_tag='test')
        again = await extractor.extract(pages[0], schema, cache_tag='test')

    assert empty == expected
    assert again == first
    assert extractor.ai_usage.requests == 2


@pytest.mark.parametrize(
    ('plan', 'pages', 'expected'),
    [
        pytest.param(
            TAGGED_SELECTORS,
            ['<h1>T</h1><i class="tag">a</i>', '<h1>T2</h1><!-- no tags -->'],
            _Tagged(title='T2', tags=[]),
            id='list',
        ),
        pytest.param(
            {**TITLE_SELECTORS, 'posts': {'selector': 'li', 'fields': {'name': {'selector': 'b::text'}}}},
            ['<h1>T</h1><li><b>A</b></li>', '<h1>T2</h1><li>No posts yet</li>'],
            _Page(title='T2', posts=[]),
            id='list-with-placeholder',
        ),
        pytest.param(
            _products_plan('.size::text'),
            ['<li><b>A</b><i class="size">S</i></li>', '<li><b>B</b></li>'],
            _Products(products=[_Product(name='B', sizes=[])]),
            id='list-in-items',
        ),
        pytest.param(
            _meta_plan('i::text'),
            ['<h1>T</h1><p><i>Ann</i></p>', '<h1>T2</h1>'],
            _WithMeta(title='T2', meta=_Meta()),
            id='item',
        ),
    ],
)
async def test_known_markup_costs_no_call(plan: dict[str, Any], pages: list[str], expected: BaseModel) -> None:
    """A page without a required list or item costs no model call when it has no new tag or class."""
    extractor = _extractor(_model({'selectors': plan}))

    async with extractor:
        await extractor.extract(pages[0], type(expected), cache_tag='test')
        result = await extractor.extract(pages[1], type(expected), cache_tag='test')

    assert result == expected
    assert extractor.ai_usage.requests == 1


@pytest.mark.parametrize(
    'expected',
    [
        pytest.param(_Tagged(title='T2', tags=[]), id='empty-list'),
        pytest.param(_FilledTags(title='T2', tags=['general']), id='list-filled-by-schema'),
    ],
)
async def test_new_markup_costs_one_call(expected: _Tagged) -> None:
    """The tags and classes of a page that the model omitted a list for cost no further calls."""
    extractor = _extractor(_model({'selectors': TAGGED_SELECTORS}, {'selectors': TITLE_SELECTORS}))

    async with extractor:
        await extractor.extract('<h1>T</h1><i class="tag">a</i>', type(expected), cache_tag='test')
        for _ in range(2):
            result = await extractor.extract('<h1>T2</h1><p>x</p>', type(expected), cache_tag='test')

    assert result == expected
    assert extractor.ai_usage.requests == 2


async def test_new_markup_keeps_known_one() -> None:
    """The markup that a cached plan learns from a page adds to the markup it already knows."""
    extractor = _extractor(_model({'selectors': TAGGED_SELECTORS}, {'selectors': TITLE_SELECTORS}))

    async with extractor:
        await extractor.extract('<h1>T</h1><i class="tag">a</i>', _Tagged, cache_tag='test')
        for page in ('<h1>T</h1><p>x</p>', '<h1>T</h1><b>x</b>', '<h1>T</h1><p>x</p>'):
            await extractor.extract(page, _Tagged, cache_tag='test')

    assert extractor.ai_usage.requests == 3


async def test_markup_new_after_failure() -> None:
    """The markup of a page that the model gave no valid plan for is sent to the model again."""
    renamed = {'title': {'selector': 'h1::text'}, 'tags': {'selector': '.label::text'}}
    invalid = {'title': {'selector': '.absent::text'}}
    plans = [{'selectors': plan} for plan in (TAGGED_SELECTORS, invalid, renamed)]
    extractor = _extractor(_model(*plans), retries=0)
    page = '<h1>T</h1><i class="label">a</i>'

    async with extractor:
        await extractor.extract('<h1>T</h1><i class="tag">a</i>', _Tagged, cache_tag='test')
        with pytest.raises(UnexpectedModelBehavior):
            await extractor.extract(page, _Tagged, cache_tag='test')
        result = await extractor.extract(page, _Tagged, cache_tag='test')

    assert result == _Tagged(title='T', tags=['a'])


async def test_markup_new_after_eviction() -> None:
    """After an eviction, only the pages of the evicted plan are sent to the model again."""
    pages = {'a': '<h1>T</h1><i class="a">a</i>', 'b': '<h1>T</h1><i class="b">b</i>', 'no-list': '<h1>T</h1>'}
    plan_a = {'selectors': {**TITLE_SELECTORS, 'tags': {'selector': '.a::text'}}}
    plan_b = {'selectors': {**TITLE_SELECTORS, 'tags': {'selector': '.b::text'}}}
    extractor = _extractor(_model(plan_a, plan_b, plan_a), max_variants=1)

    async with extractor:
        results = [await extractor.extract(pages[name], _Tagged, cache_tag='test') for name in ('a', 'b', 'no-list')]
        assert extractor.ai_usage.requests == 2
        results.append(await extractor.extract(pages['a'], _Tagged, cache_tag='test'))

    assert [result.tags for result in results] == [['a'], ['b'], [], ['a']]


async def test_empty_list_in_second_layout() -> None:
    """A page without a required list is served by the plan of its own layout, although an older one finds a title."""
    plan_a = {'selectors': TAGGED_SELECTORS}
    plan_b = {'selectors': {'title': {'selector': 'h2::text'}, 'tags': {'selector': '.label::text'}}}
    pages = [
        '<h1>A</h1><i class="tag">a</i>',
        '<h1>Shop</h1><h2>B</h2><i class="label">b</i>',
        '<h1>Shop</h1><h2>B2</h2>',
    ]
    extractor = _extractor(_model(plan_a, plan_b))

    async with extractor:
        results = [await extractor.extract(page, _Tagged, cache_tag='test') for page in pages]

    assert results[-1] == _Tagged(title='B2', tags=[])
    assert extractor.ai_usage.requests == 2


@pytest.mark.parametrize(
    ('page', 'omitted_plan', 'expected'),
    [
        pytest.param(
            '<h1>Shop</h1><h2>B</h2>',
            {'title': {'selector': 'h2::text'}},
            _TaggedSizes(title='B', tags=[], sizes=[]),
            id='required-scalar',
        ),
        pytest.param(
            '<h1>B</h1><h2>Note</h2><p>Ad</p>',
            {**TITLE_SELECTORS, 'note': {'selector': 'h2::text'}},
            _TaggedSizes(title='B', tags=[], sizes=[], note='Note'),
            id='optional-scalar',
        ),
        pytest.param(
            '<h1>B</h1><h2>b</h2>',
            {**TITLE_SELECTORS, 'tags': {'selector': 'h2::text'}},
            _TaggedSizes(title='B', tags=['b'], sizes=[]),
            id='another-list',
        ),
    ],
)
async def test_other_layout_without_list(page: str, omitted_plan: dict[str, Any], expected: _TaggedSizes) -> None:
    """A cached plan that finds other values than the model on a page doesn't serve the next such pages."""
    plan = {**TAGGED_SELECTORS, 'note': {'selector': 'p::text'}, 'sizes': {'selector': '.size::text'}}
    extractor = _extractor(_model({'selectors': plan}, {'selectors': omitted_plan}))

    async with extractor:
        full_page = '<h1>A</h1><i class="tag">a</i><i class="size">S</i>'
        await extractor.extract(full_page, _TaggedSizes, cache_tag='test')
        results = [await extractor.extract(page, _TaggedSizes, cache_tag='test') for _ in range(2)]

    assert results == [expected, expected]


async def test_layouts_with_same_markup() -> None:
    """A page without a list is sent to the model when cached plans that know its markup find different titles."""
    plan_a = {'selectors': TAGGED_SELECTORS}
    plan_b = {'selectors': {'title': {'selector': 'h2::text'}, 'tags': {'selector': '.label::text'}}}
    omitted_plan = {'selectors': {'title': {'selector': 'h2::text'}}}
    pages = [
        '<h1>A</h1><h2>Specs</h2><i class="tag">a</i>',
        '<h1>Shop</h1><h2>B</h2><i class="label">b</i>',
        '<h1>Shop</h1><h2>B2</h2>',
    ]
    extractor = _extractor(_model(plan_a, plan_b, omitted_plan))

    async with extractor:
        results = [await extractor.extract(page, _Tagged, cache_tag='test') for page in pages]

    assert results[-1] == _Tagged(title='B2', tags=[])


@pytest.mark.parametrize(
    'names',
    [
        pytest.param(['b', 'a'], id='learned-first'),
        pytest.param(['a', 'b'], id='learned-last'),
    ],
)
async def test_new_markup_goes_to_fullest_plan(names: list[str]) -> None:
    """When several cached plans agree with the model, the one that finds the most fields serves the next pages."""
    plans = []
    for name in names:
        fields = {'tags': {'selector': f'.{name}::text'}, 'note': {'selector': f'.{name}-note::text'}}
        plans.append({'selectors': {**TITLE_SELECTORS, **fields}})
    plans.append({'selectors': {**TITLE_SELECTORS, 'note': {'selector': '.b-note::text'}}})
    page = '<h1>T</h1><p>x</p><i class="b-note">B</i>'
    extractor = _extractor(_model(*plans))

    async with extractor:
        for name in names:
            full_page = f'<h1>T</h1><i class="{name}">x</i><i class="{name}-note">N</i>'
            await extractor.extract(full_page, _TaggedNote, cache_tag='test')
        results = [await extractor.extract(page, _TaggedNote, cache_tag='test') for _ in range(2)]

    assert results == [_TaggedNote(title='T', tags=[], note='B')] * 2
    assert extractor.ai_usage.requests == 3


async def test_new_markup_skips_unfit_plan() -> None:
    """A cached plan that finds an optional item without its required field doesn't take the markup of the page."""
    plans = []
    for name, container in (('a', 'p'), ('b', 'div')):
        item = {'selector': container, 'fields': {'name': {'selector': 'b::text'}}}
        plans.append({'selectors': {**TITLE_SELECTORS, 'tags': {'selector': f'.{name}::text'}, 'item': item}})
    extractor = _extractor(_model(*plans, {'selectors': TITLE_SELECTORS}))
    pages = [
        '<h1>T</h1><i class="a">x</i><p><b>A</b></p>',
        '<h1>T</h1><i class="b">x</i><div><b>B</b></div>',
        '<h1>T</h1><p class="ad">Ad</p>',
        '<h1>T</h1><p class="ad">Ad</p>',
    ]

    async with extractor:
        for page in pages:
            await extractor.extract(page, _TaggedOptionalItem, cache_tag='test')

    assert extractor.ai_usage.requests == 3


async def test_optional_field_missing_in_cached_plan() -> None:
    """A cached plan that lacks an optional field still serves the pages without a list that the model confirmed."""
    omitted_plan = {**TITLE_SELECTORS, 'note': {'selector': 'p::text'}}
    extractor = _extractor(_model({'selectors': TAGGED_SELECTORS}, {'selectors': omitted_plan}))

    async with extractor:
        await extractor.extract('<h1>T</h1><i class="tag">a</i>', _TaggedNote, cache_tag='test')
        for _ in range(2):
            result = await extractor.extract('<h1>T2</h1><p>Note</p>', _TaggedNote, cache_tag='test')

    assert result == _TaggedNote(title='T2', tags=[])
    assert extractor.ai_usage.requests == 2


@pytest.mark.parametrize(
    ('plan', 'omitted_plan', 'pages', 'expected'),
    [
        pytest.param(
            {'offers': {'selector': 'li', 'fields': {'name': {'selector': 'b::text'}}}},
            {
                'offers': {
                    'selector': 'li',
                    'fields': {'name': {'selector': 'b::text'}, 'price': {'selector': 'u::text'}},
                }
            },
            ['<li><b>A</b></li>', '<li><b>B</b><u>1</u></li>'],
            _TaggedOffers(title='T', tags=[], offers=[_Priced(name='B', price='1')]),
            id='missing-optional-field',
        ),
        pytest.param(
            {'item': {'selector': 'p', 'fields': {'name': {'selector': 'b::text'}}}},
            {},
            ['<p><b>A</b></p>', '<p class="ad"><b>Ad</b></p>'],
            _TaggedOptionalItem(title='T', tags=[]),
            id='extra-item',
        ),
    ],
)
async def test_other_items_without_list(
    plan: dict[str, Any], omitted_plan: dict[str, Any], pages: list[str], expected: BaseModel
) -> None:
    """A cached plan that finds other items than the model doesn't serve the next pages without a list."""
    plans = [{'selectors': {**TAGGED_SELECTORS, **plan}}, {'selectors': {**TITLE_SELECTORS, **omitted_plan}}]
    extractor = _extractor(_model(*plans))

    async with extractor:
        await extractor.extract(f'<h1>T</h1><i class="tag">a</i>{pages[0]}', type(expected), cache_tag='test')
        page = f'<h1>T</h1>{pages[1]}'
        results = [await extractor.extract(page, type(expected), cache_tag='test') for _ in range(2)]

    assert results == [expected, expected]


async def test_older_plan_serves_ambiguous_page() -> None:
    """A page that two cached plans fit in full is served by the older one, even if they find different titles."""
    plan_a = {'title': {'selector': 'h1::text'}, 'tags': {'selector': '.a::text'}}
    plan_b = {'title': {'selector': 'h2::text'}, 'tags': {'selector': '.b::text'}}
    page_a = '<h1>A</h1><i class="a">a</i>'
    page_b = '<h2>B</h2><i class="b">b</i>'
    extractor = _extractor(_model({'selectors': plan_a}, {'selectors': plan_b}))

    async with extractor:
        for page in (page_a, page_b):
            await extractor.extract(page, _Tagged, cache_tag='test')
        result = await extractor.extract(page_a + page_b, _Tagged, cache_tag='test')

    assert result == _Tagged(title='A', tags=['a'])
    assert extractor.ai_usage.requests == 2


@pytest.mark.parametrize(
    'schema',
    [
        pytest.param(_Tagged, id='full-page'),
        pytest.param(_TaggedNote, id='extra-optional-field'),
        pytest.param(_TaggedSizes, id='page-without-another-list'),
    ],
)
async def test_older_plan_wins_tie(schema: type[_Tagged]) -> None:
    """A plan that takes other content for a list doesn't serve the pages that an older plan fits equally well."""
    header = '<h1>T</h1><nav><a>Home</a></nav>'
    menu = {'selector': 'nav a::text'}
    sizes = {'selector': '.size::text'}
    plan = {**TAGGED_SELECTORS, 'sizes': sizes}
    unusual_plan = {**TITLE_SELECTORS, 'tags': menu, 'note': menu, 'sizes': sizes}
    extractor = _extractor(_model({'selectors': plan}, {'selectors': unusual_plan}))

    async with extractor:
        await extractor.extract(f'{header}<i class="tag">a</i><i class="size">S</i>', schema, cache_tag='test')
        await extractor.extract(f'{header}<p class="tag"></p><i class="size">S</i>', schema, cache_tag='test')
        page = f'{header}<i class="tag">b</i>'
        results = [await extractor.extract(page, schema, cache_tag='test') for _ in range(2)]

    assert [result.tags for result in results] == [['b'], ['b']]
    assert extractor.ai_usage.requests == 2


@pytest.mark.parametrize(
    'names',
    [
        pytest.param(['b', 'a', 'c'], id='learned-first'),
        pytest.param(['a', 'c', 'b'], id='learned-last'),
    ],
)
async def test_plan_with_most_fields_wins(names: list[str]) -> None:
    """A page that no cached plan fits in full is served by the plan that finds the most required fields."""
    titles = {'a': 'h1', 'b': 'h2', 'c': 'h3'}
    header = '<h1>A</h1><h2>B</h2><h3>C</h3>'
    plans = []
    pages = []
    for name in names:
        fields = {
            'title': {'selector': f'{titles[name]}::text'},
            'tags': {'selector': f'.{name}-tag::text'},
            'sizes': {'selector': f'.{name}-size::text'},
        }
        plans.append({'selectors': fields})
        # Every page has the markup of the last one, so all three plans know it.
        pages.append(f'{header}<p class="b-tag"></p><i class="{name}-tag">x</i><i class="{name}-size">S</i>')
    extractor = _extractor(_model(*plans))

    async with extractor:
        for page in pages:
            await extractor.extract(page, _TaggedSizes, cache_tag='test')
        result = await extractor.extract(f'{header}<i class="b-tag">b</i>', _TaggedSizes, cache_tag='test')

    assert result == _TaggedSizes(title='B', tags=['b'], sizes=[])
    assert extractor.ai_usage.requests == 3


@pytest.mark.parametrize(
    ('schema', 'invalid_plan', 'plan', 'html', 'expected'),
    [
        pytest.param(_Item, {}, NAME_SELECTORS['selectors'], NAME_HTML, _Item(name='X'), id='omitted-scalar'),
        pytest.param(
            _Posts,
            {'posts': {'selector': '.absent', 'fields': {'name': {'selector': '.t::text'}}}},
            POSTS_SELECTORS['selectors'],
            LIST_HTML,
            _Posts(posts=[_Item(name='A'), _Item(name='B')]),
            id='list-of-items',
        ),
        pytest.param(
            _Tagged,
            {'title': {'selector': 'h1::text'}, 'tags': {'selector': '.absent::text'}},
            {'title': {'selector': 'h1::text'}, 'tags': {'selector': 'i::text'}},
            '<h1>T</h1><i>a</i>',
            _Tagged(title='T', tags=['a']),
            id='list-of-scalars',
        ),
        pytest.param(
            _Products,
            _products_plan('.absent::text'),
            _products_plan('i::text'),
            '<li><b>A</b><i>S</i></li>',
            _Products(products=[_Product(name='A', sizes=['S'])]),
            id='list-in-items',
        ),
        pytest.param(
            _Nested,
            {
                'title': {'selector': 'h1::text'},
                'item': {'selector': 'div', 'fields': {'name': {'selector': 'i::text'}}},
            },
            {
                'title': {'selector': 'h1::text'},
                'item': {'selector': '.a', 'fields': {'name': {'selector': 'i::text'}}},
            },
            '<h1>T</h1><div><i> </i></div><div class="a"><i>Ann</i></div><div class="a"><i>Bob</i></div>',
            _Nested(title='T', item=_Item(name='Ann')),
            id='first-nested-item',
        ),
        pytest.param(
            _WithItem,
            TITLE_SELECTORS,
            {**TITLE_SELECTORS, 'item': {'selector': 'p', 'fields': {'name': {'selector': 'i::text'}}}},
            '<h1>T</h1><p><i>Ann</i></p>',
            _WithItem(title='T', item=_Item(name='Ann')),
            id='scalar-of-omitted-item',
        ),
    ],
)
async def test_retries_required_field_without_value(
    schema: type[BaseModel], invalid_plan: dict[str, Any], plan: dict[str, Any], html: str, expected: BaseModel
) -> None:
    """A plan that omits a required scalar or finds no value for a required field is sent back to the model."""
    extractor = _extractor(_model({'selectors': invalid_plan}, {'selectors': plan}))

    async with extractor:
        result = await extractor.extract(html, schema, cache_tag='test')

    assert result == expected
    assert extractor.ai_usage.requests == 2


@pytest.mark.parametrize(
    'expected',
    [
        pytest.param(_MetaList(meta=[_Meta(author='Ann')]), id='required-list'),
        pytest.param(_WithDefaultMetaList(title='T', meta=[_Meta(author='Ann')]), id='list-with-default'),
        pytest.param(_WithOptionalMeta(title='T', meta=_Meta(author='Ann')), id='optional-item'),
        pytest.param(_WithMeta(title='T', meta=_Meta(author='Ann')), id='required-item'),
    ],
)
async def test_retries_item_group_without_values(expected: BaseModel) -> None:
    """A plan whose item group matches but finds no value is sent back, even if all of the item fields are optional."""
    invalid_plan = {'selectors': _meta_plan('.absent::text')}
    extractor = _extractor(_model(invalid_plan, {'selectors': _meta_plan('i::text')}))

    async with extractor:
        result = await extractor.extract('<h1>T</h1><p><i>Ann</i></p>', type(expected), cache_tag='test')

    assert result == expected
    assert extractor.ai_usage.requests == 2


async def test_blank_required_value_in_item() -> None:
    """A required value that is blank in one of the items is an empty string there."""
    html = '<li class="r"><i class="t">A</i></li><li class="r"><i class="t"> </i></li>'

    async with _extractor(_model(POSTS_SELECTORS), retries=0) as extractor:
        result = await extractor.extract(html, _Posts)

    assert result == _Posts(posts=[_Item(name='A'), _Item(name='')])


async def test_item_fields_absent_in_some_items() -> None:
    """A plan is accepted and cached when only some items have the optional fields and the required list."""
    fields = {
        'name': {'selector': 'b::text'},
        'badge': {'selector': '.badge::text'},
        'label': {'selector': '.label::text'},
        'sizes': {'selector': '.size::text'},
    }
    # No item has a label.
    html = '<ul><li><b>A</b></li><li><b>B</b><i class="badge">SALE</i><i class="size">S</i></li><li><b>C</b></li></ul>'
    extractor = _extractor(_model({'selectors': {'products': {'selector': 'li', 'fields': fields}}}), retries=0)

    async with extractor:
        result = await extractor.extract(html, _Products, cache_tag='test')
        await extractor.extract(html, _Products, cache_tag='test')

    assert result.products == [
        _Product(name='A', badge=None, label='none', sizes=[]),
        _Product(name='B', badge='SALE', label='none', sizes=['S']),
        _Product(name='C', badge=None, label='none', sizes=[]),
    ]
    assert extractor.ai_usage.requests == 1


@pytest.mark.parametrize(
    ('selectors', 'expected'),
    [
        pytest.param({'tag': {'selector': '.absent::text'}}, _WithDefault(title='T', tag='default'), id='scalar'),
        pytest.param(
            {'item': {'selector': '.absent', 'fields': {'name': {'selector': 'i::text'}}}},
            _Nested(title='T', item=None),
            id='nested-item',
        ),
    ],
)
async def test_optional_field_without_matches(selectors: dict[str, Any], expected: BaseModel) -> None:
    """A plan whose selector for an optional field matches nothing on the page is accepted."""
    plan = {'selectors': {'title': {'selector': 'h1::text'}, **selectors}}

    async with _extractor(_model(plan), retries=0) as extractor:
        result = await extractor.extract('<h1>T</h1>', type(expected))

    assert result == expected


@pytest.mark.parametrize(
    'selectors',
    [
        pytest.param({'name': {'selector': '.n::text', 'fields': {}}}, id='empty-fields-on-leaf'),
        pytest.param({'name': {'selector': '.n', 'fields': {}}}, id='empty-fields-on-element-leaf'),
        pytest.param({**NAME_SELECTORS['selectors'], 'other': {'selector': '.absent::text'}}, id='unknown-field'),
    ],
)
async def test_accepts_plan_with_extra_parts(selectors: dict[str, Any]) -> None:
    """Parts of a plan that the schema has no use for don't make the model fix the plan."""
    async with _extractor(_model({'selectors': selectors}), retries=0) as extractor:
        result = await extractor.extract(NAME_HTML, _Item)

    assert result == _Item(name='X')


async def test_cache_key_ignores_field_description() -> None:
    schema_a = create_model('_DescA', name=(str, Field(description='description')))
    schema_b = create_model('_DescB', name=(str, Field(description='no description')))
    extractor = _extractor(_model(NAME_SELECTORS))

    async with extractor:
        await extractor.extract(NAME_HTML, schema_a, cache_tag='test')
        await extractor.extract(NAME_HTML, schema_b, cache_tag='test')

    # Same shape and tag, so the second extract reuses the cached plan with no model call.
    assert extractor.ai_usage.requests == 1


@pytest.mark.parametrize(
    ('optional_schema', 'optional_plan', 'plan', 'page', 'expected'),
    [
        pytest.param(
            _DefaultTags,
            TITLE_SELECTORS,
            TAGGED_SELECTORS,
            '<h1>T</h1><i class="tag">a</i>',
            _Tagged(title='T', tags=['a']),
            id='field',
        ),
        pytest.param(
            _DefaultSizesProducts,
            {'products': {'selector': 'li', 'fields': {'name': {'selector': 'b::text'}}}},
            _products_plan('i::text'),
            '<li><b>A</b><i>S</i></li>',
            _Products(products=[_Product(name='A', sizes=['S'])]),
            id='field-of-items',
        ),
    ],
)
async def test_required_field_has_own_bucket(
    optional_schema: type[BaseModel],
    optional_plan: dict[str, Any],
    plan: dict[str, Any],
    page: str,
    expected: BaseModel,
) -> None:
    """A plan learned for a schema with an optional field doesn't serve a schema that requires the field."""
    extractor = _extractor(_model({'selectors': optional_plan}, {'selectors': plan}))

    async with extractor:
        await extractor.extract(page, optional_schema, cache_tag='test')
        result = await extractor.extract(page, type(expected), cache_tag='test')

    assert result == expected


async def test_caches_different_tags() -> None:
    extractor = _extractor(_model(NAME_SELECTORS))

    async with extractor:
        await extractor.extract(NAME_HTML, _Item, cache_tag='a')
        await extractor.extract(NAME_HTML, _Item, cache_tag='b')  # different bucket, generated again
        await extractor.extract(NAME_HTML, _Item, cache_tag='a')  # first bucket still cached

    # One generation per tag. A shared bucket would have served 'b' from cache, leaving the count at one.
    assert extractor.ai_usage.requests == 2


async def test_eviction_of_least_recent_variant() -> None:
    """A full bucket drops the plan that was used the longest ago, not the one learned first."""
    pages = {name: f'<div><span class="{name}">{name}</span></div>' for name in ('a', 'b', 'c', 'd')}
    # 'd' is generated last and evicts 'b', which is then generated again.
    plans = [{'selectors': {'name': {'selector': f'.{name}::text'}}} for name in ('a', 'b', 'c', 'd', 'b')]
    extractor = _extractor(_model(*plans), max_variants=3)

    async with extractor:
        for name in ('a', 'b', 'b', 'c', 'c', 'a', 'd', 'a', 'c', 'd'):
            await extractor.extract(pages[name], _Item, cache_tag='test')
        assert extractor.ai_usage.requests == 4

        await extractor.extract(pages['b'], _Item, cache_tag='test')

    assert extractor.ai_usage.requests == 5


@pytest.mark.parametrize(
    'invalid_plan',
    [
        pytest.param(
            {'selectors': {'posts': {'selector': 'li.r::text', 'fields': {'name': {'selector': '.t::text'}}}}},
            id='container-with-value-form',
        ),
        pytest.param(
            {'selectors': {'posts': {'selector': 'li[', 'fields': {'name': {'selector': '.t::text'}}}}},
            id='invalid-css',
        ),
        pytest.param({'selectors': {'posts': {'selector': 'li.r'}}}, id='container-without-fields'),
        pytest.param(
            {'selectors': {'posts': {'selector': 'li.r', 'fields': {'name': {'selector': '.t['}}}}},
            id='sub-invalid-css',
        ),
        pytest.param(
            {'selectors': {'posts': {'selector': 'svg|li', 'fields': {'name': {'selector': '.t::text'}}}}},
            id='undefined-namespace',
        ),
        pytest.param({'selectors': [{'selector': '.t::text'}]}, id='unnamed-selector'),
        pytest.param(
            {'selectors': {'posts': {'selector': 'li.r', 'fields': {'name': {'selector': '.absent::text'}}}}},
            id='sub-matches-nothing',
        ),
    ],
)
async def test_retries_with_invalid_plan(invalid_plan: dict[str, Any]) -> None:
    # Each plan trips a different validation guard. The model is asked to fix it, then returns a valid plan.
    extractor = _extractor(_model(invalid_plan, POSTS_SELECTORS))

    async with extractor:
        result = await extractor.extract(LIST_HTML, _Posts, cache_tag='test')

    assert result == _Posts(posts=[_Item(name='A'), _Item(name='B')])
    assert extractor.ai_usage.requests == 2  # the first plan failed validation, the second one succeeded


async def test_retries_with_invalid_data() -> None:
    # The selectors are well-formed and match, but the extracted value fails schema validation, so the plan is retried.
    html = '<div><span class="bad">WRONG</span><span class="good">in_stock</span></div>'
    extractor = _extractor(
        _model(
            {'selectors': {'status': {'selector': '.bad::text'}}},  # 'WRONG' is not a valid Literal value
            {'selectors': {'status': {'selector': '.good::text'}}},
        )
    )

    async with extractor:
        result = await extractor.extract(html, _Status, cache_tag='test')

    assert result == _Status(status='in_stock')
    assert extractor.ai_usage.requests == 2


async def test_generation_from_named_selectors() -> None:
    """A model with native structured output returns lists of named selectors, by a schema without free-form keys."""
    schemas: list[dict[str, Any]] = []
    posts = {'name': 'posts', 'selector': 'li.r', 'fields': [{'name': 'name', 'selector': '.t::text'}]}

    def respond(_: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        output_object = info.model_request_parameters.output_object
        assert output_object is not None
        schemas.append(output_object.json_schema)
        return ModelResponse(parts=[TextPart(json.dumps({'selectors': [posts]}))])

    profile = ModelProfile(default_structured_output_mode='native', supports_json_schema_output=True)
    async with _extractor(FunctionModel(respond, profile=profile)) as extractor:
        result = await extractor.extract(LIST_HTML, _Posts)

    assert result == _Posts(posts=[_Item(name='A'), _Item(name='B')])
    assert '"additionalProperties": {' not in json.dumps(schemas)


async def test_waiting_pages_generate_concurrently() -> None:
    """Pages that wait for a generation and still have no fitting selectors don't queue one after another."""
    barrier = asyncio.Barrier(2)

    async def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if 'class="first"' not in str(messages):
            await barrier.wait()
        return _plan_response({'selectors': {'title': {'selector': 'h1::text'}}}, info)

    async with _extractor(FunctionModel(respond)) as extractor, asyncio.timeout(5):
        pages = ['<h1 class="first">T</h1>', '<h1>T</h1>', '<h1>T</h1>']
        results = await asyncio.gather(*(extractor.extract(page, _Tagged, cache_tag='test') for page in pages))

    assert results == [_Tagged(title='T', tags=[])] * 3


async def test_waiting_pages_share_new_selectors() -> None:
    """Pages of a second markup that wait for the first one share its new selectors and keep the first variant."""
    second_plan = {'selectors': {'name': {'selector': 'b::text'}}}
    extractor = _extractor(_model(NAME_SELECTORS, second_plan), max_variants=2)

    async with extractor:
        pages = [NAME_HTML, *['<b>B</b>'] * 10]
        results = await asyncio.gather(*(extractor.extract(page, _Item, cache_tag='test') for page in pages))
        await extractor.extract(NAME_HTML, _Item, cache_tag='test')

    assert results == [_Item(name='X'), *[_Item(name='B')] * 10]
    # One generation for the first markup, and one per slot for the second.
    assert extractor.ai_usage.requests <= 3


async def test_waiting_page_without_list() -> None:
    """A page without a required list that waited for a generation is served by its selectors."""
    extractor = _extractor(_model({'selectors': TAGGED_SELECTORS}))

    async with extractor:
        results = await asyncio.gather(
            extractor.extract('<h1>T</h1><i class="tag">a</i>', _Tagged, cache_tag='test'),
            extractor.extract('<h1>T2</h1>', _Tagged, cache_tag='test'),
        )

    assert results == [_Tagged(title='T', tags=['a']), _Tagged(title='T2', tags=[])]
    assert extractor.ai_usage.requests == 1


async def test_concurrent_generation_keeps_own_values() -> None:
    """A page gets the values that its own selectors find, even when a concurrent call cached poorer ones that fit."""
    poorer_cached = asyncio.Event()

    async def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        # The pages can reach the model in any order, so the plan depends on the page in the prompt.
        prompt = str(messages)
        plan = {'name': {'selector': '.n::text' if 'class="n"' in prompt else 'b::text'}}
        if 'class="price"' in prompt:
            plan['price'] = {'selector': '.price::text'}
            await poorer_cached.wait()
        return _plan_response({'selectors': plan}, info)

    async with _extractor(FunctionModel(respond)) as extractor, asyncio.timeout(5):
        tasks = [
            asyncio.create_task(extractor.extract(page, _Priced, cache_tag='test'))
            for page in (NAME_HTML, '<b>A</b>', '<b>B</b><i class="price">$5</i>')
        ]
        tasks[1].add_done_callback(lambda _: poorer_cached.set())
        results = await asyncio.gather(*tasks)

    assert results == [_Priced(name='X'), _Priced(name='A'), _Priced(name='B', price='$5')]


async def test_uncached_selectors_warn_once(caplog: pytest.LogCaptureFixture) -> None:
    """Pages whose selectors can't be cached are reported once per schema and tag."""
    extractor = _extractor(_model({'selectors': {'title': {'selector': 'h1::text'}}}))

    with caplog.at_level(logging.WARNING, logger='crawlee'):
        async with extractor:
            for schema, tag in ((_Tagged, 'a'), (_Tagged, 'a'), (_Tagged, 'b'), (_Page, 'a')):
                await extractor.extract('<h1>T</h1>', schema, cache_tag=tag)

    assert [record.args for record in caplog.records] == [('_Tagged', 'a'), ('_Tagged', 'b'), ('_Page', 'a')]


async def test_fallback_runs_outside_lock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pages whose selector generation fails use the fallback at the same time."""
    barrier = asyncio.Barrier(2)

    async def extract(*_: Any, **__: Any) -> _Item:
        await barrier.wait()
        return _Item(name='from-fallback')

    fallback = PydanticAiDirectExtractor(TestModel())
    monkeypatch.setattr(fallback, 'extract', AsyncMock(side_effect=extract))
    bad_plan = {'selectors': {'name': {'selector': '.absent::text'}}}

    async with _extractor(_model(bad_plan), fallback=fallback, retries=0) as extractor, asyncio.timeout(5):
        results = await asyncio.gather(*(extractor.extract(NAME_HTML, _Item, cache_tag='test') for _ in range(2)))

    assert results == [_Item(name='from-fallback')] * 2


async def test_unsupported_schema_delegates_to_fallback() -> None:
    fallback = PydanticAiDirectExtractor(TestModel(custom_output_args={'data': {'k': 'v'}}))

    async with _extractor(fallback=fallback) as extractor:
        result = await extractor.extract('<div></div>', _Mapping)

    assert result == _Mapping(data={'k': 'v'})


async def test_generation_failure_delegates_to_fallback() -> None:
    # The selector matches nothing, so generation fails and the extractor degrades to the fallback.
    bad_plan = {'selectors': {'name': {'selector': '.absent::text'}}}
    fallback = PydanticAiDirectExtractor(TestModel(custom_output_args={'name': 'from-fallback'}))

    async with _extractor(_model(bad_plan), fallback=fallback, retries=0) as extractor:
        result = await extractor.extract(NAME_HTML, _Item, cache_tag='test')

    assert result == _Item(name='from-fallback')


async def test_generation_failure_raises() -> None:
    bad_plan = {'selectors': {'name': {'selector': '.absent::text'}}}

    async with _extractor(_model(bad_plan), retries=0) as extractor:
        with pytest.raises(UnexpectedModelBehavior):
            await extractor.extract(NAME_HTML, _Item, cache_tag='test')


async def test_text_scope_uses_fallback() -> None:
    """A scope that selects text instead of an element leaves the page to the fallback."""
    fallback = PydanticAiDirectExtractor(TestModel(custom_output_args={'name': 'X'}))

    async with _extractor(_model(NAME_SELECTORS), fallback=fallback, retries=0) as extractor:
        result = await extractor.extract(NAME_HTML, _Item, scope='.n::text')

    assert result == _Item(name='X')


async def test_scope_raises() -> None:
    async with _extractor() as extractor:
        with pytest.raises(ValueError, match='matched nothing'):
            await extractor.extract('<div>x</div>', _Item, scope='.missing')


async def test_fallback_shares_usage_accumulator() -> None:
    fallback = PydanticAiDirectExtractor(TestModel())
    extractor = _extractor(fallback=fallback)

    async with extractor:
        assert fallback.ai_usage is extractor.ai_usage


async def test_set_ai_usage_reshares_with_fallback() -> None:
    """An entered extractor shares the usage accumulator it adopts with its fallback."""
    fallback = PydanticAiDirectExtractor(TestModel())
    extractor = _extractor(fallback=fallback)
    new_usage = PydanticAiUsageStats()

    async with extractor:
        extractor.set_ai_usage(new_usage)

        assert extractor.ai_usage is new_usage
        assert fallback.ai_usage is new_usage


async def test_set_ai_usage_leaves_held_fallback() -> None:
    """An extractor that isn't entered adopts a usage accumulator without taking a fallback another one holds."""
    fallback = PydanticAiDirectExtractor(TestModel())
    first = _extractor(fallback=fallback)
    second = _extractor(fallback=fallback)

    async with first:
        second.set_ai_usage(PydanticAiUsageStats())

        assert fallback.ai_usage is first.ai_usage


async def test_active_state() -> None:
    extractor = _extractor()

    assert extractor.active is False
    async with extractor:
        assert extractor.active is True
    assert extractor.active is False


@pytest.mark.parametrize(
    'make_fallback',
    [
        pytest.param(lambda: PydanticAiDirectExtractor(TestModel()), id='direct'),
        pytest.param(_extractor, id='selector'),
    ],
)
async def test_enter_propagates_to_fallback(make_fallback: Callable[[], IPydanticAiHtmlExtractor]) -> None:
    """Entering the extractor enters its fallback, and exiting exits it."""
    fallback = make_fallback()

    async with _extractor(fallback=fallback):
        assert fallback.active is True
    assert fallback.active is False


async def test_fallback_enter_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fallback that fails to enter leaves the extractor inactive and its selector cache unloaded."""
    monkeypatch.setattr(PydanticAiDirectExtractor, '__aenter__', AsyncMock(side_effect=RuntimeError('fallback failed')))
    extractor = _extractor(fallback=PydanticAiDirectExtractor(TestModel()))

    with pytest.raises(RuntimeError, match='fallback failed'):
        await extractor.__aenter__()

    assert extractor.active is False
    assert extractor._selector_cache.is_initialized is False


async def test_failed_cache_load_exits_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """A selector cache that fails to load leaves the extractor and its fallback inactive."""
    fallback = PydanticAiDirectExtractor(TestModel())
    extractor = _extractor(fallback=fallback)
    monkeypatch.setattr(extractor._selector_cache, 'initialize', AsyncMock(side_effect=RuntimeError('load failed')))

    with pytest.raises(RuntimeError, match='load failed'):
        await extractor.__aenter__()

    assert extractor.active is False
    assert fallback.active is False


async def test_fallback_exit_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fallback that fails to exit still leaves the extractor inactive and its selector cache closed."""
    monkeypatch.setattr(PydanticAiDirectExtractor, '__aexit__', AsyncMock(side_effect=RuntimeError('fallback failed')))
    extractor = _extractor(fallback=PydanticAiDirectExtractor(TestModel()))

    with pytest.raises(RuntimeError, match='fallback failed'):
        async with extractor:
            pass

    assert extractor.active is False
    assert extractor._selector_cache.is_initialized is False


async def test_fallback_held_by_another_extractor() -> None:
    """Entering an extractor whose fallback another one holds fails and leaves the fallback with the holder."""
    fallback = PydanticAiDirectExtractor(TestModel())
    first = _extractor(fallback=fallback)
    second = _extractor(fallback=fallback)

    async with first:
        with pytest.raises(RuntimeError, match='already active'):
            await second.__aenter__()

        assert second.active is False
        assert fallback.active is True
        assert fallback.ai_usage is first.ai_usage


async def test_fallback_used_in_turn() -> None:
    """Extractors that use one fallback in turn each count its usage into their own `ai_usage`."""
    fallback = PydanticAiDirectExtractor(TestModel(custom_output_args={'data': {'k': 'v'}}))
    first = _extractor(fallback=fallback)
    second = _extractor(fallback=fallback)

    async with first:
        await first.extract('<div></div>', _Mapping)
    async with second:
        await second.extract('<div></div>', _Mapping)

    assert first.ai_usage.requests == 1
    assert second.ai_usage.requests == 1


async def test_double_enter_raises() -> None:
    extractor = _extractor()

    async with extractor:
        with pytest.raises(RuntimeError, match='already active'):
            await extractor.__aenter__()


async def test_exit_without_enter_raises() -> None:
    extractor = _extractor()

    with pytest.raises(RuntimeError, match='not active'):
        await extractor.__aexit__(None, None, None)


async def test_reenter_keeps_cached_selectors() -> None:
    """An extractor entered a second time keeps its cached selectors and closes the cache on exit again."""
    extractor = _extractor(_model(NAME_SELECTORS))

    async with extractor:
        await extractor.extract(NAME_HTML, _Item, cache_tag='test')
    async with extractor:
        assert await extractor.extract(NAME_HTML, _Item, cache_tag='test') == _Item(name='X')

    assert extractor.ai_usage.requests == 1
    assert extractor._selector_cache.is_initialized is False


async def test_cache_persists_across_instances() -> None:
    async with PydanticAiSelectorExtractor(_model(NAME_SELECTORS), kvs_cache_key='shared-cache') as first:
        assert await first.extract(NAME_HTML, _Item, cache_tag='test') == _Item(name='X')
        assert first.ai_usage.requests == 1

    # A fresh instance loads the cache from the KeyValueStore and serves without calling the model.
    async with PydanticAiSelectorExtractor(_model(NAME_SELECTORS), kvs_cache_key='shared-cache') as second:
        assert await second.extract(NAME_HTML, _Item, cache_tag='test') == _Item(name='X')
        assert second.ai_usage.requests == 0


async def test_malformed_cached_plan_is_skipped() -> None:
    """A selector in the persisted record that isn't valid CSS doesn't break the extraction."""
    async with PydanticAiSelectorExtractor(_model({'selectors': TAGGED_SELECTORS})) as extractor:
        await extractor.extract('<h1>T</h1><i class="tag">a</i>', _Tagged)

    kvs = await KeyValueStore.open()
    record = json.dumps(await kvs.get_value('CRAWLEE_AI_SELECTORS'))
    await kvs.set_value('CRAWLEE_AI_SELECTORS', json.loads(record.replace('h1::text', 'h1[')))

    async with PydanticAiSelectorExtractor(_model({'selectors': TITLE_SELECTORS})) as extractor:
        result = await extractor.extract('<h1>T2</h1>', _Tagged)

    assert 'h1::text' in record
    assert result == _Tagged(title='T2', tags=[])


async def test_cache_persists_under_default_key() -> None:
    """Without a `kvs_cache_key`, the selector cache is persisted under `CRAWLEE_AI_SELECTORS`."""
    async with PydanticAiSelectorExtractor(_model(NAME_SELECTORS)) as extractor:
        await extractor.extract(NAME_HTML, _Item, cache_tag='test')

    kvs = await KeyValueStore.open()
    assert await kvs.get_value('CRAWLEE_AI_SELECTORS') is not None


async def test_extract_needs_entered_extractor() -> None:
    """An extractor that isn't entered with `async with` refuses to extract."""
    with pytest.raises(RuntimeError, match='not active'):
        await _extractor(_model(NAME_SELECTORS)).extract(NAME_HTML, _Item)
