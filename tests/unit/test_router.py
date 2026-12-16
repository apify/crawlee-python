from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import TYPE_CHECKING, Any, Literal
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import BaseModel, ConfigDict, Field, computed_field

from crawlee import Request
from crawlee._types import BasicCrawlingContext
from crawlee.errors import RequestValidationError
from crawlee.router import Router
from crawlee.sessions import Session

if TYPE_CHECKING:
    from collections.abc import Mapping


class MockContext(BasicCrawlingContext):
    def __init__(self, *, label: str | None, user_data: Mapping[str, Any] | None = None) -> None:
        super().__init__(
            request=Request.from_url(url='https://example.com/', user_data={**(user_data or {}), 'label': label}),
            session=Session(),
            send_request=AsyncMock(),
            add_requests=AsyncMock(),
            proxy_info=AsyncMock(),
            push_data=AsyncMock(),
            use_state=AsyncMock(),
            get_key_value_store=AsyncMock(),
            log=logging.getLogger(),
            register_deferred_cleanup=lambda _: None,
            extend_timeout=AsyncMock(),
        )


async def test_router_no_handlers() -> None:
    router = Router[MockContext]()

    with pytest.raises(RuntimeError):
        await router(MockContext(label=None))


async def test_router_no_default_handler() -> None:
    router = Router[MockContext]()
    mock_handler = Mock()

    @router.handler('A')
    async def handler_a(_context: MockContext) -> None:
        mock_handler()

    with pytest.raises(RuntimeError):
        await router(MockContext(label='B'))

    mock_handler.assert_not_called()


async def test_router_default_handler_invoked() -> None:
    router = Router[MockContext]()
    mock_default_handler = Mock()
    mock_handler_a = Mock()

    @router.handler('A')
    async def handler_a(_context: MockContext) -> None:
        mock_handler_a()

    @router.default_handler
    async def default_handler(_context: MockContext) -> None:
        mock_default_handler()

    await router(MockContext(label='B'))

    mock_default_handler.assert_called()
    mock_handler_a.assert_not_called()


async def test_router_specific_handler_invoked() -> None:
    router = Router[MockContext]()
    mock_default_handler = Mock()
    mock_handler_a = Mock()
    mock_handler_b = Mock()

    @router.handler('A')
    async def handler_a(_context: MockContext) -> None:
        mock_handler_a()

    @router.handler('B')
    async def handler_b(_context: MockContext) -> None:
        mock_handler_b()

    @router.default_handler
    async def default_handler(_context: MockContext) -> None:
        mock_default_handler()

    await router(MockContext(label='B'))

    mock_default_handler.assert_not_called()
    mock_handler_a.assert_not_called()
    mock_handler_b.assert_called()


async def test_router_handler_not_nullified() -> None:
    router = Router[MockContext]()

    @router.handler('A')
    async def handler_a(_context: MockContext) -> None:
        pass

    assert handler_a is not None


async def test_router_multi_labelled_handler() -> None:
    router = Router[MockContext]()
    mock_handler = Mock()

    @router.handler('A')
    @router.handler('B')
    async def handler(_context: MockContext) -> None:
        mock_handler(_context.request.label)

    await router(MockContext(label='A'))
    mock_handler.assert_called_with('A')
    await router(MockContext(label='B'))
    mock_handler.assert_called_with('B')
    assert mock_handler.call_count == 2


async def test_router_use_middleware() -> None:
    router = Router[MockContext]()
    mock_middleware = Mock()
    mock_default_handler = Mock()

    @router.use
    async def middleware_1(_context: MockContext) -> None:
        mock_middleware(call='middleware_1')

    @router.use
    async def middleware_2(_context: MockContext) -> None:
        mock_middleware(call='middleware_2')

    @router.default_handler
    async def default_handler(_context: MockContext) -> None:
        mock_default_handler()

    await router(MockContext(label=None))

    assert mock_middleware.call_count == 2
    mock_middleware.assert_any_call(call='middleware_1')
    mock_middleware.assert_any_call(call='middleware_2')
    mock_default_handler.assert_called_once()
    # Check order of middleware execution
    assert mock_middleware.call_args_list[0][1] == {'call': 'middleware_1'}
    assert mock_middleware.call_args_list[1][1] == {'call': 'middleware_2'}


async def test_router_use_middleware_with_label() -> None:
    router = Router[MockContext]()
    mock_middleware = Mock()
    mock_handler = Mock()

    @router.use
    async def middleware_1(_context: MockContext) -> None:
        mock_middleware(call='middleware_1')

    @router.use
    async def middleware_2(_context: MockContext) -> None:
        mock_middleware(call='middleware_2')

    @router.handler('A')
    async def handler_a(_context: MockContext) -> None:
        mock_handler(call='handler_a')

    @router.default_handler
    async def default_handler(_context: MockContext) -> None:
        mock_handler(call='default_handler')

    await router(MockContext(label='A'))
    await router(MockContext(label=None))

    assert mock_middleware.call_count == 4
    assert mock_handler.call_count == 2

    assert mock_middleware.call_args_list[0][1] == {'call': 'middleware_1'}
    assert mock_middleware.call_args_list[1][1] == {'call': 'middleware_2'}
    assert mock_handler.call_args_list[0][1] == {'call': 'handler_a'}
    assert mock_middleware.call_args_list[2][1] == {'call': 'middleware_1'}
    assert mock_middleware.call_args_list[3][1] == {'call': 'middleware_2'}
    assert mock_handler.call_args_list[1][1] == {'call': 'default_handler'}


async def test_router_middleware_order_execution() -> None:
    router = Router[MockContext]()
    mock_execution_order = Mock()

    @router.use
    async def middleware_1(_context: MockContext) -> None:
        mock_execution_order(call='middleware_1')

    @router.use
    async def middleware_2(_context: MockContext) -> None:
        mock_execution_order(call='middleware_2')

    @router.default_handler
    async def default_handler(_context: MockContext) -> None:
        mock_execution_order(call='default_handler')

    await router(MockContext(label=None))

    assert mock_execution_order.call_count == 3
    assert mock_execution_order.call_args_list[0][1] == {'call': 'middleware_1'}
    assert mock_execution_order.call_args_list[1][1] == {'call': 'middleware_2'}
    assert mock_execution_order.call_args_list[2][1] == {'call': 'default_handler'}


async def test_router_middleware_exception_interrupts_chain() -> None:
    router = Router[MockContext]()
    mock_execution_order = Mock()

    @router.use
    async def middleware_1(_context: MockContext) -> None:
        mock_execution_order(call='middleware_1')
        raise ValueError('middleware error')

    @router.use
    async def middleware_2(_context: MockContext) -> None:
        mock_execution_order(call='middleware_2')

    @router.default_handler
    async def default_handler(_context: MockContext) -> None:
        mock_execution_order(call='default_handler')

    with pytest.raises(ValueError, match='middleware error'):
        await router(MockContext(label=None))

    assert mock_execution_order.call_count == 1
    assert mock_execution_order.call_args_list[0][1] == {'call': 'middleware_1'}


async def test_default_handler_with_timeout() -> None:
    """Test that the default handler registered with a timeout is returned and invoked."""
    router = Router[MockContext]()
    mock_default_handler = Mock()

    async def default_handler(_context: MockContext) -> None:
        mock_default_handler()

    registered_handler = router.default_handler(request_handler_timeout=timedelta(seconds=30))(default_handler)

    assert registered_handler is default_handler

    await router(MockContext(label=None))

    mock_default_handler.assert_called_once()


@pytest.mark.parametrize(
    'label',
    [
        pytest.param(None, id='default-handler'),
        pytest.param('LABEL', id='label-handler'),
    ],
)
async def test_reused_decorator_raises(label: str | None) -> None:
    """Test that applying a registering decorator a second time raises and keeps the first handler."""
    router = Router[MockContext]()
    if label is None:
        decorator = router.default_handler(request_handler_timeout=timedelta(seconds=30))
    else:
        decorator = router.handler(label, request_handler_timeout=timedelta(seconds=30))

    first_handler = AsyncMock()
    decorator(first_handler)

    with pytest.raises(RuntimeError, match='already'):
        decorator(AsyncMock())

    await router(MockContext(label=label))

    first_handler.assert_awaited_once()


@pytest.mark.parametrize(
    ('label', 'expected_timeout'),
    [
        pytest.param('SLOW', timedelta(seconds=10), id='handler-with-timeout'),
        pytest.param('PLAIN', None, id='handler-without-timeout'),
        pytest.param('UNKNOWN', timedelta(seconds=30), id='unknown-label-falls-back-to-default-handler'),
        pytest.param(None, timedelta(seconds=30), id='no-label-falls-back-to-default-handler'),
    ],
)
def test_router_timeout_by_label(label: str | None, expected_timeout: timedelta | None) -> None:
    """Test that the timeout is taken from the handler that the router would invoke for the label."""
    router = Router[MockContext]()

    @router.handler('SLOW', request_handler_timeout=timedelta(seconds=10))
    async def slow_handler(_context: MockContext) -> None:
        pass

    @router.handler('PLAIN')
    async def plain_handler(_context: MockContext) -> None:
        pass

    @router.default_handler(request_handler_timeout=timedelta(seconds=30))
    async def default_handler(_context: MockContext) -> None:
        pass

    assert router.get_request_handler_timeout(label) == expected_timeout


@pytest.mark.parametrize(
    ('handler_timeout', 'default_handler_timeout', 'expected_timeout'),
    [
        pytest.param(None, None, None, id='no-overrides'),
        pytest.param(timedelta(seconds=10), None, timedelta(seconds=10), id='handler-only'),
        pytest.param(timedelta(seconds=10), timedelta(seconds=30), timedelta(seconds=30), id='default-is-longest'),
        pytest.param(timedelta(seconds=60), timedelta(seconds=30), timedelta(seconds=60), id='handler-is-longest'),
    ],
)
def test_router_max_handler_timeout(
    handler_timeout: timedelta | None, default_handler_timeout: timedelta | None, expected_timeout: timedelta | None
) -> None:
    """Test that the longest timeout of all handlers is returned, including the default handler."""
    router = Router[MockContext]()

    @router.handler('LABEL', request_handler_timeout=handler_timeout)
    async def handler(_context: MockContext) -> None:
        pass

    @router.default_handler(request_handler_timeout=default_handler_timeout)
    async def default_handler(_context: MockContext) -> None:
        pass

    assert router.get_max_request_handler_timeout() == expected_timeout


class Product(BaseModel):
    sku: str
    price: float = 1.5


class ProductWithLabel(BaseModel):
    label: Literal['PRODUCT']
    sku: str


class StrictProduct(BaseModel):
    """A model whose dump differs from its input: an alias, a computed field and a date that is stored as a string."""

    model_config = ConfigDict(extra='forbid', strict=True)

    product_id: int = Field(validation_alias='productId', serialization_alias='id')
    released: date

    @computed_field
    @property
    def url(self) -> str:
        return f'https://example.com/{self.product_id}'


@pytest.mark.parametrize(
    ('model', 'user_data', 'expected_user_data'),
    [
        pytest.param(Product, {'sku': 'a', 'price': '42'}, {'sku': 'a', 'price': 42.0}, id='coerced-value'),
        pytest.param(Product, {'sku': 'a'}, {'sku': 'a', 'price': 1.5}, id='default-value'),
        pytest.param(Product, {'sku': 'a', 'price': 2, 'x': 1}, {'sku': 'a', 'price': 2.0}, id='undeclared-key'),
        pytest.param(ProductWithLabel, {'sku': 'a'}, {'sku': 'a'}, id='declared-label'),
        pytest.param(
            StrictProduct,
            {'productId': 1, 'released': '2026-01-31'},
            {'product_id': 1, 'released': '2026-01-31'},
            id='strict-model-with-aliases',
        ),
    ],
)
async def test_user_data_replaced_with_parsed(
    model: type[BaseModel], user_data: dict[str, Any], expected_user_data: dict[str, Any]
) -> None:
    """Test that the handler gets the parsed `user_data`, and that a retry of the stored request gets the same data."""
    router = Router[MockContext]()
    handler = AsyncMock()
    router.handler('PRODUCT', user_data_model=model)(handler)
    context = MockContext(label='PRODUCT', user_data=user_data)
    context.request.crawl_depth = 3

    await router(context)

    assert dict(context.request.user_data) == {**expected_user_data, 'label': 'PRODUCT'}
    assert context.request.label == 'PRODUCT'
    assert context.request.crawl_depth == 3

    stored_request = Request.model_validate_json(context.request.model_dump_json(by_alias=True))
    retry_context = MockContext(label='PRODUCT', user_data=dict(stored_request.user_data))
    await router(retry_context)

    assert handler.await_count == 2
    assert dict(retry_context.request.user_data) == {**expected_user_data, 'label': 'PRODUCT'}


@pytest.mark.parametrize(
    ('model', 'user_data', 'expected_location'),
    [
        pytest.param(Product, {}, ('sku',), id='missing-key'),
        pytest.param(Product, {'sku': 1}, ('sku',), id='wrong-type'),
        pytest.param(
            StrictProduct,
            {'productId': 1, 'released': '2026-01-31', 'extra': 1},
            ('extra',),
            id='forbidden-key',
        ),
    ],
)
async def test_invalid_user_data_raises(
    model: type[BaseModel], user_data: dict[str, Any], expected_location: tuple[str, ...]
) -> None:
    """Test that invalid `user_data` raises before any middleware or the handler runs."""
    router = Router[MockContext]()
    middleware = AsyncMock()
    handler = AsyncMock()
    router.use(middleware)
    router.handler('PRODUCT', user_data_model=model)(handler)

    with pytest.raises(RequestValidationError, match='label `PRODUCT` failed validation') as exc_info:
        await router(MockContext(label='PRODUCT', user_data=user_data))

    assert exc_info.value.label == 'PRODUCT'
    assert [error['loc'] for error in exc_info.value.errors] == [expected_location]
    middleware.assert_not_awaited()
    handler.assert_not_awaited()


@pytest.mark.parametrize(
    ('label', 'expected_model'),
    [
        pytest.param('PRODUCT', Product, id='handler-with-model'),
        pytest.param('PLAIN', None, id='handler-without-model'),
        pytest.param('UNKNOWN', ProductWithLabel, id='unknown-label-falls-back-to-default-handler'),
        pytest.param(None, ProductWithLabel, id='no-label-falls-back-to-default-handler'),
    ],
)
def test_user_data_model_by_label(label: str | None, expected_model: type[BaseModel] | None) -> None:
    """Test that the model is taken from the handler that the router would invoke for the label."""
    router = Router[MockContext]()
    router.handler('PRODUCT', user_data_model=Product)(AsyncMock())
    router.handler('PLAIN')(AsyncMock())
    router.default_handler(user_data_model=ProductWithLabel)(AsyncMock())

    assert router.get_user_data_model(label) is expected_model


async def test_label_changed_by_middleware_validated() -> None:
    """Test that a request relabeled by a middleware is validated against the model of its new handler."""
    router = Router[MockContext]()
    handler = AsyncMock()

    @router.use
    async def relabel(context: MockContext) -> None:
        context.request.user_data['label'] = 'PRODUCT'

    router.handler('PRODUCT', user_data_model=Product)(handler)
    router.default_handler(AsyncMock())

    with pytest.raises(RequestValidationError, match='sku'):
        await router(MockContext(label=None))

    handler.assert_not_awaited()


async def test_user_data_untouched_without_model() -> None:
    """Test that a handler without a model gets the original `user_data`."""
    router = Router[MockContext]()
    router.handler('PRODUCT')(AsyncMock())
    context = MockContext(label='PRODUCT', user_data={'sku': 1})
    user_data = context.request.user_data

    await router(context)

    assert context.request.user_data is user_data
