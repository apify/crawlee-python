from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import BaseModel, ConfigDict, Field, RootModel, ValidationError, create_model

from crawlee import CrawlingRequest, Request
from crawlee._types import BasicCrawlingContext
from crawlee.errors import MissingRouteError, RequestValidationError
from crawlee.router import Router
from crawlee.sessions import Session

if TYPE_CHECKING:
    from collections.abc import Mapping

    from crawlee._types import JsonSerializable


class MockContext(BasicCrawlingContext):
    def __init__(self, *, label: str | None, user_data: Mapping[str, JsonSerializable] | None = None) -> None:
        super().__init__(
            request=CrawlingRequest.from_url(
                url='https://example.com/', user_data={**(user_data or {}), 'label': label}
            ),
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


class ProductData(BaseModel):
    price: float


async def test_router_no_handlers() -> None:
    router = Router[MockContext]()

    with pytest.raises(MissingRouteError):
        await router(MockContext(label=None))


async def test_router_no_default_handler() -> None:
    router = Router[MockContext]()
    mock_handler = Mock()

    @router.handler('A')
    async def handler_a(_context: MockContext) -> None:
        mock_handler()

    with pytest.raises(MissingRouteError, match=r'router\.handler\(\)` or `router\.default_handler'):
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


@pytest.mark.parametrize(
    'label',
    [
        pytest.param('PRODUCT', id='label-handler'),
        pytest.param(None, id='default-handler'),
        pytest.param('UNKNOWN', id='unknown-label-falls-back-to-default-handler'),
    ],
)
async def test_user_data_model_passed_to_handler(label: str | None) -> None:
    """The handler gets the model instance as its second argument, and `request.user_data` keeps the original value."""
    router = Router[MockContext]()
    handler = AsyncMock()
    if label == 'PRODUCT':
        router.handler('PRODUCT', user_data_model=ProductData)(handler)
    else:
        router.default_handler(handler, user_data_model=ProductData)
    context = MockContext(label=label, user_data={'price': '1.5'})

    await router(context)

    handler.assert_awaited_once_with(context, ProductData(price=1.5))
    assert context.request.user_data['price'] == '1.5'


async def test_user_data_mismatch_raises() -> None:
    """A mismatch raises a `RequestValidationError` caused by the Pydantic error, and the handler isn't called."""
    router = Router[MockContext]()
    handler = AsyncMock()
    router.handler('PRODUCT', user_data_model=ProductData)(handler)

    with pytest.raises(RequestValidationError, match=r'https://example\.com/ with label `PRODUCT`') as exc_info:
        await router(MockContext(label='PRODUCT', user_data={'price': 'free'}))

    assert isinstance(exc_info.value.__cause__, ValidationError)
    handler.assert_not_awaited()


async def test_user_data_validated_after_middleware() -> None:
    """The model belongs to the handler of the label that the middlewares leave on the request."""
    router = Router[MockContext]()
    handler = AsyncMock()
    router.handler('PRODUCT', user_data_model=ProductData)(handler)
    router.handler('OTHER')(AsyncMock())

    @router.use
    async def middleware(context: MockContext) -> None:
        context.request.user_data['label'] = 'PRODUCT'
        context.request.user_data['price'] = 2

    context = MockContext(label='OTHER')
    await router(context)

    handler.assert_awaited_once_with(context, ProductData(price=2))


def test_validate_user_data_without_model() -> None:
    """A label whose handler has no model isn't validated with the model of the default handler."""
    router = Router[MockContext]()
    router.handler('PLAIN')(AsyncMock())
    router.default_handler(user_data_model=ProductData)(AsyncMock())

    assert router.validate_user_data(Request.from_url('https://example.com/', label='PLAIN')) is None


def test_validate_user_data_without_route() -> None:
    """A request that no handler matches isn't validated, so adding it doesn't raise."""
    router = Router[MockContext]()
    router.handler('PRODUCT', user_data_model=ProductData)(AsyncMock())

    assert router.validate_user_data(Request.from_url('https://example.com/', label='UNKNOWN')) is None


def test_validate_assigned_user_data() -> None:
    """A plain mapping assigned to `request.user_data` is validated with the model for the label it holds."""
    router = Router[MockContext]()
    router.handler('PRODUCT', user_data_model=ProductData)(AsyncMock())
    request = Request.from_url('https://example.com/')
    request.user_data = {'label': 'PRODUCT', 'price': 1}

    assert router.validate_user_data(request) == ProductData(price=1)


@pytest.mark.parametrize(
    ('model_config', 'fields', 'expected'),
    [
        pytest.param(ConfigDict(extra='forbid'), {}, {}, id='undeclared-with-forbidden-extra'),
        pytest.param(ConfigDict(), {'label': (str, ...)}, {'label': 'PRODUCT'}, id='declared'),
        pytest.param(
            ConfigDict(extra='forbid'),
            {'page_type': (str, Field(validation_alias='label'))},
            {'page_type': 'PRODUCT'},
            id='declared-by-alias',
        ),
    ],
)
def test_user_data_model_label(model_config: ConfigDict, fields: dict[str, Any], expected: dict[str, str]) -> None:
    """A model gets the label when it declares it, and doesn't have to declare it to forbid other extra fields."""
    model = create_model('LabelModel', __config__=model_config, price=(float, ...), **fields)
    router = Router[MockContext]()
    router.handler('PRODUCT', user_data_model=model)(AsyncMock())

    user_data = router.validate_user_data(
        Request.from_url('https://example.com/', label='PRODUCT', user_data={'price': 1})
    )
    assert user_data is not None
    assert user_data.model_dump() == {'price': 1, **expected}


def test_union_user_data_model_label() -> None:
    """The members of a union model don't have to declare the label to forbid other extra fields."""

    class BookData(BaseModel):
        model_config = ConfigDict(extra='forbid')

        pages: int

    class ToyData(BaseModel):
        model_config = ConfigDict(extra='forbid')

        age: int

    model = RootModel[BookData | ToyData]
    router = Router[MockContext]()
    router.handler('PRODUCT', user_data_model=model)(AsyncMock())

    user_data = router.validate_user_data(
        Request.from_url('https://example.com/', label='PRODUCT', user_data={'age': 3})
    )

    assert user_data == model(ToyData(age=3))


def test_declared_label_mismatch_raises() -> None:
    """A label that doesn't match the optional field a model declares for it is rejected."""

    class LabelData(BaseModel):
        label: Literal['PRODUCT'] | None = None

    router = Router[MockContext]()
    router.default_handler(user_data_model=LabelData)(AsyncMock())

    with pytest.raises(RequestValidationError):
        router.validate_user_data(Request.from_url('https://example.com/', label='UNKNOWN'))


def test_forbidden_extra_user_data_raises() -> None:
    """A model that forbids extra fields rejects any undeclared key other than the label."""

    class ForbidData(BaseModel):
        model_config = ConfigDict(extra='forbid')

    router = Router[MockContext]()
    router.handler('PRODUCT', user_data_model=ForbidData)(AsyncMock())

    with pytest.raises(RequestValidationError) as exc_info:
        router.validate_user_data(Request.from_url('https://example.com/', label='PRODUCT', user_data={'sku': 'a'}))

    assert isinstance(exc_info.value.__cause__, ValidationError)
    assert [error['loc'] for error in exc_info.value.__cause__.errors()] == [('sku',)]


def test_strict_user_data_model() -> None:
    """A strict model takes an ISO string for a `datetime` field, since `user_data` can't hold a `datetime`."""

    class StrictData(BaseModel):
        model_config = ConfigDict(strict=True)

        seen_at: datetime

    router = Router[MockContext]()
    router.default_handler(user_data_model=StrictData)(AsyncMock())

    user_data = router.validate_user_data(
        Request.from_url('https://example.com/', user_data={'seen_at': '2026-01-01T00:00:00Z'})
    )

    assert user_data == StrictData(seen_at=datetime(2026, 1, 1, tzinfo=UTC))
