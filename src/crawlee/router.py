from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Generic, TypeVar, overload

from pydantic import ValidationError
from pydantic_core import to_json

from crawlee._request import RequestState, UserData
from crawlee._types import BasicCrawlingContext
from crawlee._utils.docs import docs_group

if TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import timedelta

    from pydantic import BaseModel

    from crawlee._request import Request
    from crawlee._types import JsonSerializable

__all__ = ['Router']

from crawlee.errors import RequestValidationError, UserHandlerTimeoutError

TCrawlingContext = TypeVar('TCrawlingContext', bound=BasicCrawlingContext)
RequestHandler = Callable[[TCrawlingContext], Awaitable[None]]


@dataclass(frozen=True)
class _Route(Generic[TCrawlingContext]):
    handler: RequestHandler[TCrawlingContext]
    request_handler_timeout: timedelta | None
    user_data_model: type[BaseModel] | None


def validate_user_data(
    user_data: Mapping[str, JsonSerializable], *, label: str | None, model: type[BaseModel]
) -> UserData:
    """Validate the `user_data` of a request against the model and return the parsed data.

    The result holds JSON-compatible values under the field names of the model, and it passes the validation again.
    The label and the Crawlee-specific data are kept.

    Args:
        user_data: The data to validate.
        label: The label of the request. The model sees it only when it has a `label` field.
        model: The model to validate the data against.

    Raises:
        RequestValidationError: If the data doesn't match the model.
    """
    data = {key: value for key, value in user_data.items() if key != 'label'}
    if 'label' in model.model_fields:
        data['label'] = label

    try:
        # Requests are stored as JSON, so a strict model has to accept the JSON form of a value, such as a date string.
        parsed = model.model_validate_json(to_json(data), by_alias=True, by_name=True)
    except ValidationError as e:
        raise RequestValidationError(label, e.errors(include_url=False)) from e

    # Computed fields are left out, since the model wouldn't accept them as an input.
    parsed_data = parsed.model_dump(mode='json', round_trip=True)
    parsed_data.pop('label', None)

    result = UserData(**parsed_data)
    if label is not None:
        result['label'] = label
    if isinstance(user_data, UserData):
        result.crawlee_data = user_data.crawlee_data

    return result


@docs_group('Other')
class Router(Generic[TCrawlingContext]):
    """A request dispatching system that routes requests to registered handlers based on their labels.

    The `Router` allows you to define and register request handlers for specific labels. When a request is received,
    the router invokes the corresponding `request_handler` based on the request's `label`. If no matching handler
    is found, the default handler is used. A handler can get its own `request_handler_timeout`, overriding the
    crawler's, and a Pydantic `user_data_model` that validates the `user_data` of its requests.

    ### Usage

    ```python
    from datetime import timedelta

    from crawlee.crawlers import HttpCrawler, HttpCrawlingContext
    from crawlee.router import Router

    router = Router[HttpCrawlingContext]()

    # Middleware executed for every request before the handlers
    @router.use
    async def logging_middleware(context: HttpCrawlingContext) -> None:
        context.log.info('Processing request: %s label=%s', context.request.url, context.request.label)

    # Handler for requests without a matching label handler
    @router.default_handler
    async def default_handler(context: HttpCrawlingContext) -> None:
        context.log.info('Request without label %s ...', context.request.url)


    # Handler for category requests, which take longer than the rest
    @router.handler(label='category', request_handler_timeout=timedelta(minutes=2))
    async def category_handler(context: HttpCrawlingContext) -> None:
        context.log.info('Category request %s ...', context.request.url)


    # Handler for product requests
    @router.handler(label='product')
    async def product_handler(context: HttpCrawlingContext) -> None:
        context.log.info('Product %s ...', context.request.url)


    async def main() -> None:
        crawler = HttpCrawler(request_handler=router)
        await crawler.run()
    """

    def __init__(self) -> None:
        self._default_route: _Route[TCrawlingContext] | None = None
        self._routes_by_label = dict[str, _Route[TCrawlingContext]]()
        self._middlewares = list[RequestHandler[TCrawlingContext]]()

    @overload
    def default_handler(
        self,
        handler: RequestHandler[TCrawlingContext],
        *,
        request_handler_timeout: timedelta | None = None,
        user_data_model: type[BaseModel] | None = None,
    ) -> RequestHandler[TCrawlingContext]: ...

    @overload
    def default_handler(
        self,
        *,
        request_handler_timeout: timedelta | None = None,
        user_data_model: type[BaseModel] | None = None,
    ) -> Callable[[RequestHandler[TCrawlingContext]], RequestHandler[TCrawlingContext]]: ...

    def default_handler(
        self,
        handler: RequestHandler[TCrawlingContext] | None = None,
        *,
        request_handler_timeout: timedelta | None = None,
        user_data_model: type[BaseModel] | None = None,
    ) -> (
        RequestHandler[TCrawlingContext]
        | Callable[[RequestHandler[TCrawlingContext]], RequestHandler[TCrawlingContext]]
    ):
        """Register a default request handler.

        The default request handler is invoked for requests that have either no label or a label for which we have
        no matching handler. Use it as a decorator, either directly or called with options.

        Args:
            handler: The request handler to register.
            request_handler_timeout: Overrides the `request_handler_timeout` of the crawler for this handler.
            user_data_model: Pydantic model that validates the `user_data` of the requests for this handler. See
                `Router.handler` for the details.
        """

        def wrapper(handler: RequestHandler[TCrawlingContext]) -> RequestHandler[TCrawlingContext]:
            if self._default_route is not None:
                raise RuntimeError('A default handler is already configured')

            self._default_route = _Route(handler, request_handler_timeout, user_data_model)
            return handler

        if handler is None:
            return wrapper

        return wrapper(handler)

    def handler(
        self,
        label: str,
        *,
        request_handler_timeout: timedelta | None = None,
        user_data_model: type[BaseModel] | None = None,
    ) -> Callable[[RequestHandler[TCrawlingContext]], Callable[[TCrawlingContext], Awaitable]]:
        """Register a request handler based on a label.

        This decorator registers a request handler for a specific label. The handler will be invoked only for requests
        that have the exact same label.

        Args:
            label: The label of the requests to handle.
            request_handler_timeout: Overrides the `request_handler_timeout` of the crawler for this handler.
            user_data_model: Pydantic model that validates the `user_data` of the requests for this handler, both when
                they are added through the crawler and before they are handled. The parsed data replaces `user_data`,
                with JSON-compatible values stored under the field names of the model. A mismatch raises
                `RequestValidationError`. The model sees the label only when it has a `label` field.
        """

        def wrapper(handler: Callable[[TCrawlingContext], Awaitable]) -> Callable[[TCrawlingContext], Awaitable]:
            if label in self._routes_by_label:
                raise RuntimeError(f'A handler for label `{label}` is already registered')

            self._routes_by_label[label] = _Route(handler, request_handler_timeout, user_data_model)
            return handler

        return wrapper

    def get_request_handler_timeout(self, label: str | None) -> timedelta | None:
        """Get the `request_handler_timeout` of the handler for requests with the given label.

        Returns `None` when the handler doesn't override the timeout of the crawler.
        """
        route = self._get_route(label)
        return None if route is None else route.request_handler_timeout

    def get_max_request_handler_timeout(self) -> timedelta | None:
        """Get the longest `request_handler_timeout` of all handlers, or `None` when no handler overrides it."""
        routes = list(self._routes_by_label.values())
        if self._default_route is not None:
            routes.append(self._default_route)

        timeouts = [route.request_handler_timeout for route in routes if route.request_handler_timeout is not None]
        return max(timeouts, default=None)

    def get_user_data_model(self, label: str | None) -> type[BaseModel] | None:
        """Get the `user_data_model` of the handler for requests with the given label.

        Returns `None` when the handler doesn't validate `user_data`.
        """
        route = self._get_route(label)
        return None if route is None else route.user_data_model

    def use(self, middleware: RequestHandler[TCrawlingContext]) -> RequestHandler[TCrawlingContext]:
        """Register a middleware.

        A middleware is a function that is executed before the request handler.
        """
        self._middlewares.append(middleware)
        return middleware

    async def __call__(self, context: TCrawlingContext) -> None:
        """Invoke a request handler that matches the request label (or the default)."""
        validated_route = self._get_route(context.request.label)
        self._validate_request(context.request, validated_route)

        for middleware in self._middlewares:
            await middleware(context)

        context.request.state = RequestState.REQUEST_HANDLER
        route = self._get_route(context.request.label)

        # A middleware can change the label, and the new handler can have a different model.
        if route is not validated_route:
            self._validate_request(context.request, route)

        if route is None:
            raise RuntimeError(
                f'No handler matches label `{context.request.label}` and no default handler is configured'
            )

        try:
            return await route.handler(context)
        except TimeoutError as e:
            # Timeout in handler, but not timeout of handler.
            raise UserHandlerTimeoutError('Timeout raised by user defined handler') from e

    @staticmethod
    def _validate_request(request: Request, route: _Route[TCrawlingContext] | None) -> None:
        """Replace the `user_data` of the request with the data parsed by the model of the route, if it has one."""
        if route is not None and route.user_data_model is not None:
            request.user_data = validate_user_data(request.user_data, label=request.label, model=route.user_data_model)

    def _get_route(self, label: str | None) -> _Route[TCrawlingContext] | None:
        """Get the route for requests with the given label, falling back to the default one."""
        if label is not None and label in self._routes_by_label:
            return self._routes_by_label[label]

        return self._default_route
