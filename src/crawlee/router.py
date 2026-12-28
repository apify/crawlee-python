from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Generic, TypeVar, cast, overload

from pydantic import BaseModel, ValidationError
from pydantic_core import to_json

from crawlee._request import Request, RequestState, UserData
from crawlee._types import BasicCrawlingContext
from crawlee._utils.docs import docs_group

if TYPE_CHECKING:
    from datetime import timedelta

__all__ = ['Router']

from crawlee.errors import MissingRouteError, RequestValidationError, UserHandlerTimeoutError

TCrawlingContext = TypeVar('TCrawlingContext', bound=BasicCrawlingContext)
TUserDataModel = TypeVar('TUserDataModel', bound=BaseModel)
RequestHandler = Callable[[TCrawlingContext], Awaitable[None]]
UserDataRequestHandler = Callable[[TCrawlingContext, TUserDataModel], Awaitable[None]]


@dataclass(frozen=True)
class _Route:
    handler: Callable[..., Awaitable[None]]
    """Takes the crawling context, and also the `user_data_model` instance when the route has a model."""

    request_handler_timeout: timedelta | None
    user_data_model: type[BaseModel] | None


@docs_group('Other')
class Router(Generic[TCrawlingContext]):
    """A request dispatching system that routes requests to registered handlers based on their labels.

    The `Router` allows you to define and register request handlers for specific labels. When a request is received,
    the router invokes the corresponding `request_handler` based on the request's `label`. If no matching handler
    is found, the default handler is used. A handler can get its own `request_handler_timeout`, overriding the
    crawler's, and a `user_data_model`, a Pydantic model for the `user_data` of its requests.

    ### Usage

    ```python
    from datetime import timedelta

    from pydantic import BaseModel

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


    class ProductUserData(BaseModel):
        category: str


    # Handler for product requests, where `product` is `context.request.user_data`, parsed as `ProductUserData`
    @router.handler(label='product', user_data_model=ProductUserData)
    async def product_handler(context: HttpCrawlingContext, product: ProductUserData) -> None:
        context.log.info('Product %s from category %s ...', context.request.url, product.category)


    async def main() -> None:
        crawler = HttpCrawler(request_handler=router)
        await crawler.run()
    """

    def __init__(self) -> None:
        self._default_route: _Route | None = None
        self._routes_by_label = dict[str, _Route]()
        self._middlewares = list[RequestHandler[TCrawlingContext]]()

    @overload
    def default_handler(
        self, handler: RequestHandler[TCrawlingContext], *, request_handler_timeout: timedelta | None = None
    ) -> RequestHandler[TCrawlingContext]: ...

    @overload
    def default_handler(
        self, *, request_handler_timeout: timedelta | None = None
    ) -> Callable[[RequestHandler[TCrawlingContext]], RequestHandler[TCrawlingContext]]: ...

    @overload
    def default_handler(
        self,
        handler: UserDataRequestHandler[TCrawlingContext, TUserDataModel],
        *,
        request_handler_timeout: timedelta | None = None,
        user_data_model: type[TUserDataModel],
    ) -> UserDataRequestHandler[TCrawlingContext, TUserDataModel]: ...

    @overload
    def default_handler(
        self, *, request_handler_timeout: timedelta | None = None, user_data_model: type[TUserDataModel]
    ) -> Callable[
        [UserDataRequestHandler[TCrawlingContext, TUserDataModel]],
        UserDataRequestHandler[TCrawlingContext, TUserDataModel],
    ]: ...

    def default_handler(
        self,
        handler: Callable[..., Awaitable[None]] | None = None,
        *,
        request_handler_timeout: timedelta | None = None,
        user_data_model: type[BaseModel] | None = None,
    ) -> Callable[..., Any]:
        """Register a default request handler.

        The default request handler is invoked for requests that have either no label or a label for which we have
        no matching handler. Use it as a decorator, either directly or called with options.

        Args:
            handler: The request handler to register.
            request_handler_timeout: Overrides the `request_handler_timeout` of the crawler for this handler.
            user_data_model: The Pydantic model for the `user_data` of the requests, see `handler`.
        """

        def wrapper(handler: Callable[..., Awaitable[None]]) -> Callable[..., Awaitable[None]]:
            if self._default_route is not None:
                raise RuntimeError('A default handler is already configured')

            self._default_route = _Route(handler, request_handler_timeout, user_data_model)
            return handler

        if handler is None:
            return wrapper

        return wrapper(handler)

    @overload
    def handler(
        self, label: str, *, request_handler_timeout: timedelta | None = None
    ) -> Callable[[RequestHandler[TCrawlingContext]], Callable[[TCrawlingContext], Awaitable]]: ...

    @overload
    def handler(
        self, label: str, *, request_handler_timeout: timedelta | None = None, user_data_model: type[TUserDataModel]
    ) -> Callable[
        [UserDataRequestHandler[TCrawlingContext, TUserDataModel]],
        UserDataRequestHandler[TCrawlingContext, TUserDataModel],
    ]: ...

    def handler(
        self,
        label: str,
        *,
        request_handler_timeout: timedelta | None = None,
        user_data_model: type[BaseModel] | None = None,
    ) -> Callable[..., Any]:
        """Register a request handler based on a label.

        This decorator registers a request handler for a specific label. The handler will be invoked only for requests
        that have the exact same label.

        Args:
            label: The label of the requests to handle.
            request_handler_timeout: Overrides the `request_handler_timeout` of the crawler for this handler.
            user_data_model: The Pydantic model for the `user_data` of the requests. The router parses
                `request.user_data` into the model and passes the instance to the handler as its second argument.
                `request.user_data` itself doesn't change. A mismatch raises a `RequestValidationError`, also when the
                request is added through the crawler or the crawling context.
        """

        def wrapper(handler: Callable[..., Awaitable[None]]) -> Callable[..., Awaitable[None]]:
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

    def use(self, middleware: RequestHandler[TCrawlingContext]) -> RequestHandler[TCrawlingContext]:
        """Register a middleware.

        A middleware is a function that is executed before the request handler.
        """
        self._middlewares.append(middleware)
        return middleware

    def validate_user_data(self, request: str | Request) -> BaseModel | None:
        """Validate the `user_data` of a request with the `user_data_model` of the handler for its label.

        Args:
            request: The request to validate. A URL is a request with no label and no `user_data`.

        Returns:
            The model instance, or `None` when the handler has no model or no handler matches the label.

        Raises:
            RequestValidationError: If the `user_data` doesn't match the model.
        """
        if isinstance(request, Request):
            url = request.url
            label = _get_label(request)
            user_data = dict(request.user_data)
        else:
            url = request
            label = None
            user_data = {}

        route = self._get_route(label)
        if route is None or route.user_data_model is None:
            return None

        try:
            return _parse_user_data(route.user_data_model, user_data)
        except ValidationError as e:
            raise RequestValidationError(
                f'The `user_data` of the request to {url} with label `{label}` is invalid: {e}'
            ) from e

    async def __call__(self, context: TCrawlingContext) -> None:
        """Invoke a request handler that matches the request label (or the default).

        Raises:
            MissingRouteError: If no handler matches the request label and there's no default handler.
            RequestValidationError: If the `user_data` doesn't match the `user_data_model` of the handler.
        """
        for middleware in self._middlewares:
            await middleware(context)

        context.request.state = RequestState.REQUEST_HANDLER
        route = self._get_route(context.request.label)
        if route is None:
            raise MissingRouteError(
                f'No handler matches label `{context.request.label}` and no default handler is configured. Register '
                'one with `router.handler()` or `router.default_handler`.'
            )

        try:
            user_data = self.validate_user_data(context.request)
        except RequestValidationError as e:
            e._raised_by_router = True  # noqa: SLF001
            raise

        try:
            if user_data is None:
                return await route.handler(context)
            return await route.handler(context, user_data)
        except TimeoutError as e:
            # Timeout in handler, but not timeout of handler.
            raise UserHandlerTimeoutError('Timeout raised by user defined handler') from e

    def _get_route(self, label: str | None) -> _Route | None:
        """Get the route for requests with the given label, falling back to the default one."""
        if label is not None and label in self._routes_by_label:
            return self._routes_by_label[label]

        return self._default_route


def _get_label(request: Request) -> str | None:
    """Get the label of a request, also when a plain mapping was assigned to its `user_data`."""
    # Only storing the request turns such a mapping into the `UserData` that `Request.label` reads.
    if isinstance(request.user_data, UserData):
        return request.label

    return cast('str | None', request.user_data.get('label'))


def _parse_user_data(model: type[TUserDataModel], user_data: dict[str, Any]) -> TUserDataModel:
    """Create a `model` instance from `user_data`.

    `user_data` holds JSON values, so it's validated as JSON. A strict model then takes an ISO string for a `datetime`
    field.
    """
    try:
        return model.model_validate_json(to_json(user_data))
    except ValidationError as e:
        # A request keeps its label in `user_data`, so a model that forbids extra fields doesn't have to declare it. For
        # a union of such models, the location of the error also names the member.
        label_forbidden = any(
            error['type'] == 'extra_forbidden' and error['loc'][-1:] == ('label',) for error in e.errors()
        )
        if not label_forbidden:
            raise

    unlabeled_user_data = {key: value for key, value in user_data.items() if key != 'label'}
    return model.model_validate_json(to_json(unlabeled_user_data))
