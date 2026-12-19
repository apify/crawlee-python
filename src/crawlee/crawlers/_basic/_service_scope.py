from __future__ import annotations

import functools
import inspect
from typing import TYPE_CHECKING, Any, Protocol, Self

from typing_extensions import override

from crawlee._service_locator import ServiceLocator, active_service_locator
from crawlee.configuration import Configuration
from crawlee.storage_backends import StorageBackend

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

_SCOPED = '__crawlee_service_scope__'
"""Marks a function wrapped by `scope_methods`, so that subclasses don't wrap it again."""


class _ProtocolWithoutInit(Protocol):
    pass


_PROTOCOL_PLACEHOLDER_INIT = vars(_ProtocolWithoutInit)['__init__']
"""The `__init__` that `Protocol` gives a protocol class that doesn't define its own."""


def scope_methods(cls: type) -> None:
    """Run the public methods and `__init__` of a crawler class with the crawler's service locator as the active one.

    The functions `cls` defines are wrapped in place. Those it inherits from a class that isn't wrapped, such as a
    mixin, get their wrapper on `cls`. Properties, static and class methods, generators, asynchronous generators and
    other descriptors stay as they are.
    """
    for name in dir(cls):
        if name.startswith('_') and name != '__init__':
            continue

        owner = next(klass for klass in cls.__mro__ if name in vars(klass))
        function = vars(owner)[name]

        # A `Protocol` base gives its subclasses a placeholder `__init__`, which runs the next `__init__` in the MRO
        # only while it's still the `__init__` of the class.
        if function is _PROTOCOL_PLACEHOLDER_INIT:
            continue

        if (
            inspect.isfunction(function)
            and not getattr(function, _SCOPED, False)
            and not inspect.isgeneratorfunction(function)
            and not inspect.isasyncgenfunction(function)
        ):
            setattr(cls, name, _scoped(function))


def _scoped(function: Callable[..., Any]) -> Callable[..., Any]:
    scoped: Callable[..., Any]

    if inspect.iscoroutinefunction(function):

        @functools.wraps(function)
        async def scoped_coroutine_function(self: Any, /, *args: Any, **kwargs: Any) -> Any:
            token = active_service_locator.set(self._service_locator)
            try:
                return await function(self, *args, **kwargs)
            finally:
                active_service_locator.reset(token)

        scoped = scoped_coroutine_function

    else:

        @functools.wraps(function)
        def scoped_function(self: Any, /, *args: Any, **kwargs: Any) -> Any:
            token = active_service_locator.set(self._service_locator)
            try:
                result = function(self, *args, **kwargs)
            finally:
                active_service_locator.reset(token)

            # A sync function can return a coroutine, such as an `async def` method under a sync decorator. Its body
            # runs when it's awaited, so the scope goes with it.
            if inspect.iscoroutine(result):
                return _await_in_scope(self._service_locator, result)

            return result

        scoped = scoped_function

    setattr(scoped, _SCOPED, True)
    return scoped


async def _await_in_scope(locator: ServiceLocator, coroutine: Coroutine[Any, Any, Any]) -> Any:
    token = active_service_locator.set(locator)
    try:
        return await coroutine
    finally:
        active_service_locator.reset(token)


class _CrawlerServiceLocator(ServiceLocator):
    """The service locator of a crawler.

    It takes the services passed to the crawler class only once something uses them, so that a subclass can still pass
    other ones to `BasicCrawler.__init__`. The services it isn't given come from another service locator on first use.
    """

    def __init__(
        self,
        *,
        configuration: Configuration | None,
        storage_backend: StorageBackend | None,
        fallback: ServiceLocator,
    ) -> None:
        super().__init__()
        self._passed_configuration = configuration
        self._passed_storage_backend = storage_backend
        self._fallback = fallback

    @override
    def get_configuration(self) -> Configuration:
        if self._configuration is None:
            passed = self._passed_configuration
            self._configuration = passed if passed is not None else self._fallback.get_configuration()

        return self._configuration

    @override
    def get_storage_backend(self) -> StorageBackend:
        if self._storage_backend is None:
            passed = self._passed_storage_backend
            self._storage_backend = passed if passed is not None else self._fallback.get_storage_backend()

        return self._storage_backend


class _ServiceScopedCrawler:
    """Give each crawler a service locator of its own and run its methods with it.

    A base class of `BasicCrawler`, so that the signature of a crawler class comes from its `__init__`.
    """

    _service_locator: ServiceLocator
    """The services of the crawler, active while its public methods and `__init__` run."""

    def __new__(cls, *_args: Any, **kwargs: Any) -> Self:
        """Create the crawler with its service locator, so that the whole `__init__` of a subclass runs with it.

        The services the call doesn't pass come from the service locator active here, once the crawler uses them.
        """
        crawler = super().__new__(cls)
        configuration = kwargs.get('configuration')
        storage_backend = kwargs.get('storage_backend')
        # A subclass can take keywords of these names for values of its own.
        crawler._service_locator = _CrawlerServiceLocator(
            configuration=configuration if isinstance(configuration, Configuration) else None,
            storage_backend=storage_backend if isinstance(storage_backend, StorageBackend) else None,
            fallback=active_service_locator.get(),
        )
        return crawler

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Run the public methods and `__init__` of the subclass with the crawler's service locator."""
        super().__init_subclass__(**kwargs)
        scope_methods(cls)
