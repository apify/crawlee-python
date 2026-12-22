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
"""Marks a function wrapped by `scope_methods`, so that subclasses don't wrap it again.

The value is the wrapper itself, since `functools.wraps` copies the mark to a function that wraps a scoped one.
"""


class _ProtocolWithoutInit(Protocol):
    pass


_PROTOCOL_PLACEHOLDER_INIT = vars(_ProtocolWithoutInit)['__init__']
"""The `__init__` that `Protocol` gives a protocol class that doesn't define its own."""


def scope_methods(cls: type) -> None:
    """Run the public methods and `__init__` of a crawler class with the crawler's service locator as the active one.

    The functions `cls` defines are wrapped in place. Those it inherits from a class that isn't wrapped, such as a
    mixin, get a wrapper on `cls` that calls the next one in the MRO of the instance, so that a subclass whose other
    bases override them keeps its lookup order. Abstract methods of abstract base classes, properties, static and
    class methods, generators, asynchronous generators and other descriptors stay as they are.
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

        # An abstract method of an abstract base class has nothing to run, and `functools.wraps` would copy its abstract
        # mark to the wrapper, which then hides the implementation that another base of a subclass provides.
        if (
            inspect.isfunction(function)
            and getattr(function, _SCOPED, None) is not function
            and name not in getattr(owner, '__abstractmethods__', ())
            and not inspect.isgeneratorfunction(function)
            and not inspect.isasyncgenfunction(function)
        ):
            inherited_by = None if owner is cls else cls
            setattr(cls, name, _scoped(function, name=name, inherited_by=inherited_by))


def _scoped(function: Callable[..., Any], *, name: str, inherited_by: type[Any] | None) -> Callable[..., Any]:
    """Wrap `function` to run with the crawler's service locator.

    For a function that `inherited_by` inherits, the wrapper calls `name` on the class after `inherited_by` in the MRO
    of the instance, which is `function` unless a later subclass has another base that overrides it.
    """
    call: Callable[..., Any]
    scoped: Callable[..., Any]

    if inherited_by is None:
        call = function

    else:

        def call(self: Any, /, *args: Any, **kwargs: Any) -> Any:
            return getattr(super(inherited_by, self), name)(*args, **kwargs)

    if inspect.iscoroutinefunction(function):

        @functools.wraps(function)
        async def scoped_coroutine_function(self: Any, /, *args: Any, **kwargs: Any) -> Any:
            token = active_service_locator.set(self._service_locator)
            try:
                return await call(self, *args, **kwargs)
            finally:
                active_service_locator.reset(token)

        scoped = scoped_coroutine_function

    else:

        @functools.wraps(function)
        def scoped_function(self: Any, /, *args: Any, **kwargs: Any) -> Any:
            token = active_service_locator.set(self._service_locator)
            try:
                result = call(self, *args, **kwargs)
            finally:
                active_service_locator.reset(token)

            # A sync function can return a coroutine, such as an `async def` method under a sync decorator. Its body
            # runs when it's awaited, so the scope goes with it.
            if inspect.iscoroutine(result):
                return _await_in_scope(self._service_locator, result)

            return result

        scoped = scoped_function

    setattr(scoped, _SCOPED, scoped)
    return scoped


async def _await_in_scope(locator: ServiceLocator, coroutine: Coroutine[Any, Any, Any]) -> Any:
    token = active_service_locator.set(locator)
    try:
        return await coroutine
    finally:
        active_service_locator.reset(token)


class _CrawlerServiceLocator(ServiceLocator):
    """The service locator of a crawler.

    The services it isn't given come from another service locator on first use. The services passed to the `__init__`
    of a crawler class replace those the crawler has, so that a subclass can pass other ones than those passed to the
    class, also after its code read them.
    """

    def __init__(
        self,
        *,
        configuration: Configuration | None,
        storage_backend: StorageBackend | None,
        fallback: ServiceLocator,
    ) -> None:
        super().__init__(configuration=configuration, storage_backend=storage_backend)
        self._fallback = fallback

    @override
    def get_configuration(self) -> Configuration:
        if self._configuration is None:
            self._configuration = self._fallback.get_configuration()

        return self._configuration

    @override
    def get_storage_backend(self) -> StorageBackend:
        if self._storage_backend is None:
            self._storage_backend = self._fallback.get_storage_backend()

        return self._storage_backend

    def set_init_configuration(self, configuration: Configuration) -> None:
        """Set the configuration passed to the `__init__` of a crawler class, in place of the one the crawler has.

        Args:
            configuration: The configuration passed to `__init__`.
        """
        self._configuration = configuration

    def set_init_storage_backend(self, storage_backend: StorageBackend) -> None:
        """Set the storage backend passed to the `__init__` of a crawler class, in place of the one the crawler has.

        Args:
            storage_backend: The storage backend passed to `__init__`.
        """
        self._storage_backend = storage_backend


class _ServiceScopedCrawler:
    """Give each crawler a service locator of its own and run its methods with it.

    A base class of `BasicCrawler`, so that the signature of a crawler class comes from its `__init__`.
    """

    _service_locator: _CrawlerServiceLocator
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
