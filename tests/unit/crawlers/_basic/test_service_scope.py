from __future__ import annotations

import asyncio
import functools
import inspect
from abc import ABC, abstractmethod
from operator import methodcaller
from typing import TYPE_CHECKING, Any, Protocol
from unittest.mock import AsyncMock, Mock

import pytest

from crawlee import service_locator
from crawlee._service_locator import ServiceLocator, active_service_locator, global_service_locator
from crawlee.configuration import Configuration
from crawlee.crawlers import BasicCrawler, BasicCrawlingContext
from crawlee.errors import ServiceConflictError
from crawlee.storage_backends import MemoryStorageBackend, StorageBackend
from crawlee.storages import Dataset

if TYPE_CHECKING:
    from collections.abc import Callable


def _sync_decorator(function: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(function)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        return function(*args, **kwargs)

    return wrapper


class _BackendMixin:
    async def mixin_backend(self) -> StorageBackend:
        return service_locator.get_storage_backend()


class _ScopedCrawler(_BackendMixin, BasicCrawler):
    async def async_backend(self) -> StorageBackend:
        return service_locator.get_storage_backend()

    def sync_backend(self) -> StorageBackend:
        return service_locator.get_storage_backend()

    @_sync_decorator
    async def decorated_backend(self) -> StorageBackend:
        return service_locator.get_storage_backend()

    @functools.wraps(BasicCrawler.add_requests)
    async def wrapping_backend(self) -> StorageBackend:
        return service_locator.get_storage_backend()

    def set_storage_backend(self, storage_backend: StorageBackend) -> None:
        service_locator.set_storage_backend(storage_backend)

    def reset_services(self) -> None:
        service_locator.reset()

    def create_crawler(self) -> BasicCrawler:
        return BasicCrawler()


class _PreSuperCrawler(BasicCrawler):
    def __init__(self, **kwargs: Any) -> None:
        self.configuration_before_super = service_locator.get_configuration()
        self.storage_backend_before_super = service_locator.get_storage_backend()
        super().__init__(**kwargs)


class _PreSuperProtocol(Protocol):
    configuration_before_super: Configuration
    storage_backend_before_super: StorageBackend

    def __init__(self, **kwargs: Any) -> None:
        self.configuration_before_super = service_locator.get_configuration()
        self.storage_backend_before_super = service_locator.get_storage_backend()
        super().__init__(**kwargs)


class _PreSuperProtocolCrawler(_PreSuperProtocol, BasicCrawler):
    pass


class _OwnOptionsCrawler(BasicCrawler):
    def __init__(self, *, configuration: str, storage_backend: str, **kwargs: Any) -> None:
        self.options = (configuration, storage_backend)
        super().__init__(**kwargs)


class _OwnBackendCrawler(BasicCrawler):
    def __init__(self, **kwargs: Any) -> None:
        self.own_backend = MemoryStorageBackend()
        self.locator_before_super = active_service_locator.get()
        super().__init__(storage_backend=self.own_backend, **kwargs)


class _ReadBeforeSuperCrawler(BasicCrawler):
    def __init__(self, **kwargs: Any) -> None:
        service_locator.get_storage_backend()
        self.passed_service = MemoryStorageBackend()
        kwargs['storage_backend'] = self.passed_service
        super().__init__(**kwargs)


class _DerivedConfigCrawler(BasicCrawler):
    def __init__(self, **kwargs: Any) -> None:
        self.passed_service = service_locator.get_configuration().model_copy(update={'headless': False})
        kwargs['configuration'] = self.passed_service
        super().__init__(**kwargs)


class _Greeter(Protocol):
    def greet(self) -> str: ...


class _ProtocolBaseCrawler(_Greeter, BasicCrawler):
    def greet(self) -> str:
        return 'hello'


class _GreetMixin:
    def __init__(self, **kwargs: Any) -> None:
        self.loud_init_ran = False
        super().__init__(**kwargs)

    def greet(self) -> str:
        return 'mixin'


class _GreetCrawler(_GreetMixin, BasicCrawler):
    pass


class _LoudGreetMixin(_GreetMixin):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.loud_init_ran = True

    def greet(self) -> str:
        return 'loud'


class _DiamondCrawler(_GreetCrawler, _LoudGreetMixin):
    pass


class _AbstractGreeter(ABC):
    @abstractmethod
    def greet(self) -> str: ...


class _AbstractGreetCrawler(_AbstractGreeter, BasicCrawler):
    pass


class _ImplementedGreeter(_AbstractGreeter):
    def greet(self) -> str:
        return 'implemented'


class _ImplementedGreetCrawler(_AbstractGreetCrawler, _ImplementedGreeter):
    pass


class _UnenforcedAbstractMixin:
    @abstractmethod
    def abstract_backend(self) -> StorageBackend:
        return service_locator.get_storage_backend()


class _UnenforcedAbstractCrawler(_UnenforcedAbstractMixin, BasicCrawler):
    pass


async def test_concurrent_crawlers_own_services() -> None:
    """Handlers of two crawlers running at once get each crawler's services, and open storages through them."""
    crawlers = [
        BasicCrawler(configuration=Configuration(), storage_backend=MemoryStorageBackend()),
        BasicCrawler(configuration=Configuration(), storage_backend=MemoryStorageBackend()),
    ]
    seen: dict[str, tuple[Configuration, StorageBackend]] = {}

    async def handler(context: BasicCrawlingContext) -> None:
        seen[context.request.url] = (service_locator.get_configuration(), service_locator.get_storage_backend())
        dataset = await Dataset.open()
        await dataset.push_data({'url': context.request.url})

    for crawler in crawlers:
        crawler.router.default_handler(handler)

    urls = ['https://a.placeholder.com', 'https://b.placeholder.com']
    await asyncio.gather(*(crawler.run([url]) for crawler, url in zip(crawlers, urls, strict=True)))

    for crawler, url in zip(crawlers, urls, strict=True):
        configuration, storage_backend = seen[url]
        assert configuration is crawler._service_locator.get_configuration()
        assert storage_backend is crawler._service_locator.get_storage_backend()
        assert (await crawler.get_data()).items == [{'url': url}]


@pytest.mark.parametrize(
    'method',
    [
        pytest.param('async_backend', id='async-method'),
        pytest.param('sync_backend', id='sync-method'),
        pytest.param('decorated_backend', id='sync-decorated-async-method'),
        pytest.param('wrapping_backend', id='method-wrapping-crawler-method'),
        pytest.param('mixin_backend', id='mixin-method'),
    ],
)
async def test_subclass_method_sees_services(method: str) -> None:
    """A public method of a crawler subclass runs with the crawler's services, which aren't active after it returns."""
    storage_backend = MemoryStorageBackend()
    crawler = _ScopedCrawler(storage_backend=storage_backend)

    result = getattr(crawler, method)()
    if inspect.isawaitable(result):
        result = await result

    assert result is storage_backend
    assert service_locator.get_storage_backend() is not storage_backend


@pytest.mark.parametrize(
    'crawler_class',
    [
        pytest.param(BasicCrawler, id='basic-crawler'),
        pytest.param(_ScopedCrawler, id='subclass-without-init'),
    ],
)
def test_signature_shows_init_options(crawler_class: type[BasicCrawler]) -> None:
    """The signature of a crawler class shows the options of its `__init__`."""
    assert 'request_handler' in inspect.signature(crawler_class).parameters


@pytest.mark.parametrize(
    'crawler_class',
    [
        pytest.param(_PreSuperCrawler, id='subclass-init'),
        pytest.param(_PreSuperProtocolCrawler, id='protocol-init'),
    ],
)
def test_init_before_super_sees_services(crawler_class: type[_PreSuperCrawler | _PreSuperProtocolCrawler]) -> None:
    """A subclass `__init__` gets the crawler's services already before it calls `super().__init__()`."""
    configuration = Configuration()
    storage_backend = MemoryStorageBackend()
    crawler = crawler_class(configuration=configuration, storage_backend=storage_backend)

    assert crawler.configuration_before_super is configuration
    assert crawler.storage_backend_before_super is storage_backend


def test_super_init_services_leave_global() -> None:
    """Services a subclass passes to `super().__init__()` go into the crawler's service locator, not the global one."""
    crawler = _OwnBackendCrawler()

    assert crawler.locator_before_super.get_storage_backend() is crawler.own_backend
    # Raises a `ServiceConflictError` if the global services hold the crawler's storage backend.
    service_locator.set_storage_backend(MemoryStorageBackend())


@pytest.mark.parametrize(
    ('create_crawler', 'get_service'),
    [
        pytest.param(_DerivedConfigCrawler, methodcaller('get_configuration'), id='configuration-from-active'),
        pytest.param(
            lambda: _DerivedConfigCrawler(configuration=Configuration()),
            methodcaller('get_configuration'),
            id='configuration-passed-to-class',
        ),
        pytest.param(_ReadBeforeSuperCrawler, methodcaller('get_storage_backend'), id='storage-backend-from-active'),
        pytest.param(
            lambda: _ReadBeforeSuperCrawler(storage_backend=MemoryStorageBackend()),
            methodcaller('get_storage_backend'),
            id='storage-backend-passed-to-class',
        ),
    ],
)
def test_super_init_replaces_service(
    create_crawler: Callable[[], _DerivedConfigCrawler | _ReadBeforeSuperCrawler],
    get_service: Callable[[ServiceLocator], object],
) -> None:
    """A service a subclass passes to `super().__init__()` replaces the crawler's, also after its code read it."""
    crawler = create_crawler()

    assert get_service(crawler._service_locator) is crawler.passed_service


def test_subclass_own_kwargs_not_services() -> None:
    """A subclass's own `configuration` and `storage_backend` keywords of other types leave the active services."""
    crawler = _OwnOptionsCrawler(configuration='fast', storage_backend='disk')

    assert crawler._service_locator.get_configuration() is service_locator.get_configuration()
    assert crawler._service_locator.get_storage_backend() is service_locator.get_storage_backend()


def test_unpassed_service_taken_on_first_use() -> None:
    """A crawler takes a service it isn't given from the service locator active at its creation, on first use."""
    crawler = BasicCrawler(configuration=Configuration())
    storage_backend = MemoryStorageBackend()
    service_locator.set_storage_backend(storage_backend)

    assert crawler._service_locator.get_storage_backend() is storage_backend


def test_inherited_method_lookup_order() -> None:
    """A subclass whose other base overrides a method a crawler class inherits calls the override, `__init__` too."""
    crawler = _DiamondCrawler()

    assert crawler.greet() == 'loud'
    assert crawler.loud_init_ran


def test_other_base_implements_abstract() -> None:
    """An abstract mixin method keeps a crawler class abstract until another base of a subclass implements it."""
    with pytest.raises(TypeError, match='abstract'):
        _AbstractGreetCrawler()  # ty: ignore[abstract-class-instantiation]

    crawler = _ImplementedGreetCrawler()

    assert crawler.greet() == 'implemented'


def test_unenforced_abstract_method_scoped() -> None:
    """An abstract method of a mixin that isn't an abstract base class runs with the crawler's services."""
    storage_backend = MemoryStorageBackend()
    crawler = _UnenforcedAbstractCrawler(storage_backend=storage_backend)  # ty: ignore[abstract-class-instantiation]

    assert crawler.abstract_backend() is storage_backend


def test_protocol_base_runs_crawler_init() -> None:
    """A crawler subclass that lists a `Protocol` before the crawler class still runs the crawler's `__init__`."""
    crawler = _ProtocolBaseCrawler()

    assert crawler.log.name == 'crawlee.crawlers._ProtocolBaseCrawler'


@pytest.mark.parametrize(
    'create_crawler',
    [
        pytest.param(lambda: _ScopedCrawler(storage_backend=MemoryStorageBackend()), id='passed-backend'),
        pytest.param(_ScopedCrawler, id='backend-from-active'),
    ],
)
def test_set_service_in_crawler_method_raises(create_crawler: Callable[[], _ScopedCrawler]) -> None:
    """Setting a service from a crawler's method conflicts with the one it uses, and the error ends the scope."""
    crawler = create_crawler()
    crawler.sync_backend()

    with pytest.raises(ServiceConflictError):
        crawler.set_storage_backend(MemoryStorageBackend())

    assert active_service_locator.get() is global_service_locator


def test_reset_in_crawler_method_raises() -> None:
    """Resetting the services from a crawler's method raises and keeps the crawler's services."""
    storage_backend = MemoryStorageBackend()
    crawler = _ScopedCrawler(storage_backend=storage_backend)

    with pytest.raises(RuntimeError, match='within the methods of a crawler'):
        crawler.reset_services()

    assert crawler._service_locator.get_storage_backend() is storage_backend


def test_nested_crawler_inherits_services() -> None:
    """A crawler created without services in a method of another crawler takes that crawler's services."""
    outer = _ScopedCrawler(configuration=Configuration(), storage_backend=MemoryStorageBackend())

    inner = outer.create_crawler()

    assert inner._service_locator.get_configuration() is outer._service_locator.get_configuration()
    assert inner._service_locator.get_storage_backend() is outer._service_locator.get_storage_backend()


async def test_load_signal_uses_crawler_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    """The storage backend load signal of the concurrency system a crawler builds watches the crawler's backend."""
    storage_backend = MemoryStorageBackend()
    get_rate_limit_errors = Mock(wraps=storage_backend.get_rate_limit_errors)
    monkeypatch.setattr(storage_backend, 'get_rate_limit_errors', get_rate_limit_errors)
    crawler = BasicCrawler(storage_backend=storage_backend)
    crawler.router.default_handler(AsyncMock())

    await crawler.run(['https://a.placeholder.com'])

    get_rate_limit_errors.assert_called()
