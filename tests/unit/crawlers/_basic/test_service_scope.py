from __future__ import annotations

import asyncio
import functools
import inspect
from typing import TYPE_CHECKING, Any, Protocol

import pytest

from crawlee import service_locator
from crawlee._service_locator import active_service_locator, global_service_locator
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

    def set_storage_backend(self, storage_backend: StorageBackend) -> None:
        service_locator.set_storage_backend(storage_backend)

    def reset_services(self) -> None:
        service_locator.reset()

    def create_crawler(self) -> BasicCrawler:
        return BasicCrawler()


class _PreSuperCrawler(BasicCrawler):
    def __init__(self, **kwargs: Any) -> None:
        self.configuration_before_super = service_locator.get_configuration()
        super().__init__(**kwargs)


class _PreSuperProtocol(Protocol):
    configuration_before_super: Configuration

    def __init__(self, **kwargs: Any) -> None:
        self.configuration_before_super = service_locator.get_configuration()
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
        super().__init__(storage_backend=MemoryStorageBackend(), **kwargs)


class _CopiedConfigCrawler(BasicCrawler):
    def __init__(self, *, configuration: Configuration, **kwargs: Any) -> None:
        super().__init__(configuration=configuration.model_copy(update={'headless': False}), **kwargs)


class _Greeter(Protocol):
    def greet(self) -> str: ...


class _ProtocolBaseCrawler(_Greeter, BasicCrawler):
    def greet(self) -> str:
        return 'hello'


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
    crawler = crawler_class(configuration=configuration)

    assert crawler.configuration_before_super is configuration


def test_super_init_services_leave_global() -> None:
    """Services a subclass passes to `super().__init__()` go into the crawler's service locator, not the global one."""
    crawler = _OwnBackendCrawler()

    assert crawler.locator_before_super.get_storage_backend() is crawler.own_backend
    # Raises a `ServiceConflictError` if the global services hold the crawler's storage backend.
    service_locator.set_storage_backend(MemoryStorageBackend())


def test_super_init_replaces_passed_service() -> None:
    """A subclass can pass `super().__init__()` another service than the one passed to the class."""
    crawler = _CopiedConfigCrawler(configuration=Configuration(headless=True))

    assert crawler._service_locator.get_configuration().headless is False


def test_super_init_service_after_read_raises() -> None:
    """A service a subclass passes to `super().__init__()` conflicts with the one its code read before."""
    with pytest.raises(ServiceConflictError):
        _ReadBeforeSuperCrawler()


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


def test_protocol_base_runs_crawler_init() -> None:
    """A crawler subclass that lists a `Protocol` before the crawler class still runs the crawler's `__init__`."""
    crawler = _ProtocolBaseCrawler()

    assert crawler.log.name == 'crawlee.crawlers._ProtocolBaseCrawler'


def test_set_service_in_crawler_method_raises() -> None:
    """Setting a service from a crawler's method conflicts with the crawler's service, and the error ends the scope."""
    crawler = _ScopedCrawler(storage_backend=MemoryStorageBackend())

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
