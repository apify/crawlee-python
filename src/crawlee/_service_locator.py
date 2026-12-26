from __future__ import annotations

from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

from crawlee._utils.docs import docs_group
from crawlee._utils.time import context_without_active_timeouts
from crawlee.configuration import Configuration
from crawlee.errors import ServiceConflictError
from crawlee.events import EventManager, LocalEventManager
from crawlee.storage_backends import FileSystemStorageBackend, StorageBackend

if TYPE_CHECKING:
    from contextvars import Context

    from crawlee.storages._storage_instance_manager import StorageInstanceManager

from logging import getLogger

logger = getLogger(__name__)


@docs_group('Configuration')
class ServiceLocator:
    """Service locator for managing the services used by Crawlee.

    All services are initialized to their default values lazily. The event manager is one per process, shared by
    every instance.
    """

    global_storage_instance_manager: StorageInstanceManager | None = None

    global_event_manager: EventManager | None = None

    def __init__(
        self,
        *,
        configuration: Configuration | None = None,
        storage_backend: StorageBackend | None = None,
    ) -> None:
        self._configuration = configuration
        self._storage_backend = storage_backend

    def get_configuration(self) -> Configuration:
        """Get the configuration."""
        if self._configuration is None:
            logger.debug('No configuration set, implicitly creating and using default Configuration.')
            self._configuration = Configuration()

        return self._configuration

    def set_configuration(self, configuration: Configuration) -> None:
        """Set the configuration.

        Args:
            configuration: The configuration to set.

        Raises:
            ServiceConflictError: If the configuration has already been retrieved before.
        """
        if self._configuration is configuration:
            # Same instance, no need to anything
            return
        if self._configuration:
            raise ServiceConflictError(Configuration, configuration, self._configuration)

        self._configuration = configuration

    def get_event_manager(self) -> EventManager:
        """Get the event manager shared by the whole process.

        The default one is created from the configuration of the service locator that asks for it first.
        """
        if ServiceLocator.global_event_manager is None:
            logger.debug('No event manager set, implicitly creating and using default LocalEventManager.')
            if self._configuration is None:
                logger.warning(
                    'Implicit creation of the event manager will implicitly set the configuration as side effect. '
                    'It is advised to explicitly first set the configuration or the event manager instead.'
                )
            ServiceLocator.global_event_manager = LocalEventManager.from_configuration(self.get_configuration())

        return ServiceLocator.global_event_manager

    def set_event_manager(self, event_manager: EventManager) -> None:
        """Set the event manager shared by the whole process.

        Args:
            event_manager: The event manager to set.

        Raises:
            ServiceConflictError: If the event manager has already been retrieved before.
        """
        if ServiceLocator.global_event_manager is event_manager:
            # Same instance, no need to anything
            return
        if ServiceLocator.global_event_manager:
            raise ServiceConflictError(EventManager, event_manager, ServiceLocator.global_event_manager)

        ServiceLocator.global_event_manager = event_manager

    def get_storage_backend(self) -> StorageBackend:
        """Get the storage backend."""
        if self._storage_backend is None:
            logger.debug('No storage backend set, implicitly creating and using default FileSystemStorageBackend.')
            if self._configuration is None:
                logger.warning(
                    'Implicit creation of storage backend will implicitly set configuration as side effect. '
                    'It is advised to explicitly first set the configuration instead.'
                )
            self._storage_backend = FileSystemStorageBackend()

        return self._storage_backend

    def set_storage_backend(self, storage_backend: StorageBackend) -> None:
        """Set the storage backend.

        Args:
            storage_backend: The storage backend to set.

        Raises:
            ServiceConflictError: If the storage backend has already been retrieved before.
        """
        if self._storage_backend is storage_backend:
            # Same instance, no need to anything
            return
        if self._storage_backend:
            raise ServiceConflictError(StorageBackend, storage_backend, self._storage_backend)

        self._storage_backend = storage_backend

    @property
    def storage_instance_manager(self) -> StorageInstanceManager:
        """Get the storage instance manager. It is global manager shared by all instances of ServiceLocator."""
        if ServiceLocator.global_storage_instance_manager is None:
            # Import here to avoid circular imports.
            from crawlee.storages._storage_instance_manager import StorageInstanceManager  # noqa: PLC0415

            ServiceLocator.global_storage_instance_manager = StorageInstanceManager()

        return ServiceLocator.global_storage_instance_manager

    def reset(self) -> None:
        """Drop the services, so that they can be set again, for example between tests.

        The event manager and the cache of opened storages are shared by the whole process, so a call on any service
        locator drops them too. The event manager isn't stopped.

        Raises:
            RuntimeError: If called within the methods of a crawler.
        """
        if active_service_locator.get() is not global_service_locator:
            raise RuntimeError('Cannot reset the services within the methods of a crawler.')

        self._configuration = None
        self._storage_backend = None
        ServiceLocator.global_event_manager = None
        self.storage_instance_manager.clear_cache()


global_service_locator = ServiceLocator()
"""The services used outside the methods of a crawler."""

active_service_locator: ContextVar[ServiceLocator] = ContextVar(
    'active_service_locator', default=global_service_locator
)
"""The service locator of the crawler whose method is running, or the global one."""


class _ActiveServiceLocator(ServiceLocator):
    """Resolve every attribute on the active service locator, and refuse writes."""

    def __init__(self) -> None:
        """Initialize without any state, since the active service locator holds it."""

    def __getattribute__(self, name: str) -> Any:
        if name.startswith('__'):
            return object.__getattribute__(self, name)
        return getattr(active_service_locator.get(), name)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(
            f'Cannot set {name!r} on `service_locator`, use its `set_*()` or `reset()` methods instead.'
        )


service_locator: ServiceLocator = _ActiveServiceLocator()


def context_without_service_scope() -> Context:
    """Copy the current context without the crawler's service locator, timeouts and storage transaction.

    A task started in it keeps neither the services of the crawler whose method started it nor its timeouts, and its
    storage writes go to the storages directly.
    """
    from crawlee.storages._transaction import _current_transaction  # noqa: PLC0415 avoid circular import

    context = context_without_active_timeouts()
    context.run(active_service_locator.set, global_service_locator)
    context.run(_current_transaction.set, None)
    return context
