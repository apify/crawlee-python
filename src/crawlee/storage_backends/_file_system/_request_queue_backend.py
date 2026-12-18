from __future__ import annotations

from logging import getLogger
from pathlib import Path
from typing import TYPE_CHECKING, Self

from crawlee_storage import FileSystemRequestQueueClient as NativeRequestQueueClient
from typing_extensions import override

from crawlee import Request
from crawlee._utils.file import validate_subdirectory
from crawlee._utils.raise_if_too_many_kwargs import raise_if_too_many_kwargs
from crawlee.events._types import Event, EventPersistStateData
from crawlee.storage_backends._base import RequestQueueBackend
from crawlee.storage_backends.models import AddRequestsResponse, ProcessedRequest, RequestQueueMetadata

if TYPE_CHECKING:
    from collections.abc import Sequence

    from crawlee.configuration import Configuration

logger = getLogger(__name__)


class FileSystemRequestQueueBackend(RequestQueueBackend):
    """A file system implementation of the request queue backend.

    This backend persists requests to the file system as individual JSON files, making it suitable for scenarios
    where data needs to survive process restarts. Each request is stored as a separate file in a directory
    structure following the pattern:

    ```
    {STORAGE_DIR}/request_queues/{QUEUE_ID}/{REQUEST_ID}.json
    ```

    The queue state (ordering and in-progress requests) is persisted on the `PERSIST_STATE` event.

    This implementation is ideal for long-running crawlers where persistence is important and for situations
    where you need to resume crawling after process termination.

    Backed by the native `crawlee_storage` Rust extension.
    """

    _STORAGE_SUBDIR = 'request_queues'
    """The name of the subdirectory where request queues are stored."""

    def __init__(self, *, native_client: NativeRequestQueueClient) -> None:
        """Initialize a new instance.

        Preferably use the `FileSystemRequestQueueBackend.open` class method to create a new instance.
        """
        self._native_client = native_client

    @override
    async def get_metadata(self) -> RequestQueueMetadata:
        return RequestQueueMetadata.model_validate(await self._native_client.get_metadata())

    @property
    def path_to_rq(self) -> Path:
        """The full path to the request queue directory."""
        return self._native_client.path_to_rq

    @property
    def path_to_metadata(self) -> Path:
        """The full path to the request queue metadata file."""
        return self._native_client.path_to_metadata

    @classmethod
    async def open(
        cls,
        *,
        id: str | None,
        name: str | None,
        alias: str | None,
        configuration: Configuration,
    ) -> Self:
        """Open or create a file system request queue backend.

        This method attempts to open an existing request queue from the file system. If a queue with the specified
        ID or name exists, it loads the metadata and state from the stored files. If no existing queue is found,
        a new one is created.

        Args:
            id: The ID of the request queue to open. If provided, searches for existing queue by ID.
            name: The name of the request queue for named (global scope) storages.
            alias: The alias of the request queue for unnamed (run scope) storages.
            configuration: The configuration object containing storage directory settings.

        Returns:
            An instance for the opened or created storage backend.

        Raises:
            ValueError: If a queue with the specified ID is not found, if metadata is invalid,
                or if both name and alias are provided.
        """
        raise_if_too_many_kwargs(id=id, name=name, alias=alias)

        # The native client would create directories outside the storage directory for such names.
        if (subdirectory := name or alias) is not None:
            validate_subdirectory(Path(configuration.storage_dir) / cls._STORAGE_SUBDIR, subdirectory)

        native_client = await NativeRequestQueueClient.open(
            id=id,
            name=name,
            alias=alias,
            storage_dir=str(configuration.storage_dir),
        )
        backend = cls(native_client=native_client)

        from crawlee import service_locator  # noqa: PLC0415 avoid circular import

        service_locator.get_event_manager().on(event=Event.PERSIST_STATE, listener=backend._persist_state)

        return backend

    async def _persist_state(self, _event_data: EventPersistStateData | None = None) -> None:
        await self._native_client.persist_state()

    @override
    async def drop(self) -> None:
        from crawlee import service_locator  # noqa: PLC0415 avoid circular import

        service_locator.get_event_manager().off(event=Event.PERSIST_STATE, listener=self._persist_state)
        await self._native_client.drop_storage()

    @override
    async def purge(self) -> None:
        await self._native_client.purge()

    @override
    async def add_batch_of_requests(
        self,
        requests: Sequence[Request],
        *,
        forefront: bool = False,
    ) -> AddRequestsResponse:
        response = await self._native_client.add_batch_of_requests(
            [request.model_dump(mode='json', by_alias=True) for request in requests],
            forefront=forefront,
        )
        return AddRequestsResponse.model_validate(response)

    @override
    async def get_request(self, unique_key: str) -> Request | None:
        request = await self._native_client.get_request(unique_key)
        return None if request is None else Request.model_validate(request)

    @override
    async def fetch_next_request(self) -> Request | None:
        request = await self._native_client.fetch_next_request()
        return None if request is None else Request.model_validate(request)

    @override
    async def mark_request_as_handled(self, request: Request) -> ProcessedRequest | None:
        processed = await self._native_client.mark_request_as_handled(request.model_dump(mode='json', by_alias=True))
        return None if processed is None else ProcessedRequest.model_validate(processed)

    @override
    async def reclaim_request(
        self,
        request: Request,
        *,
        forefront: bool = False,
    ) -> ProcessedRequest | None:
        processed = await self._native_client.reclaim_request(
            request.model_dump(mode='json', by_alias=True), forefront=forefront
        )
        return None if processed is None else ProcessedRequest.model_validate(processed)

    @override
    async def is_empty(self) -> bool:
        return await self._native_client.is_empty()

    @override
    async def is_finished(self) -> bool:
        return await self._native_client.is_finished()
