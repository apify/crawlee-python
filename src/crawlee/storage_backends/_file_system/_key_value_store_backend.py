from __future__ import annotations

from logging import getLogger
from pathlib import Path
from typing import TYPE_CHECKING, Self

from crawlee_storage import FileSystemKeyValueStoreClient as NativeKeyValueStoreClient
from typing_extensions import override

from crawlee._utils.file import validate_subdirectory
from crawlee._utils.raise_if_too_many_kwargs import raise_if_too_many_kwargs
from crawlee.storage_backends._base import KeyValueStoreBackend
from crawlee.storage_backends.models import KeyValueStoreKeysListPage, KeyValueStoreMetadata, KeyValueStoreRecord

if TYPE_CHECKING:
    from crawlee.configuration import Configuration


logger = getLogger(__name__)


class FileSystemKeyValueStoreBackend(KeyValueStoreBackend):
    """File system implementation of the key-value store backend.

    This backend persists data to the file system, making it suitable for scenarios where data needs to
    survive process restarts. Keys are mapped to file paths in a directory structure following the pattern:

    ```
    {STORAGE_DIR}/key_value_stores/{STORE_ID}/{KEY}
    ```

    The values are stored as the bytes `KeyValueStore` serializes them to, so JSON and text data stay human-readable.
    The content type and the size of each record are kept in a metadata file next to it.

    This implementation is ideal for long-running crawlers where persistence is important and
    for development environments where you want to easily inspect the stored data between runs.

    Backed by the native `crawlee_storage` Rust extension.
    """

    _STORAGE_SUBDIR = 'key_value_stores'
    """The name of the subdirectory where key-value stores are stored."""

    def __init__(self, *, native_client: NativeKeyValueStoreClient) -> None:
        """Initialize a new instance.

        Preferably use the `FileSystemKeyValueStoreBackend.open` class method to create a new instance.
        """
        self._native_client = native_client

    @override
    async def get_metadata(self) -> KeyValueStoreMetadata:
        return KeyValueStoreMetadata.model_validate(await self._native_client.get_metadata())

    @property
    def path_to_kvs(self) -> Path:
        """The full path to the key-value store directory."""
        return self._native_client.path_to_kvs

    @property
    def path_to_metadata(self) -> Path:
        """The full path to the key-value store metadata file."""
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
        """Open or create a file system key-value store backend.

        This method attempts to open an existing key-value store from the file system. If a KVS with the specified
        ID or name exists, it loads the metadata from the stored files. If no existing store is found, a new one
        is created.

        Args:
            id: The ID of the key-value store to open. If provided, searches for existing store by ID.
            name: The name of the key-value store for named (global scope) storages.
            alias: The alias of the key-value store for unnamed (run scope) storages.
            configuration: The configuration object containing storage directory settings.

        Returns:
            An instance for the opened or created storage backend.

        Raises:
            ValueError: If a store with the specified ID is not found, if metadata is invalid,
                or if both name and alias are provided.
        """
        raise_if_too_many_kwargs(id=id, name=name, alias=alias)

        # The native client would create directories outside the storage directory for such names.
        if (subdirectory := name or alias) is not None:
            validate_subdirectory(Path(configuration.storage_dir) / cls._STORAGE_SUBDIR, subdirectory)

        native_client = await NativeKeyValueStoreClient.open(
            id=id,
            name=name,
            alias=alias,
            storage_dir=str(configuration.storage_dir),
        )
        return cls(native_client=native_client)

    @override
    async def drop(self) -> None:
        await self._native_client.drop_storage()

    @override
    async def purge(self) -> None:
        await self._native_client.purge()

    @override
    async def get_value(self, *, key: str) -> KeyValueStoreRecord | None:
        record = await self._native_client.get_value(key)
        return None if record is None else KeyValueStoreRecord.model_validate(record)

    @override
    async def set_value(self, *, key: str, value: bytes, content_type: str) -> None:
        await self._native_client.set_value(key, value, content_type)

    @override
    async def delete_value(self, *, key: str) -> None:
        await self._native_client.delete_value(key)

    @override
    async def list_keys(
        self,
        *,
        prefix: str | None = None,
        exclusive_start_key: str | None = None,
        limit: int = 1000,
    ) -> KeyValueStoreKeysListPage:
        page = await self._native_client.list_keys(
            exclusive_start_key=exclusive_start_key,
            limit=limit,
            prefix=prefix,
        )
        return KeyValueStoreKeysListPage.model_validate(page)

    @override
    async def get_public_url(self, *, key: str) -> str:
        return await self._native_client.get_public_url(key)

    @override
    async def record_exists(self, *, key: str) -> bool:
        return await self._native_client.record_exists(key)
