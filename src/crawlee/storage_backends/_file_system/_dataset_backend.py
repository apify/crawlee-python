from __future__ import annotations

from logging import getLogger
from pathlib import Path
from typing import TYPE_CHECKING, Self

from crawlee_storage import FileSystemDatasetClient as NativeDatasetClient
from typing_extensions import override

from crawlee._utils.file import validate_subdirectory
from crawlee._utils.log import LoggerOnce
from crawlee._utils.raise_if_too_many_kwargs import raise_if_too_many_kwargs
from crawlee.storage_backends._base import DatasetBackend
from crawlee.storage_backends._utils import warn_unsupported_list_options
from crawlee.storage_backends.models import DatasetItemsListPage, DatasetMetadata

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from crawlee._types import JsonSerializable
    from crawlee.configuration import Configuration

logger = getLogger(__name__)


class FileSystemDatasetBackend(DatasetBackend):
    """File system implementation of the dataset backend.

    This backend persists dataset items to the file system as individual JSON files within a structured
    directory hierarchy following the pattern:

    ```
    {STORAGE_DIR}/datasets/{DATASET_ID}/{ITEM_ID}.json
    ```

    Each item is stored as a separate file, which allows for durability and the ability to
    recover after process termination.

    This implementation is ideal for long-running crawlers where data persistence is important,
    and for development environments where you want to easily inspect the collected data between runs.

    Backed by the native `crawlee_storage` Rust extension.
    """

    _STORAGE_SUBDIR = 'datasets'
    """The name of the subdirectory where datasets are stored."""

    def __init__(self, *, native_client: NativeDatasetClient) -> None:
        """Initialize a new instance.

        Preferably use the `FileSystemDatasetBackend.open` class method to create a new instance.
        """
        self._native_client = native_client

        self._logger_once = LoggerOnce(logger)
        """Logs the warning about each set of unsupported list options once for this dataset."""

    @override
    async def get_metadata(self) -> DatasetMetadata:
        return DatasetMetadata.model_validate(await self._native_client.get_metadata())

    @property
    def path_to_dataset(self) -> Path:
        """The full path to the dataset directory."""
        return self._native_client.path_to_dataset

    @property
    def path_to_metadata(self) -> Path:
        """The full path to the dataset metadata file."""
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
        """Open or create a file system dataset backend.

        This method attempts to open an existing dataset from the file system. If a dataset with the specified ID
        or name exists, it loads the metadata from the stored files. If no existing dataset is found, a new one
        is created.

        Args:
            id: The ID of the dataset to open. If provided, searches for existing dataset by ID.
            name: The name of the dataset for named (global scope) storages.
            alias: The alias of the dataset for unnamed (run scope) storages.
            configuration: The configuration object containing storage directory settings.

        Returns:
            An instance for the opened or created storage backend.

        Raises:
            ValueError: If a dataset with the specified ID is not found, if metadata is invalid,
                or if both name and alias are provided.
        """
        raise_if_too_many_kwargs(id=id, name=name, alias=alias)

        # The native client would create directories outside the storage directory for such names.
        if (subdirectory := name or alias) is not None:
            validate_subdirectory(Path(configuration.storage_dir) / cls._STORAGE_SUBDIR, subdirectory)

        native_client = await NativeDatasetClient.open(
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
    async def push_data(self, items: Sequence[Mapping[str, JsonSerializable]]) -> None:
        await self._native_client.push_data(items)

    @override
    async def get_data(
        self,
        *,
        offset: int = 0,
        limit: int | None = None,
        clean: bool = False,
        desc: bool = False,
        fields: list[str] | None = None,
        omit: list[str] | None = None,
        unwind: list[str] | None = None,
        skip_empty: bool = False,
        skip_hidden: bool = False,
        flatten: list[str] | None = None,
        view: str | None = None,
    ) -> DatasetItemsListPage:
        warn_unsupported_list_options(
            self._logger_once,
            self,
            clean=clean,
            fields=fields,
            omit=omit,
            unwind=unwind,
            skip_hidden=skip_hidden,
            flatten=flatten,
            view=view,
        )

        # `skip_empty` is left to `Dataset`: the native client applies it before paging, which shifts the offsets.
        page = DatasetItemsListPage.model_validate(
            await self._native_client.get_data(offset=offset, limit=limit, desc=desc)
        )
        if limit is None:
            page.limit = max(page.total - offset, 0)
        return page
