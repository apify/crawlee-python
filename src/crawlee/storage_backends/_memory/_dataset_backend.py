from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from logging import getLogger
from typing import TYPE_CHECKING, Self

from typing_extensions import override

from crawlee._types import JsonSerializable
from crawlee._utils.crypto import crypto_random_object_id
from crawlee._utils.log import LoggerOnce
from crawlee._utils.raise_if_too_many_kwargs import raise_if_too_many_kwargs
from crawlee.storage_backends._base import DatasetBackend
from crawlee.storage_backends._memory._utils import json_snapshot
from crawlee.storage_backends._utils import slice_dataset_page, warn_unsupported_list_options
from crawlee.storage_backends.models import DatasetItemsListPage, DatasetMetadata

if TYPE_CHECKING:
    from collections.abc import Sequence


logger = getLogger(__name__)


class MemoryDatasetBackend(DatasetBackend):
    """Memory implementation of the dataset backend.

    This backend stores dataset items in memory using Python lists and dictionaries. No data is persisted
    between process runs, meaning all stored data is lost when the program terminates. This implementation
    is primarily useful for testing, development, and short-lived crawler operations where persistent
    storage is not required.

    The memory implementation provides fast access to data but is limited by available memory and
    does not support data sharing across different processes.

    The backend keeps the items `Dataset` pushes, which are new objects already, and every read returns fresh copies,
    so mutating an item outside the dataset never changes the stored data.
    """

    def __init__(
        self,
        *,
        metadata: DatasetMetadata,
    ) -> None:
        """Initialize a new instance.

        Preferably use the `MemoryDatasetBackend.open` class method to create a new instance.
        """
        self._metadata = metadata

        self._records = list[Mapping[str, JsonSerializable]]()
        """List to hold dataset items."""

        self._logger_once = LoggerOnce(logger)
        """Logs the warning about each set of unsupported list options once for this dataset."""

    @override
    async def get_metadata(self) -> DatasetMetadata:
        return self._metadata

    @classmethod
    async def open(
        cls,
        *,
        id: str | None,
        name: str | None,
        alias: str | None,
    ) -> Self:
        """Open or create a new memory dataset backend.

        This method creates a new in-memory dataset instance. Unlike persistent storage implementations, memory
        datasets don't check for existing datasets with the same name or ID since all data exists only in memory
        and is lost when the process terminates.

        Alias does not have any effect on the memory storage backend implementation, because unnamed storages
        are supported by default, since data are not persisted.

        Args:
            id: The ID of the dataset. If not provided, a random ID will be generated.
            name: The name of the dataset for named (global scope) storages.
            alias: The alias of the dataset for unnamed (run scope) storages.

        Returns:
            An instance for the opened or created storage backend.

        Raises:
            ValueError: If both name and alias are provided, or if neither id, name, nor alias is provided.
        """
        # Validate input parameters.
        raise_if_too_many_kwargs(id=id, name=name, alias=alias)

        # Create a new dataset
        dataset_id = id or crypto_random_object_id()
        now = datetime.now(UTC)

        metadata = DatasetMetadata(
            id=dataset_id,
            name=name,
            created_at=now,
            accessed_at=now,
            modified_at=now,
            item_count=0,
        )

        return cls(metadata=metadata)

    @override
    async def drop(self) -> None:
        self._records.clear()
        await self._update_metadata(
            update_accessed_at=True,
            update_modified_at=True,
            new_item_count=0,
        )

    @override
    async def purge(self) -> None:
        self._records.clear()
        await self._update_metadata(
            update_accessed_at=True,
            update_modified_at=True,
            new_item_count=0,
        )

    @override
    async def push_data(self, items: Sequence[Mapping[str, JsonSerializable]]) -> None:
        self._records.extend(items)

        await self._update_metadata(
            update_accessed_at=True,
            update_modified_at=True,
            new_item_count=len(self._records),
        )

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

        total = len(self._records)
        page_limit = limit if limit is not None else max(total - offset, 0)

        page_items = slice_dataset_page(self._records, offset=offset, limit=page_limit, desc=desc)

        await self._update_metadata(update_accessed_at=True)

        return DatasetItemsListPage(
            count=len(page_items),
            offset=offset,
            limit=page_limit,
            total=total,
            desc=desc,
            items=json_snapshot(page_items),
        )

    async def _update_metadata(
        self,
        *,
        new_item_count: int | None = None,
        update_accessed_at: bool = False,
        update_modified_at: bool = False,
    ) -> None:
        """Update the dataset metadata with current information.

        Args:
            new_item_count: If provided, update the item count to this value.
            update_accessed_at: If True, update the `accessed_at` timestamp to the current time.
            update_modified_at: If True, update the `modified_at` timestamp to the current time.
        """
        now = datetime.now(UTC)

        if update_accessed_at:
            self._metadata.accessed_at = now
        if update_modified_at:
            self._metadata.modified_at = now
        if new_item_count is not None:
            self._metadata.item_count = new_item_count
