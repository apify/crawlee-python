from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from crawlee._types import JsonSerializable
    from crawlee.storage_backends.models import DatasetItemsListPage, DatasetMetadata


class DatasetBackend(ABC):
    """An abstract class for dataset storage backends.

    Dataset backends provide an interface for accessing and manipulating dataset storage. They handle
    operations like adding and getting dataset items across different storage backends.

    These backends are specific to the type of storage they manage (`Dataset`, `KeyValueStore`,
    `RequestQueue`), and can operate with various storage systems including memory, file system,
    databases, and cloud storage solutions.

    A backend stores the items and returns them a page at a time. `Dataset` checks and copies the items before
    pushing them, and iterates over them page by page.

    This abstract class defines the interface that all specific dataset backends must implement.
    """

    @abstractmethod
    async def get_metadata(self) -> DatasetMetadata:
        """Get the metadata of the dataset."""

    @abstractmethod
    async def drop(self) -> None:
        """Drop the whole dataset and remove all its items.

        The backend method for the `Dataset.drop` call.
        """

    @abstractmethod
    async def purge(self) -> None:
        """Purge all items from the dataset.

        The backend method for the `Dataset.purge` call.
        """

    @abstractmethod
    async def push_data(self, items: Sequence[Mapping[str, JsonSerializable]]) -> None:
        """Append the items to the end of the dataset.

        The backend method for the `Dataset.push_data` call. `Dataset` never passes an empty sequence, and passes each
        item as a new object that holds only JSON data, so the backend can store it as it is.
        """

    @abstractmethod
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
        """Get a single page of the dataset items.

        The backend method for the `Dataset.get_data`, `Dataset.iterate_items` and `Dataset.list_items` calls.

        The page holds the items from position `offset` on, counted from the first item pushed, or from the last one
        when `desc` is set, in that order. It holds `limit` items, and fewer only at the end of the dataset. A backend
        that skips an item it can't read returns fewer items too, so the caller doesn't treat a short page as the end
        until `offset + limit` reaches `total`. For a dataset that no longer exists, the page is empty.

        The other arguments are the list options of the Apify API, for backends that can apply them to the items on
        the page. A backend that can't should ignore them, and `Dataset` leaves out the empty items itself when
        `skip_empty` is set.

        Args:
            offset: Number of items to skip.
            limit: Maximum number of items on the page, or `None` for all the remaining items.
            clean: Whether to leave out the empty items and the fields starting with `#`.
            desc: Whether to count the positions from the last item pushed.
            fields: The fields to keep in each item, in this order.
            omit: The fields to leave out of each item.
            unwind: The array fields to unwind, each element becoming a separate item.
            skip_empty: Whether to leave out the empty items.
            skip_hidden: Whether to leave out the fields starting with `#`.
            flatten: The fields whose nested objects become flat keys.
            view: The dataset view to apply.

        Returns:
            The page, with `total` set to the number of items in the dataset, `count` to the number of stored items
            it covers, and `limit` to the passed `limit`, or to the number of the remaining items when it's `None`.
        """

    async def close(self) -> None:  # noqa: B027
        """Release resources held by a backend instance that was discarded before use.

        Only called by `StorageInstanceManager` when a newly opened backend is discarded right after opening (for
        example when the storage is already open under its ID, or when registering its close callback fails).
        `StorageBackend.close()` and `drop()` never call it.
        """
