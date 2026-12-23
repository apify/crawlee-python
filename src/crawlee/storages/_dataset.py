from __future__ import annotations

import logging
from dataclasses import replace
from io import StringIO
from typing import TYPE_CHECKING, overload

from typing_extensions import override

from crawlee import service_locator
from crawlee._utils.docs import docs_group
from crawlee._utils.file import export_csv_to_stream, export_json_to_stream

from ._base import Storage
from ._key_value_store import KeyValueStore
from ._stats import DatasetStats
from ._transaction import active_storage_transaction, reject_in_storage_transaction
from ._utils import DatasetItemSnapshots, snapshot_dataset_items, validate_storage_name

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping, Sequence
    from typing import Any, Literal, Unpack

    from crawlee._types import ExportDataCsvKwargs, ExportDataJsonKwargs, JsonSerializable
    from crawlee.configuration import Configuration
    from crawlee.storage_backends import StorageBackend
    from crawlee.storage_backends._base import DatasetBackend
    from crawlee.storage_backends.models import DatasetItemsListPage, DatasetMetadata

logger = logging.getLogger(__name__)


@docs_group('Storages')
class Dataset(Storage):
    """Dataset is a storage for managing structured tabular data.

    The dataset class provides a high-level interface for storing and retrieving structured data
    with consistent schema, similar to database tables or spreadsheets. It abstracts the underlying
    storage implementation details, offering a consistent API regardless of where the data is
    physically stored.

    Dataset operates in an append-only mode, allowing new records to be added but not modified
    or deleted after creation. This makes it particularly suitable for storing crawling results
    and other data that should be immutable once collected.

    The class provides methods for adding data, retrieving data with various filtering options,
    and exporting data to different formats. You can create a dataset using the `open` class method,
    specifying either a name or ID. The underlying storage implementation is determined by
    the configured storage backend.

    ### Usage

    ```python
    from crawlee.storages import Dataset

    # Open a dataset
    dataset = await Dataset.open(name='my-dataset')

    # Add data
    await dataset.push_data({'title': 'Example Product', 'price': 99.99})

    # Retrieve filtered data
    results = await dataset.get_data(limit=10, desc=True)

    # Export data
    await dataset.export_to('results.json', content_type='json')
    ```
    """

    def __init__(self, backend: DatasetBackend, id: str, name: str | None) -> None:
        """Initialize a new instance.

        Preferably use the `Dataset.open` constructor to create a new instance.

        Args:
            backend: The dataset backend to use.
            id: The unique identifier of the storage.
            name: The name of the storage, if available.
        """
        validate_storage_name(name)

        self._backend = backend
        self._id = id
        self._name = name
        self._stats = DatasetStats()

    @property
    @override
    def id(self) -> str:
        return self._id

    @property
    @override
    def name(self) -> str | None:
        return self._name

    @property
    def stats(self) -> DatasetStats:
        """The number of reads and writes issued to the storage backend by this instance.

        Each access returns a new copy. Writes recorded by a storage transaction count once they're committed.
        """
        return replace(self._stats)

    @override
    async def get_metadata(self) -> DatasetMetadata:
        return await self._backend.get_metadata()

    @override
    @classmethod
    async def open(
        cls,
        *,
        id: str | None = None,
        name: str | None = None,
        alias: str | None = None,
        configuration: Configuration | None = None,
        storage_backend: StorageBackend | None = None,
    ) -> Dataset:
        configuration = service_locator.get_configuration() if configuration is None else configuration
        storage_backend = service_locator.get_storage_backend() if storage_backend is None else storage_backend

        backend_opener_coro = storage_backend.create_dataset_backend(
            id=id, name=name, alias=alias, configuration=configuration
        )
        storage_backend_cache_key = storage_backend.get_storage_backend_cache_key(configuration=configuration)

        return await service_locator.storage_instance_manager.open_storage_instance(
            cls,
            id=id,
            name=name,
            alias=alias,
            backend_opener_coro=backend_opener_coro,
            register_close_callback=storage_backend.on_close,
            storage_backend_cache_key=storage_backend_cache_key,
        )

    @override
    async def drop(self) -> None:
        reject_in_storage_transaction('`Dataset.drop()`')
        storage_instance_manager = service_locator.storage_instance_manager
        storage_instance_manager.remove_from_cache(self)
        await self._backend.drop()

    @override
    async def purge(self) -> None:
        reject_in_storage_transaction('`Dataset.purge()`')
        await self._backend.purge()

    async def push_data(self, data: Sequence[Mapping[str, JsonSerializable]] | Mapping[str, JsonSerializable]) -> None:
        """Store an object or an array of objects to the dataset.

        Local storage backends impose no size limit on the pushed data. Some remote storage backends do,
        however. For example, when running on the Apify platform, the receiving API only accepts objects
        whose JSON representation is smaller than 9MB, and each item of a passed array is subject to the
        same per-item limit (the array itself may be of any size).

        Each item is stored as a copy, so changing it after the push doesn't change the dataset. `NaN` and infinite
        numbers are stored as `None`, and dict keys that aren't strings become strings.

        Args:
            data: A JSON serializable data structure to be stored in the dataset.

        Raises:
            TypeError: If an item isn't a dict or another mapping, holds a value JSON doesn't support, such as a
                `datetime`, or has a key JSON can't represent, such as a tuple.
            ValueError: If an item contains a circular reference, or a string with an unpaired surrogate.
        """
        # Items replayed by a storage transaction were checked and copied when they were pushed.
        snapshots = data if isinstance(data, DatasetItemSnapshots) else snapshot_dataset_items(data)

        if not snapshots:
            return

        if (transaction := active_storage_transaction()) is not None:
            transaction.record_dataset_items(self, snapshots)
            return

        self._stats.write_count += 1
        await self._backend.push_data(snapshots)

    async def get_data(
        self,
        *,
        offset: int = 0,
        limit: int | None = 999_999_999_999,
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
        """Retrieve a paginated list of items from a dataset based on various filtering parameters.

        This method provides the flexibility to filter, sort, and modify the appearance of dataset items
        when listed. Each parameter modifies the result set according to its purpose. The method also
        supports pagination through 'offset' and 'limit' parameters.

        The options are passed to the storage backend, which applies the ones it supports, as the Apify platform does.
        The built-in storage backends apply only `offset`, `limit` and `desc`, and log a warning for the other options
        except `skip_empty`, which `Dataset` applies itself.

        Args:
            offset: Skips the specified number of items at the start.
            limit: The maximum number of items to retrieve. Unlimited if None.
            clean: Return only non-empty items and excludes hidden fields. Shortcut for skip_hidden and skip_empty.
            desc: Set to True to sort results in descending order.
            fields: Fields to include in each item. Sorts fields as specified if provided.
            omit: Fields to exclude from each item.
            unwind: Unwinds items by a specified array field, turning each element into a separate item.
            skip_empty: Excludes empty items from the results if True. `offset` and `limit` count them too, so fewer
                than `limit` items may be returned.
            skip_hidden: Excludes fields starting with '#' if True.
            flatten: Fields to be flattened in returned items.
            view: Specifies the dataset view to be used.

        Returns:
            An object with filtered, sorted, and paginated dataset items plus pagination details.

        Raises:
            ValueError: If `offset` or `limit` is negative.
        """
        _check_offset_and_limit(offset=offset, limit=limit)

        self._stats.read_count += 1
        page = await self._backend.get_data(
            offset=offset,
            limit=limit,
            clean=clean,
            desc=desc,
            fields=fields,
            omit=omit,
            unwind=unwind,
            skip_empty=skip_empty,
            skip_hidden=skip_hidden,
            flatten=flatten,
            view=view,
        )

        # The empty items are left out also when the backend doesn't skip them itself, and `clean` includes
        # `skip_empty`. `count` stays the number of stored items the page covers.
        if skip_empty or clean:
            page = page.model_copy(update={'items': [item for item in page.items if item]})

        return page

    async def iterate_items(
        self,
        *,
        offset: int = 0,
        limit: int | None = 999_999_999_999,
        clean: bool = False,
        desc: bool = False,
        fields: list[str] | None = None,
        omit: list[str] | None = None,
        unwind: list[str] | None = None,
        skip_empty: bool = False,
        skip_hidden: bool = False,
        chunk_size: int = 1000,
    ) -> AsyncIterator[Mapping[str, JsonSerializable]]:
        """Iterate over items in the dataset according to specified filters and sorting.

        This method allows for asynchronously iterating through dataset items while applying various filters such as
        skipping empty items, hiding specific fields, and sorting. It supports pagination via `offset` and `limit`
        parameters, and can modify the appearance of dataset items using `fields`, `omit`, `unwind`, `skip_empty`, and
        `skip_hidden` parameters.

        The items are read page by page, `chunk_size` items at a time, so an item pushed while the iteration is in
        progress may be yielded. With `desc`, such an item shifts the following pages, so an item already yielded may be
        yielded again. With `SqlStorageBackend` on PostgreSQL, MySQL or MariaDB, the items of pushes running at the same
        time may become visible out of order, so an item may also be yielded twice and another one skipped. The options
        are passed to the storage backend the same way as by `get_data`.

        Args:
            offset: Skips the specified number of items at the start.
            limit: The maximum number of items to retrieve. Unlimited if None.
            clean: Return only non-empty items and excludes hidden fields. Shortcut for skip_hidden and skip_empty.
            desc: Set to True to sort results in descending order.
            fields: Fields to include in each item. Sorts fields as specified if provided.
            omit: Fields to exclude from each item.
            unwind: Unwinds items by a specified array field, turning each element into a separate item.
            skip_empty: Excludes empty items from the results if True. `offset` and `limit` count them too, so fewer
                than `limit` items may be returned.
            skip_hidden: Excludes fields starting with '#' if True.
            chunk_size: Maximum number of items read with a single storage backend call.

        Raises:
            ValueError: If `offset` or `limit` is negative, or `chunk_size` is less than 1.

        Yields:
            An asynchronous iterator of dictionary objects, each representing a dataset item after applying
            the specified filters and transformations.
        """
        pages = self._iterate_pages(
            offset=offset,
            limit=limit,
            desc=desc,
            chunk_size=chunk_size,
            clean=clean,
            fields=fields,
            omit=omit,
            unwind=unwind,
            skip_empty=skip_empty,
            skip_hidden=skip_hidden,
        )

        async for page_items in pages:
            for item in page_items:
                if (skip_empty or clean) and not item:
                    continue
                yield item

    def __aiter__(self) -> AsyncIterator[Mapping[str, JsonSerializable]]:
        """Iterate over all items in the dataset.

        Allows using the dataset directly in an `async for` loop. It is equivalent to calling `iterate_items`
        with the default arguments.

        ### Usage

        ```python
        async for item in dataset:
            print(item)
        ```
        """
        return self.iterate_items()

    async def list_items(
        self,
        *,
        offset: int = 0,
        limit: int | None = 999_999_999_999,
        clean: bool = False,
        desc: bool = False,
        fields: list[str] | None = None,
        omit: list[str] | None = None,
        unwind: list[str] | None = None,
        skip_empty: bool = False,
        skip_hidden: bool = False,
        chunk_size: int = 1000,
    ) -> list[Mapping[str, JsonSerializable]]:
        """Retrieve a list of all items from the dataset according to specified filters and sorting.

        This method collects all dataset items into a list while applying various filters such as
        skipping empty items, hiding specific fields, and sorting. It supports pagination via `offset` and `limit`
        parameters, and can modify the appearance of dataset items using `fields`, `omit`, `unwind`, `skip_empty`, and
        `skip_hidden` parameters.

        Args:
            offset: Skips the specified number of items at the start.
            limit: The maximum number of items to retrieve. Unlimited if None.
            clean: Return only non-empty items and excludes hidden fields. Shortcut for skip_hidden and skip_empty.
            desc: Set to True to sort results in descending order.
            fields: Fields to include in each item. Sorts fields as specified if provided.
            omit: Fields to exclude from each item.
            unwind: Unwinds items by a specified array field, turning each element into a separate item.
            skip_empty: Excludes empty items from the results if True. `offset` and `limit` count them too, so fewer
                than `limit` items may be returned.
            skip_hidden: Excludes fields starting with '#' if True.
            chunk_size: Maximum number of items read with a single storage backend call.

        Returns:
            A list of dictionary objects, each representing a dataset item after applying
            the specified filters and transformations.

        Raises:
            ValueError: If `offset` or `limit` is negative, or `chunk_size` is less than 1.
        """
        return [
            item
            async for item in self.iterate_items(
                offset=offset,
                limit=limit,
                clean=clean,
                desc=desc,
                fields=fields,
                omit=omit,
                unwind=unwind,
                skip_empty=skip_empty,
                skip_hidden=skip_hidden,
                chunk_size=chunk_size,
            )
        ]

    @overload
    async def export_to(
        self,
        key: str,
        *,
        content_type: Literal['json'],
        to_kvs_id: str | None = None,
        to_kvs_name: str | None = None,
        to_kvs_alias: str | None = None,
        to_kvs_storage_backend: StorageBackend | None = None,
        to_kvs_configuration: Configuration | None = None,
        **kwargs: Unpack[ExportDataJsonKwargs],
    ) -> None: ...

    @overload
    async def export_to(
        self,
        key: str,
        *,
        content_type: Literal['csv'],
        to_kvs_id: str | None = None,
        to_kvs_name: str | None = None,
        to_kvs_alias: str | None = None,
        to_kvs_storage_backend: StorageBackend | None = None,
        to_kvs_configuration: Configuration | None = None,
        collect_all_keys: bool = False,
        **kwargs: Unpack[ExportDataCsvKwargs],
    ) -> None: ...

    async def export_to(
        self,
        key: str,
        *,
        content_type: Literal['json', 'csv'] = 'json',
        to_kvs_id: str | None = None,
        to_kvs_name: str | None = None,
        to_kvs_alias: str | None = None,
        to_kvs_storage_backend: StorageBackend | None = None,
        to_kvs_configuration: Configuration | None = None,
        **kwargs: Any,
    ) -> None:
        """Export the entire dataset into a specified file stored under a key in a key-value store.

        This method consolidates all entries from a specified dataset into one file, which is then saved under a
        given key in a key-value store. The format of the exported file is determined by the `content_type` parameter.
        The target key-value store is selected by at most one of its ID, name, or alias.

        Args:
            key: The key under which to save the data in the key-value store.
            content_type: The format in which to export the data.
            to_kvs_id: ID of the key-value store to save the exported file.
                Specify only one of ID, name, or alias.
            to_kvs_name: Name of the key-value store to save the exported file.
                Specify only one of ID, name, or alias.
            to_kvs_alias: Alias of the key-value store to save the exported file.
                Specify only one of ID, name, or alias.
            to_kvs_storage_backend: Storage backend to use for the key-value store.
            to_kvs_configuration: Configuration for the key-value store.
            collect_all_keys: CSV only. When True, the columns are the keys of all items combined, so no value is
                dropped. When False, the columns are the keys of the first non-empty item, and keys introduced by
                later items are dropped with a warning.
            kwargs: Additional parameters for the export operation, specific to the chosen content type.
        """
        kvs = await KeyValueStore.open(
            id=to_kvs_id,
            name=to_kvs_name,
            alias=to_kvs_alias,
            configuration=to_kvs_configuration,
            storage_backend=to_kvs_storage_backend,
        )
        dst = StringIO()

        if content_type == 'csv':
            await export_csv_to_stream(self.iterate_items(), dst, **kwargs)
            await kvs.set_value(key, dst.getvalue(), content_type='text/csv')
        elif content_type == 'json':
            await export_json_to_stream(self.iterate_items(), dst, **kwargs)
            await kvs.set_value(key, dst.getvalue(), content_type='application/json')
        else:
            raise ValueError('Unsupported content type, expecting CSV or JSON')

    async def _iterate_pages(
        self,
        *,
        offset: int,
        limit: int | None,
        desc: bool,
        chunk_size: int,
        **list_options: Any,
    ) -> AsyncIterator[Sequence[Mapping[str, JsonSerializable]]]:
        """Iterate over the pages of items read from the storage backend, up to `limit` positions in total."""
        _check_offset_and_limit(offset=offset, limit=limit)

        if chunk_size < 1:
            raise ValueError(f'`chunk_size` must be at least 1, got {chunk_size}.')

        end = None if limit is None else offset + limit

        while end is None or offset < end:
            page_limit = chunk_size if end is None else min(chunk_size, end - offset)
            self._stats.read_count += 1
            page = await self._backend.get_data(offset=offset, limit=page_limit, desc=desc, **list_options)
            offset += page_limit

            yield page.items

            # A short page is the last one, unless the backend skipped items it couldn't read before the end.
            if len(page.items) < page_limit and offset >= page.total:
                return


def _check_offset_and_limit(*, offset: int, limit: int | None) -> None:
    """Raise `ValueError` for a negative `offset` or `limit`, which each storage backend would treat differently."""
    if offset < 0:
        raise ValueError(f'`offset` must be at least 0, got {offset}.')
    if limit is not None and limit < 0:
        raise ValueError(f'`limit` must be at least 0, got {limit}.')
