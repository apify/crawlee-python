from __future__ import annotations

import asyncio
import json
import shutil
from collections.abc import Mapping
from datetime import UTC, datetime
from logging import getLogger
from pathlib import Path
from typing import TYPE_CHECKING, Self

from pydantic import ValidationError
from typing_extensions import override

from crawlee._consts import METADATA_FILENAME
from crawlee._types import JsonSerializable
from crawlee._utils.crypto import crypto_random_object_id
from crawlee._utils.file import atomic_write, json_dumps, validate_subdirectory
from crawlee._utils.log import LoggerOnce
from crawlee._utils.raise_if_too_many_kwargs import raise_if_too_many_kwargs
from crawlee.storage_backends._base import DatasetBackend
from crawlee.storage_backends._utils import TimestampThrottle, slice_dataset_page, warn_unsupported_list_options
from crawlee.storage_backends.models import DatasetItemsListPage, DatasetMetadata

if TYPE_CHECKING:
    from collections.abc import Sequence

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
    """

    _STORAGE_SUBDIR = 'datasets'
    """The name of the subdirectory where datasets are stored."""

    _STORAGE_SUBSUBDIR_DEFAULT = 'default'
    """The name of the subdirectory for the default dataset."""

    _ITEM_FILENAME_DIGITS = 9
    """Number of digits used for the dataset item file names (e.g., 000000019.json)."""

    def __init__(
        self,
        *,
        metadata: DatasetMetadata,
        path_to_dataset: Path,
        lock: asyncio.Lock,
    ) -> None:
        """Initialize a new instance.

        Preferably use the `FileSystemDatasetBackend.open` class method to create a new instance.
        """
        self._metadata = metadata

        self._path_to_dataset = path_to_dataset
        """The full path to the dataset directory."""

        self._lock = lock
        """A lock to ensure that only one operation is performed at a time."""

        self._logger_once = LoggerOnce(logger)
        """Logs the warning about each set of unsupported list options once for this dataset."""

        self._timestamp_throttle = TimestampThrottle()
        """Spares the metadata file writes of timestamps alone that aren't due yet."""

    @override
    async def get_metadata(self) -> DatasetMetadata:
        return self._metadata

    @property
    def path_to_dataset(self) -> Path:
        """The full path to the dataset directory."""
        return self._path_to_dataset

    @property
    def path_to_metadata(self) -> Path:
        """The full path to the dataset metadata file."""
        return self.path_to_dataset / METADATA_FILENAME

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
        # Validate input parameters.
        raise_if_too_many_kwargs(id=id, name=name, alias=alias)

        dataset_base_path = Path(configuration.storage_dir) / cls._STORAGE_SUBDIR

        if not dataset_base_path.exists():
            await asyncio.to_thread(dataset_base_path.mkdir, parents=True, exist_ok=True)

        # Get a new instance by ID.
        if id:
            found = False
            for dataset_dir in dataset_base_path.iterdir():
                if not dataset_dir.is_dir():
                    continue

                path_to_metadata = dataset_dir / METADATA_FILENAME
                if not path_to_metadata.exists():
                    continue

                try:
                    file = await asyncio.to_thread(path_to_metadata.open, mode='r', encoding='utf-8')
                    try:
                        file_content = json.load(file)
                        metadata = DatasetMetadata(**file_content)
                        if metadata.id == id:
                            backend = cls(
                                metadata=metadata,
                                path_to_dataset=dataset_base_path / dataset_dir,
                                lock=asyncio.Lock(),
                            )
                            await backend._update_metadata(update_accessed_at=True)
                            found = True
                            break
                    finally:
                        await asyncio.to_thread(file.close)
                except (json.JSONDecodeError, UnicodeDecodeError, ValidationError):
                    continue

            if not found:
                raise ValueError(f'Dataset with ID "{id}" not found')

        # Get a new instance by name or alias.
        else:
            path_to_dataset = validate_subdirectory(dataset_base_path, name or alias or 'default')
            path_to_metadata = path_to_dataset / METADATA_FILENAME

            # If the dataset directory exists, reconstruct the backend from the metadata file.
            if path_to_dataset.exists() and path_to_metadata.exists():
                file = await asyncio.to_thread(path_to_metadata.open, mode='r', encoding='utf-8')
                try:
                    file_content = json.load(file)
                finally:
                    await asyncio.to_thread(file.close)
                try:
                    metadata = DatasetMetadata(**file_content)
                except ValidationError as exc:
                    raise ValueError(f'Invalid metadata file for dataset "{name or alias}"') from exc

                backend = cls(
                    metadata=metadata,
                    path_to_dataset=path_to_dataset,
                    lock=asyncio.Lock(),
                )

                await backend._update_metadata(update_accessed_at=True)

            # Otherwise, create a new dataset backend.
            else:
                now = datetime.now(UTC)
                metadata = DatasetMetadata(
                    id=crypto_random_object_id(),
                    name=name,
                    created_at=now,
                    accessed_at=now,
                    modified_at=now,
                    item_count=0,
                )
                backend = cls(
                    metadata=metadata,
                    path_to_dataset=path_to_dataset,
                    lock=asyncio.Lock(),
                )

                # Item files written without a metadata file, such as by Crawlee JS or by hand, are counted up to the
                # highest number, so that they're read and a push doesn't overwrite them.
                data_files = await backend._get_sorted_data_files()
                item_numbers = [int(file.stem) for file in data_files if file.stem.isdigit()]
                await backend._update_metadata(new_item_count=max(item_numbers, default=0))

        return backend

    @override
    async def drop(self) -> None:
        async with self._lock:
            if self.path_to_dataset.exists():
                await asyncio.to_thread(shutil.rmtree, self.path_to_dataset)

            # The item files are numbered by the item count, so a push after the drop starts again from 1.
            self._metadata.item_count = 0

    @override
    async def purge(self) -> None:
        async with self._lock:
            for file_path in await self._get_sorted_data_files():
                await asyncio.to_thread(file_path.unlink, missing_ok=True)

            await self._update_metadata(
                update_accessed_at=True,
                update_modified_at=True,
                force=True,
                new_item_count=0,
            )

    @override
    async def push_data(self, items: Sequence[Mapping[str, JsonSerializable]]) -> None:
        async with self._lock:
            new_item_count = self._metadata.item_count
            for item in items:
                new_item_count += 1
                await self._push_item(item, new_item_count)

            # now update metadata under the same lock
            await self._update_metadata(
                update_accessed_at=True,
                update_modified_at=True,
                new_item_count=new_item_count,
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

        # Read under the lock, so that a purge or drop of this dataset waits until the page is read and the metadata
        # is written.
        async with self._lock:
            # If the dataset directory does not exist, log a warning and return an empty page.
            if not self.path_to_dataset.exists():
                logger.warning('Dataset directory not found: %s', self.path_to_dataset)
                return DatasetItemsListPage(count=0, offset=offset, limit=limit or 0, total=0, desc=desc, items=[])

            total = self._metadata.item_count
            page_limit = limit if limit is not None else max(total - offset, 0)

            # The item files are numbered from 1 in the order the items were pushed, so a page is read by its numbers.
            item_numbers = slice_dataset_page(range(1, total + 1), offset=offset, limit=page_limit, desc=desc)
            item_files = [self._get_item_file_path(item_number) for item_number in item_numbers]
            items = await asyncio.to_thread(self._read_items, item_files)

            await self._update_metadata(update_accessed_at=True)

        # Return a paginated list page of dataset items.
        return DatasetItemsListPage(
            count=len(item_numbers),
            offset=offset,
            limit=page_limit,
            total=total,
            desc=desc,
            items=items,
        )

    @staticmethod
    def _read_items(files: list[Path]) -> list[Mapping[str, JsonSerializable]]:
        """Read and parse the item files, skipping the ones that disappeared, can't be parsed or don't hold a dict."""
        items = list[Mapping[str, JsonSerializable]]()

        for file_path in files:
            try:
                item = json.loads(file_path.read_bytes())
            except FileNotFoundError:
                logger.warning('File disappeared during get_data(): %s, skipping', file_path)
                continue
            except ValueError:
                # Invalid JSON and text that isn't UTF-8.
                logger.exception('Corrupt JSON in %s, skipping', file_path)
                continue

            if not isinstance(item, dict):
                logger.warning('Dataset item %s in %s is not a dict, skipping', file_path.name, file_path.parent)
                continue

            items.append(item)

        return items

    async def _update_metadata(
        self,
        *,
        new_item_count: int | None = None,
        update_accessed_at: bool = False,
        update_modified_at: bool = False,
        force: bool = False,
    ) -> None:
        """Update the dataset metadata file with current information.

        Args:
            new_item_count: If provided, update the item count to this value.
            update_accessed_at: If True, update the `accessed_at` timestamp to the current time when it's due.
            update_modified_at: If True, update the `modified_at` timestamp to the current time when it's due.
            force: If True, update the requested timestamps also when they aren't due.
        """
        now = datetime.now(UTC)

        count_changed = new_item_count not in (None, self._metadata.item_count)

        if update_accessed_at or update_modified_at:
            update_accessed_at, update_modified_at = self._timestamp_throttle.to_write(
                now, modified=update_modified_at, with_other_changes=count_changed or force
            )
            if not update_accessed_at:
                return

        if update_accessed_at:
            self._metadata.accessed_at = now
        if update_modified_at:
            self._metadata.modified_at = now
        if new_item_count is not None:
            self._metadata.item_count = new_item_count

        try:
            # Ensure the parent directory for the metadata file exists.
            await asyncio.to_thread(self.path_to_metadata.parent.mkdir, parents=True, exist_ok=True)

            # Dump the serialized metadata to the file.
            data = await json_dumps(self._metadata.model_dump(by_alias=True))
            await atomic_write(self.path_to_metadata, data)
        except BaseException:
            # The file keeps the timestamps of the last write that went through, so the next write updates it at once.
            self._timestamp_throttle.reset()
            raise

    async def _push_item(self, item: Mapping[str, JsonSerializable], item_id: int) -> None:
        """Push a single item to the dataset.

        This method writes the item as a JSON file with a zero-padded numeric filename
        that reflects its position in the dataset sequence.

        Args:
            item: The data item to add to the dataset.
            item_id: The sequential ID to use for this item's filename.
        """
        file_path = self._get_item_file_path(item_id)

        # Ensure the dataset directory exists.
        await asyncio.to_thread(self.path_to_dataset.mkdir, parents=True, exist_ok=True)

        # Dump the serialized item to the file.
        data = await json_dumps(item)
        await atomic_write(file_path, data)

    def _get_item_file_path(self, item_id: int) -> Path:
        """Return the path of the file of the item with the given sequential ID, zero-padded to a fixed width."""
        return self.path_to_dataset / f'{str(item_id).zfill(self._ITEM_FILENAME_DIGITS)}.json'

    async def _get_sorted_data_files(self) -> list[Path]:
        """Retrieve and return a sorted list of data files in the dataset directory.

        The files are sorted numerically based on the filename (without extension),
        which corresponds to the order items were added to the dataset.

        Returns:
            A list of `Path` objects pointing to data files, sorted by numeric filename.
        """
        # Retrieve and sort all JSON files in the dataset directory numerically.
        files = await asyncio.to_thread(
            lambda: sorted(
                filter(Path.is_file, self.path_to_dataset.glob('*.json')),
                key=lambda f: int(f.stem) if f.stem.isdigit() else 0,
            )
        )

        # Remove the metadata file from the list if present.
        if self.path_to_metadata in files:
            files.remove(self.path_to_metadata)

        return files
