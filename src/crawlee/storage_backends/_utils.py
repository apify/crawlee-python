from __future__ import annotations

import bisect
import itertools
import json
import logging
from asyncio import sleep as _retry_sleep  # Using alias for testing purposes
from datetime import UTC, datetime, timedelta
from functools import wraps
from typing import TYPE_CHECKING, Any, TypeVar, cast

from crawlee.storage_backends.models import AddRequestsResponse

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Iterator, Sequence

    from crawlee import Request
    from crawlee._utils.log import LoggerOnce
    from crawlee.storage_backends.models import KeyValueStoreRecordMetadata

T = TypeVar('T')
TAddBatch = TypeVar('TAddBatch', bound='Callable[..., Awaitable[AddRequestsResponse]]')

logger = logging.getLogger(__name__)

_TIMESTAMP_WRITE_INTERVAL = timedelta(seconds=5)

_ADD_RETRIES = 5
"""How many times a storage backend tries again the requests that it didn't add."""

_ADD_RETRY_WAIT = timedelta(seconds=1)
"""The wait before the first retry of an add, longer by as much before each later one."""


def retry_unprocessed_requests(add_batch: TAddBatch) -> TAddBatch:
    """Try again the requests that the decorated `add_batch_of_requests` returns as unprocessed."""

    @wraps(add_batch)
    async def wrapper(backend: Any, requests: Sequence[Request], *args: Any, **kwargs: Any) -> AddRequestsResponse:
        response = await add_batch(backend, requests, *args, **kwargs)
        processed_requests = list(response.processed_requests)

        for retry in range(1, _ADD_RETRIES + 1):
            if not response.unprocessed_requests:
                break

            unprocessed_keys = {request.unique_key for request in response.unprocessed_requests}
            requests = [request for request in requests if request.unique_key in unprocessed_keys]
            logger.debug(
                'Adding %s unprocessed requests again (retry %s of %s)', len(unprocessed_keys), retry, _ADD_RETRIES
            )
            await _retry_sleep((_ADD_RETRY_WAIT * retry).total_seconds())

            response = await add_batch(backend, requests, *args, **kwargs)
            processed_requests.extend(response.processed_requests)

        return AddRequestsResponse(
            processed_requests=processed_requests,
            unprocessed_requests=response.unprocessed_requests,
        )

    return cast('TAddBatch', wrapper)


def load_json_object(data: str | bytes) -> dict[str, Any] | None:
    """Return the stored JSON object of a request that can't be loaded, or `None` if the data isn't a JSON object."""
    try:
        record = json.loads(data)
    except (ValueError, RecursionError):
        return None

    return record if isinstance(record, dict) else None


def add_load_error(data: str | bytes, error: Exception) -> str | bytes:
    """Add the error and the handling time to the stored JSON of a request that can't be loaded.

    Data that isn't a JSON object is returned unchanged.
    """
    record = load_json_object(data)
    if record is None:
        return data

    error_messages = record.get('errorMessages')
    if not isinstance(error_messages, list):
        error_messages = []

    record['errorMessages'] = [*error_messages, repr(error)]
    record['handledAt'] = datetime.now(UTC).isoformat()
    return json.dumps(record)


class TimestampThrottle:
    """Decide which of the `accessed_at` and `modified_at` metadata timestamps a storage backend writes.

    A timestamp that goes into a metadata write made anyway, such as a changed counter, is always written. On its own,
    each timestamp is written at most once per interval, so the stored one trails the last access or modification by a
    few seconds. Writing `modified_at` also writes `accessed_at` and restarts its interval.
    """

    def __init__(self) -> None:
        self._accessed_at: datetime | None = None
        self._modified_at: datetime | None = None

    def to_write(self, now: datetime, *, modified: bool, with_other_changes: bool = False) -> tuple[bool, bool]:
        """Return whether to write `accessed_at` and `modified_at` for an access at `now`, and count them as written.

        Args:
            now: The time to write.
            modified: Whether the access modifies the storage.
            with_other_changes: Whether the metadata is written anyway.
        """
        write_modified_at = modified and (with_other_changes or self._is_due(self._modified_at, now))
        write_accessed_at = write_modified_at or with_other_changes or self._is_due(self._accessed_at, now)

        if write_modified_at:
            self._modified_at = now
        if write_accessed_at:
            self._accessed_at = now

        return write_accessed_at, write_modified_at

    def reset(self) -> None:
        """Forget the earlier writes, so that the next timestamps are written at once."""
        self._accessed_at = None
        self._modified_at = None

    @staticmethod
    def _is_due(last_written: datetime | None, now: datetime) -> bool:
        # A clock set back makes the earlier write look as if it came from the future.
        return last_written is None or now < last_written or now - last_written >= _TIMESTAMP_WRITE_INTERVAL


def batch_records_by_size(
    records: Iterable[KeyValueStoreRecordMetadata],
    *,
    max_records: int,
    max_bytes: int,
) -> Iterator[list[KeyValueStoreRecordMetadata]]:
    """Group record metadata into batches bounded by record count and by total record size.

    Each batch is meant to be read in a single call, so the size bound keeps a store with large values from loading
    too many of them into memory at once. A record whose size alone exceeds `max_bytes` is still yielded, but alone in
    its batch. A record with unknown size counts as empty.
    """
    batch: list[KeyValueStoreRecordMetadata] = []
    batch_size = 0

    for record in records:
        record_size = record.size or 0
        if batch and (len(batch) >= max_records or batch_size + record_size > max_bytes):
            yield batch
            batch, batch_size = [], 0

        batch.append(record)
        batch_size += record_size

    if batch:
        yield batch


class SortedKeys:
    """The keys of a key-value store kept in sorted order, so that a page of them is listed without sorting them all.

    Added and removed keys are kept aside and merged into the sorted keys on the next `page` call, so a write stays
    cheap even when no listing continues.
    """

    def __init__(self, keys: Iterable[str]) -> None:
        self._keys = sorted(keys)
        self._added = set[str]()
        self._removed = set[str]()

    def add(self, key: str) -> None:
        """Add the key, unless it's already there."""
        self._added.add(key)

    def discard(self, key: str) -> None:
        """Remove the key, if it's there."""
        self._added.discard(key)
        index = bisect.bisect_left(self._keys, key)
        if index < len(self._keys) and self._keys[index] == key:
            self._removed.add(key)

    def page(self, *, prefix: str | None, exclusive_start_key: str | None, limit: int) -> tuple[list[str], str | None]:
        """Return the keys on one page, and the `exclusive_start_key` of the next page or `None` after the last one."""
        self._merge_changes()

        start = 0
        if prefix is not None:
            start = bisect.bisect_left(self._keys, prefix)
        if exclusive_start_key is not None:
            start = max(start, bisect.bisect_right(self._keys, exclusive_start_key))

        # One key over the limit shows whether more keys follow.
        candidates = self._keys[start : start + limit + 1]
        if prefix is not None:
            # The keys with the prefix follow each other in the sorted order.
            candidates = list(itertools.takewhile(lambda key: key.startswith(prefix), candidates))

        keys = candidates[:limit]
        next_exclusive_start_key = keys[-1] if len(candidates) > limit else None
        return keys, next_exclusive_start_key

    def _merge_changes(self) -> None:
        if not self._added and not self._removed:
            return

        changed = self._added | self._removed
        keys = [key for key in self._keys if key not in changed]
        keys.extend(sorted(self._added))
        # Two sorted runs, which the sort merges in linear time.
        keys.sort()

        self._keys = keys
        self._added.clear()
        self._removed.clear()


def slice_dataset_page(items: Sequence[T], *, offset: int, limit: int, desc: bool) -> Sequence[T]:
    """Return the items on a dataset page in page order, with the positions counted from the last item when `desc`."""
    if not desc:
        return items[offset : offset + limit]

    # The page is the reversed slice that ends `offset` items before the end.
    stop = max(len(items) - offset, 0)
    start = max(stop - limit, 0)
    return items[start:stop][::-1]


def warn_unsupported_list_options(logger_once: LoggerOnce, backend: object, **list_options: Any) -> None:
    """Warn, once for each set of options, about the dataset list options that the backend ignores."""
    unsupported = [name for name, value in list_options.items() if value not in (False, None)]
    if unsupported:
        logger_once.log(
            'The arguments %s of get_data are not supported by %s.',
            unsupported,
            type(backend).__name__,
            key=','.join(unsupported),
            level=logging.WARNING,
        )
