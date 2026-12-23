from __future__ import annotations

import asyncio
import inspect
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Literal

from crawlee._utils.docs import docs_group
from crawlee._utils.wait import as_error_unless_cancelled, wait_for, wait_for_extendable
from crawlee.errors import AfterCommitError, NonRetryableError

from ._utils import DatasetItemSnapshots

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Mapping, Sequence

    from crawlee import Request
    from crawlee._types import AfterStorageCommitCallback, JsonSerializable
    from crawlee.storage_backends.models import KeyValueStoreRecord

    from ._dataset import Dataset
    from ._key_value_store import KeyValueStore
    from ._request_queue import RequestQueue


@docs_group('Storage data')
@dataclass(frozen=True, kw_only=True)
class StorageTransactionView:
    """The storage writes that a storage transaction recorded, such as those of one request handler run.

    The view holds the recorded items, records and deferred requests themselves, so changing them changes what's
    committed. Changing the requests added right away doesn't change the queue.
    """

    dataset_items: dict[str, list[Mapping[str, JsonSerializable]]]
    """The items pushed to each dataset, by the ID of the dataset, in the order they were pushed."""

    enqueued_requests: dict[str, list[Request]]
    """The requests added to each request queue, by the ID of the queue, each one once. These are the requests whose
    adding was deferred to the commit, or the requests added right away, which are recorded as requested. The order of
    the requests added right away can differ from the order of the calls, and the batches that
    `RequestQueue.add_requests` adds in the background without `wait_for_all_requests_to_be_added` are left out."""

    key_value_store_changes: dict[str, dict[str, KeyValueStoreRecord | None]]
    """The last record set under each key of each key-value store, by the ID of the store and the key, with `None` for
    a deleted record."""


@docs_group('Configuration')
@dataclass(frozen=True, kw_only=True)
class StorageWritePolicy:
    """How the storage transactions of a crawler handle the writes of a request, passed as its `transactional_storage`.

    Items pushed to a dataset and records set or deleted in a key-value store always wait for the commit.
    """

    request_queue: Literal['write_through', 'deferred'] | None = None
    """With `'write_through'`, requests added in the request handler go to the RQ right away and stay there when the
    request fails. With `'deferred'`, they go to the RQ with the other writes once the handler succeeds, so the crawler
    can't process them before. `None` keeps the default of the crawler, which is `'deferred'` in
    `AdaptivePlaywrightCrawler` and `'write_through'` in the others."""

    def __post_init__(self) -> None:
        if self.request_queue not in ('write_through', 'deferred', None):
            raise ValueError(
                f"`request_queue` must be 'write_through', 'deferred' or `None`, got {self.request_queue!r}."
            )


_current_transaction: ContextVar[StorageTransaction | None] = ContextVar('storage_transaction', default=None)


class StorageTransaction:
    """Record the storage writes made while the transaction is active, and apply them all on `commit`.

    Items pushed to a `Dataset` and records set or deleted in a `KeyValueStore` are recorded. Requests added to a
    `RequestQueue` are added right away, unless `defer_request_queue_adds` is set. `view` lists the requests added
    right away only with `keep_written_request_queue_adds`, since only `AdaptivePlaywrightCrawler` reads them. Once the
    transaction is no longer open, writes go straight to the storages again.
    """

    def __init__(
        self, *, defer_request_queue_adds: bool = False, keep_written_request_queue_adds: bool = False
    ) -> None:
        self._state: Literal['open', 'committing', 'committed', 'failed', 'rolled_back'] = 'open'
        self._defer_request_queue_adds = defer_request_queue_adds
        self._keep_written_request_queue_adds = keep_written_request_queue_adds
        self._dataset_items: dict[Dataset, DatasetItemSnapshots] = {}
        self._key_value_store_changes: dict[KeyValueStore, dict[str, KeyValueStoreRecord | None]] = {}
        self._request_queue_adds: dict[RequestQueue, dict[str, tuple[Request, bool, bool]]] = {}
        """The deferred requests of each queue by unique key, each with its `forefront` flag and whether the add
        reported it as new to the queue."""
        self._written_request_queue_adds: dict[RequestQueue, dict[str, Request]] = {}
        """The requests of each queue by unique key that were added right away. They're recorded only for `view`."""
        self._after_commit_callbacks: list[Callable[[], None]] = []
        self._after_storage_commit_callbacks: list[AfterStorageCommitCallback] = []

    @property
    def is_active(self) -> bool:
        """Whether the transaction records the writes, which is only while it's open."""
        return self._state == 'open'

    @property
    def is_committed(self) -> bool:
        """Whether `commit` has applied the recorded writes, or another transaction has taken them over."""
        return self._state == 'committed'

    @property
    def defer_request_queue_adds(self) -> bool:
        """Whether requests added to a `RequestQueue` are added only on `commit`."""
        return self._defer_request_queue_adds

    @contextmanager
    def activate(self) -> Generator[None]:
        """Make the transaction current inside the block and the tasks it starts, and roll it back on an error."""
        token = _current_transaction.set(self)
        try:
            yield
        except BaseException:
            self.rollback()
            raise
        finally:
            _current_transaction.reset(token)

    def record_dataset_items(self, dataset: Dataset, items: DatasetItemSnapshots) -> None:
        """Record items pushed to `dataset`."""
        self._dataset_items.setdefault(dataset, DatasetItemSnapshots()).extend(items)

    def record_key_value_store_change(
        self, key_value_store: KeyValueStore, key: str, record: KeyValueStoreRecord | None
    ) -> None:
        """Record a record set under `key` in `key_value_store`, or a deletion of the record for `None`."""
        self._key_value_store_changes.setdefault(key_value_store, {})[key] = record

    def get_key_value_store_changes(self, key_value_store: KeyValueStore) -> Mapping[str, KeyValueStoreRecord | None]:
        """Return the records recorded for `key_value_store` by key, with `None` for a deleted record."""
        return self._key_value_store_changes.get(key_value_store, {})

    def record_request_queue_add(
        self, request_queue: RequestQueue, request: Request, *, forefront: bool, is_new: bool
    ) -> bool:
        """Record a request added to `request_queue`, and return whether the transaction already holds it.

        A request already held isn't recorded again, as the queue doesn't add a request it already has. A forefront add
        moves it to the front, as the queue does. `is_new` tells whether the add reports the request as new to the
        queue.
        """
        requests = self._request_queue_adds.setdefault(request_queue, {})
        if request.unique_key in requests:
            if forefront:
                recorded_request, _, was_new = requests.pop(request.unique_key)
                requests[request.unique_key] = (recorded_request, True, was_new)
            return True

        # A copy, so that a change to the request after the call doesn't change what's added.
        requests[request.unique_key] = (request.model_copy(deep=True), forefront, is_new)
        return False

    def record_written_request_queue_adds(self, request_queue: RequestQueue, requests: Sequence[Request]) -> None:
        """Record requests that are added to `request_queue` right away, if the transaction keeps them and is open.

        `commit` doesn't add them again.
        """
        if not self._keep_written_request_queue_adds or not self.is_active:
            return

        written = self._written_request_queue_adds.setdefault(request_queue, {})
        for request in requests:
            written.setdefault(request.unique_key, request)

    def get_request_queue_add(self, request_queue: RequestQueue, unique_key: str) -> Request | None:
        """Return the request recorded for `request_queue` under `unique_key`, if any."""
        recorded = self._request_queue_adds.get(request_queue, {}).get(unique_key)
        return None if recorded is None else recorded[0]

    def count_new_request_queue_adds(self, request_queue: RequestQueue) -> int:
        """Return how many of the requests recorded for `request_queue` the adds reported as new to it."""
        requests = self._request_queue_adds.get(request_queue, {})
        return sum(is_new for _, _, is_new in requests.values())

    def after_commit(self, callback: Callable[[], None]) -> None:
        """Register a callback that `commit` calls after applying the recorded writes.

        The callback is also called when applying the writes fails partway, and it must not raise. It's called before
        the `after_storage_commit` callbacks. A transaction that takes over the writes with `absorb` takes over the
        callback too. A rollback drops it.
        """
        self._after_commit_callbacks.append(callback)

    def after_storage_commit(self, callback: AfterStorageCommitCallback) -> None:
        """Register a callback that `commit` calls with the error of applying the recorded writes, or with `None`.

        A transaction that takes over the writes with `absorb` takes over the callback too. A rollback drops it.
        """
        self._after_storage_commit_callbacks.append(callback)

    def absorb(self, other: StorageTransaction) -> None:
        """Take over the writes that `other` recorded and its callbacks, as if they were made here.

        The writes are applied when this transaction commits. `other` stops recording, as if it had committed.
        """
        other._state = 'committed'
        for dataset, items in other._dataset_items.items():
            self.record_dataset_items(dataset, items)

        for key_value_store, changes in other._key_value_store_changes.items():
            self._key_value_store_changes.setdefault(key_value_store, {}).update(changes)

        for request_queue, requests in other._request_queue_adds.items():
            recorded = self._request_queue_adds.setdefault(request_queue, {})
            for unique_key, request_add in requests.items():
                recorded.setdefault(unique_key, request_add)

        self._after_commit_callbacks.extend(other._after_commit_callbacks)
        self._after_storage_commit_callbacks.extend(other._after_storage_commit_callbacks)
        other._drop_records()

    def view(self) -> StorageTransactionView:
        """Return the recorded writes."""
        enqueued_requests = {
            request_queue.id: [request for request, _, _ in requests.values()]
            for request_queue, requests in self._request_queue_adds.items()
        }
        for request_queue, written in self._written_request_queue_adds.items():
            enqueued_requests.setdefault(request_queue.id, []).extend(written.values())

        return StorageTransactionView(
            dataset_items={dataset.id: list(items) for dataset, items in self._dataset_items.items()},
            enqueued_requests=enqueued_requests,
            key_value_store_changes={
                key_value_store.id: dict(changes) for key_value_store, changes in self._key_value_store_changes.items()
            },
        )

    async def commit(self, *, timeout: timedelta | None = None) -> None:
        """Apply the recorded writes and call the callbacks, unless the transaction is no longer open.

        The key-value stores are written first and the datasets last, since a retry after a failed commit sets the
        records and adds the requests again without a change, but would push the items twice.

        The `after_storage_commit` callbacks are called in the order they were registered, and the first one that raises
        stops the rest. When applying the writes fails, the error of that callback replaces the error of applying them.
        Once the writes are applied, it's raised as an `AfterCommitError`, unless it's a `NonRetryableError`, since a
        retry would apply them again.

        Args:
            timeout: The time limit for applying the writes, and another one for calling the `after_storage_commit`
                callbacks. `None` sets no limit.
        """
        if self._state != 'open':
            return

        self._state = 'committing'
        callbacks = self._after_storage_commit_callbacks.copy()
        timeout_message = None
        if timeout is not None:
            timeout_message = f'Committing the request handler result timed out after {timeout.total_seconds()} seconds'

        try:
            try:
                await wait_for(self._apply_writes, timeout=timeout, timeout_message=timeout_message)
            except BaseException:
                self._state = 'failed'
                raise
            finally:
                for callback in self._after_commit_callbacks:
                    callback()
                self._drop_records()
        except Exception as error:
            # A callback that raises decides what the commit fails with.
            await _call_after_storage_commit_callbacks(callbacks, error, timeout)
            raise

        self._state = 'committed'

        try:
            await _call_after_storage_commit_callbacks(callbacks, None, timeout)
        except NonRetryableError:
            raise
        except Exception as error:
            raise AfterCommitError(str(error)) from error

    async def _apply_writes(self) -> None:
        """Write the recorded records, requests and items to the storages."""
        for key_value_store, changes in self._key_value_store_changes.items():
            for key, record in changes.items():
                if record is None:
                    await key_value_store.delete_value(key)
                else:
                    await key_value_store.set_value(key, record.value, content_type=record.content_type)

        for request_queue, requests in self._request_queue_adds.items():
            for forefront in (False, True):
                batch = [
                    request for request, request_forefront, _ in requests.values() if request_forefront is forefront
                ]
                if batch:
                    await request_queue.add_requests(
                        batch,
                        forefront=forefront,
                        wait_time_between_batches=timedelta(0),
                        wait_for_all_requests_to_be_added=True,
                    )

        for dataset, items in self._dataset_items.items():
            await dataset.push_data(items)

    def rollback(self) -> None:
        """Drop the recorded writes, unless the transaction is no longer open."""
        if self._state == 'open':
            self._state = 'rolled_back'
            self._drop_records()

    def _drop_records(self) -> None:
        """Drop the writes and callbacks once the transaction is closed, since a task started in it keeps it alive."""
        self._dataset_items.clear()
        self._key_value_store_changes.clear()
        self._request_queue_adds.clear()
        self._written_request_queue_adds.clear()
        self._after_commit_callbacks.clear()
        self._after_storage_commit_callbacks.clear()


async def _call_after_storage_commit_callbacks(
    callbacks: list[AfterStorageCommitCallback], error: Exception | None, timeout: timedelta | None
) -> None:
    """Call the `after_storage_commit` callbacks in order with `error`, within `timeout`."""

    async def call_all() -> None:
        for callback in callbacks:
            try:
                result = callback(error)
                if inspect.isawaitable(result):
                    await result
            except asyncio.CancelledError as e:
                if (stray_error := as_error_unless_cancelled(e)) is None:
                    raise
                raise stray_error from e

    if timeout is None:
        await call_all()
        return

    await wait_for_extendable(
        call_all,
        timeout=timeout,
        timeout_message=lambda total: (
            f'Calling the `after_storage_commit` callbacks timed out after {total.total_seconds()} seconds'
        ),
    )


def active_storage_transaction() -> StorageTransaction | None:
    """Return the current storage transaction if it's open."""
    transaction = _current_transaction.get()
    if transaction is None or not transaction.is_active:
        return None
    return transaction


@docs_group('Functions')
def reject_in_storage_transaction(operation: str) -> None:
    """Raise a `RuntimeError` inside a storage transaction, such as in a request handler.

    Call it at the start of an operation that can't be rolled back with the storage writes of the request. In a request
    handler, the error fails the request like any other error, so its storage writes are dropped. Inside
    `direct_storage_access()` and in a crawler with `transactional_storage=False`, it doesn't raise.

    ### Usage

    ```python
    from crawlee.storages import reject_in_storage_transaction

    async def send_invoice(order_id: str) -> None:
        reject_in_storage_transaction('send_invoice()')
        ...
    ```

    Args:
        operation: The name of the operation, for the error message.

    Raises:
        RuntimeError: If a storage transaction is active.
    """
    if active_storage_transaction() is not None:
        raise RuntimeError(
            f"{operation} can't be used inside a storage transaction, since it can't be rolled back. To apply it right "
            'away, call it inside `direct_storage_access()`.'
        )


@docs_group('Functions')
@contextmanager
def direct_storage_access() -> Generator[None]:
    """Apply the storage operations made inside the block right away, outside of the storage transaction.

    Unless created with `transactional_storage=False`, crawlers record the storage writes of a request in a storage
    transaction, and apply them only once the handler succeeds. Writes made inside this block, and in the tasks started
    inside it, are applied right away and stay when the request fails. Operations that can't be rolled back, such as
    `Dataset.drop`, are allowed inside it.

    ### Usage

    ```python
    from crawlee.storages import Dataset, direct_storage_access

    @crawler.router.default_handler
    async def handler(context: BasicCrawlingContext) -> None:
        with direct_storage_access():
            dataset = await Dataset.open(name='scratch')
            await dataset.drop()
    ```
    """
    token = _current_transaction.set(None)
    try:
        yield
    finally:
        _current_transaction.reset(token)
