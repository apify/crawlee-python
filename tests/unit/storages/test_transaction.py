from __future__ import annotations

import asyncio
import re
from contextlib import suppress
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, Mock, call

import pytest

from crawlee import Request
from crawlee._utils.time import extend_active_timeouts
from crawlee.errors import AfterCommitError, NonRetryableError
from crawlee.storages import (
    Dataset,
    KeyValueStore,
    RequestQueue,
    StorageTransactionView,
    StorageWritePolicy,
    direct_storage_access,
    reject_in_storage_transaction,
)
from crawlee.storages._transaction import StorageTransaction
from tests._utils import poll_until_condition

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from crawlee.storage_backends.models import AddRequestsResponse


async def test_push_data_applied_once_on_commit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Items pushed in a transaction are stored only on commit, in one push to the dataset."""
    dataset = await Dataset.open()
    push_data = AsyncMock(wraps=dataset._backend.push_data)
    monkeypatch.setattr(dataset._backend, 'push_data', push_data)
    transaction = StorageTransaction()

    with transaction.activate():
        await dataset.push_data({'n': 1})
        await dataset.push_data([{'n': 2}, {'n': 3}])
        assert (await dataset.get_data()).items == []

        await transaction.commit()

    assert (await dataset.get_data()).items == [{'n': 1}, {'n': 2}, {'n': 3}]
    push_data.assert_called_once()


async def test_rollback_drops_writes() -> None:
    """A rolled back transaction stores nothing, and a later commit doesn't either."""
    dataset = await Dataset.open()
    kvs = await KeyValueStore.open()
    rq = await RequestQueue.open()
    transaction = StorageTransaction(defer_request_queue_adds=True)

    with transaction.activate():
        await dataset.push_data({'n': 1})
        await kvs.set_value('key', 'value')
        await rq.add_request('https://example.com')

        transaction.rollback()
        await transaction.commit()

    assert (await dataset.get_data()).items == []
    assert await kvs.get_value('key') is None
    assert await rq.get_total_count() == 0


async def test_kvs_point_reads_see_own_writes() -> None:
    """`get_value`, `get_record` and `record_exists` see the transaction's writes, while listings don't."""
    kvs = await KeyValueStore.open()
    await kvs.set_value('deleted', 'stored')
    transaction = StorageTransaction()

    with transaction.activate():
        await kvs.set_value('new', {'a': 1})
        await kvs.set_value('deleted', None)

        assert await kvs.get_value('new') == {'a': 1}
        record = await kvs.get_record('new')
        assert record is not None
        assert record.content_type == 'application/json; charset=utf-8'
        assert await kvs.record_exists('new')

        assert await kvs.get_value('deleted', 'default') == 'default'
        assert await kvs.get_record('deleted') is None
        assert not await kvs.record_exists('deleted')

        assert [record.key for record in await kvs.list_keys()] == ['deleted']

        await transaction.commit()

    assert [record.key for record in await kvs.list_keys()] == ['new']


async def test_kvs_read_record_is_a_copy() -> None:
    """Changing a record that `get_record` returns in a transaction doesn't change what's committed."""
    kvs = await KeyValueStore.open()
    transaction = StorageTransaction()

    with transaction.activate():
        await kvs.set_value('key', 'value')
        record = await kvs.get_record('key')
        assert record is not None
        record.value = b'changed'

        await transaction.commit()

    assert await kvs.get_value('key') == 'value'


@pytest.mark.parametrize(
    ('key', 'value'),
    [
        pytest.param('a/b', 'value', id='invalid-key'),
        pytest.param('', None, id='empty-key-deletion'),
    ],
)
async def test_invalid_key_records_nothing(key: str, value: str | None) -> None:
    """A `set_value` in a transaction raises for an invalid key and records no change."""
    kvs = await KeyValueStore.open()
    transaction = StorageTransaction()

    with transaction.activate(), pytest.raises(ValueError, match='A key-value store key must'):
        await kvs.set_value(key, value)

    assert transaction.view().key_value_store_changes == {}


@pytest.mark.parametrize(
    'defer_request_queue_adds',
    [
        pytest.param(True, id='deferred-adds'),
        pytest.param(False, id='adds-right-away'),
    ],
)
async def test_view_holds_recorded_writes(*, defer_request_queue_adds: bool) -> None:
    """The view holds the pushed items, the last record of each key or `None` for a deletion, and the added requests."""
    dataset = await Dataset.open()
    kvs = await KeyValueStore.open()
    rq = await RequestQueue.open()
    transaction = StorageTransaction(
        defer_request_queue_adds=defer_request_queue_adds, keep_written_request_queue_adds=True
    )

    with transaction.activate():
        await dataset.push_data({'n': 1})
        await kvs.set_value('key', 'first')
        await kvs.set_value('key', 'last')
        await kvs.set_value('deleted', None)
        await rq.add_request('https://example.com/1')
        await rq.add_requests(['https://example.com/2'])

    view = transaction.view()
    assert view.dataset_items == {dataset.id: [{'n': 1}]}
    record = view.key_value_store_changes[kvs.id]['key']
    assert record is not None
    assert record.value == b'last'
    assert view.key_value_store_changes[kvs.id]['deleted'] is None
    enqueued_urls = [request.url for request in view.enqueued_requests[rq.id]]
    assert enqueued_urls == ['https://example.com/1', 'https://example.com/2']


async def test_view_holds_known_requests() -> None:
    """The view holds the requests added right away also when the queue already knows them."""
    rq = await RequestQueue.open()
    await rq.add_requests(['https://example.com/1', 'https://example.com/2'])
    transaction = StorageTransaction(keep_written_request_queue_adds=True)

    with transaction.activate():
        await rq.add_request('https://example.com/1')
        await rq.add_requests(['https://example.com/2'])

    enqueued_urls = [request.url for request in transaction.view().enqueued_requests[rq.id]]
    assert enqueued_urls == ['https://example.com/1', 'https://example.com/2']


async def test_view_skips_unkept_written_adds() -> None:
    """The view leaves out the requests added right away unless the transaction keeps them."""
    rq = await RequestQueue.open()
    transaction = StorageTransaction()

    with transaction.activate():
        await rq.add_request('https://example.com/1')
        await rq.add_requests(['https://example.com/2'])

    assert transaction.view().enqueued_requests == {}


@pytest.mark.parametrize(
    ('wait_for_all_requests_to_be_added', 'expected_urls'),
    [
        pytest.param(False, ['https://example.com/1'], id='background'),
        pytest.param(True, ['https://example.com/1', 'https://example.com/2', 'https://example.com/3'], id='awaited'),
    ],
)
async def test_view_holds_batches_if_awaited(
    *, wait_for_all_requests_to_be_added: bool, expected_urls: list[str]
) -> None:
    """The view holds the later batches of `add_requests` added right away only when the call waits for them."""
    rq = await RequestQueue.open()
    transaction = StorageTransaction(keep_written_request_queue_adds=True)
    urls = ['https://example.com/1', 'https://example.com/2', 'https://example.com/3']

    with transaction.activate():
        await rq.add_requests(
            urls,
            batch_size=1,
            wait_time_between_batches=timedelta(0),
            wait_for_all_requests_to_be_added=wait_for_all_requests_to_be_added,
        )
        total_count = await poll_until_condition(rq.get_total_count, lambda count: count == len(urls))
        assert total_count == len(urls)

    enqueued_urls = [request.url for request in transaction.view().enqueued_requests[rq.id]]
    assert enqueued_urls == expected_urls


@pytest.mark.parametrize(
    'close',
    [
        pytest.param(lambda _transaction: None, id='committed'),
        pytest.param(lambda transaction: transaction.rollback(), id='rolled-back'),
        pytest.param(lambda transaction: StorageTransaction().absorb(transaction), id='taken-over'),
    ],
)
@pytest.mark.parametrize(
    'defer_request_queue_adds',
    [
        pytest.param(True, id='deferred-adds'),
        pytest.param(False, id='adds-right-away'),
    ],
)
async def test_closed_transaction_drops_writes(
    close: Callable[[StorageTransaction], None], *, defer_request_queue_adds: bool
) -> None:
    """A committed, rolled back or taken over transaction no longer holds the writes it recorded."""
    dataset = await Dataset.open()
    kvs = await KeyValueStore.open()
    rq = await RequestQueue.open()
    transaction = StorageTransaction(
        defer_request_queue_adds=defer_request_queue_adds, keep_written_request_queue_adds=True
    )

    with transaction.activate():
        await dataset.push_data({'n': 1})
        await kvs.set_value('key', 'value')
        await rq.add_request('https://example.com')

    close(transaction)
    await transaction.commit()

    assert transaction.view() == StorageTransactionView(
        dataset_items={}, enqueued_requests={}, key_value_store_changes={}
    )


async def test_closed_transaction_skips_late_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    """A later batch of an awaited `add_requests` call isn't recorded once its transaction is committed."""
    rq = await RequestQueue.open()
    committed = asyncio.Event()
    add_batch_of_requests = rq._backend.add_batch_of_requests

    async def add_first_batch_after_commit(requests: Sequence[Request], *, forefront: bool) -> AddRequestsResponse:
        if requests[0].url == 'https://example.com/1':
            await committed.wait()
        return await add_batch_of_requests(requests, forefront=forefront)

    add_mock = AsyncMock(side_effect=add_first_batch_after_commit)
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', add_mock)
    transaction = StorageTransaction(keep_written_request_queue_adds=True)

    with transaction.activate():
        add_task = asyncio.create_task(
            rq.add_requests(
                ['https://example.com/1', 'https://example.com/2'],
                batch_size=1,
                wait_time_between_batches=timedelta(0),
                wait_for_all_requests_to_be_added=True,
            )
        )
        # The call has to find the transaction open, which it does only if it starts before the commit.
        assert await poll_until_condition(lambda: add_mock.called)
    await transaction.commit()
    committed.set()
    await add_task

    assert await rq.get_total_count() == 2
    assert transaction.view().enqueued_requests == {}


@pytest.mark.parametrize(
    'request_queue',
    [
        pytest.param('Deferred', id='unknown-mode'),
        pytest.param(['deferred'], id='unhashable'),
    ],
)
def test_write_policy_rejects_unknown_mode(request_queue: object) -> None:
    """`StorageWritePolicy` rejects a `request_queue` that isn't a known mode."""
    with pytest.raises(ValueError, match=re.escape(f'got {request_queue!r}')):
        StorageWritePolicy(request_queue=request_queue)  # ty: ignore[invalid-argument-type]


async def test_absorb_takes_over_after_commit() -> None:
    """A transaction that takes over another calls both kinds of its callbacks on its commit."""
    transaction = StorageTransaction()
    callback = Mock()
    storage_callback = Mock()
    transaction.after_commit(callback)
    transaction.after_storage_commit(storage_callback)
    request_transaction = StorageTransaction()

    request_transaction.absorb(transaction)
    callback.assert_not_called()
    storage_callback.assert_not_called()
    await request_transaction.commit()

    callback.assert_called_once()
    storage_callback.assert_called_once_with(None)


async def test_after_commit_runs_on_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """A callback registered with `after_commit` is called when applying the writes fails."""
    kvs = await KeyValueStore.open()
    monkeypatch.setattr(kvs._backend, 'set_value', AsyncMock(side_effect=RuntimeError('storage unavailable')))
    transaction = StorageTransaction()
    callback = Mock()

    with transaction.activate():
        await kvs.set_value('key', 'value')
        transaction.after_commit(callback)

        with pytest.raises(RuntimeError, match=r'storage unavailable'):
            await transaction.commit()

    callback.assert_called_once()


async def test_after_storage_commit_runs_in_order() -> None:
    """The `after_storage_commit` callbacks, sync and async, are called in the order they were registered."""
    transaction = StorageTransaction()
    calls = Mock()
    calls.first = Mock()
    calls.second = AsyncMock()
    transaction.after_storage_commit(calls.first)
    transaction.after_storage_commit(calls.second)

    await transaction.commit()

    assert calls.mock_calls == [call.first(None), call.second(None)]
    calls.second.assert_awaited_once()


async def _stall(*_args: Any, **_kwargs: Any) -> None:
    await asyncio.sleep(10)


@pytest.mark.parametrize(
    ('set_value_effect', 'timeout', 'expected_type', 'expected_message'),
    [
        pytest.param(
            RuntimeError('storage unavailable'), None, RuntimeError, r'^storage unavailable$', id='write-error'
        ),
        pytest.param(
            _stall,
            timedelta(seconds=0.1),
            TimeoutError,
            r'^Committing the request handler result timed out after 0.1 seconds$',
            id='write-timeout',
        ),
    ],
)
async def test_after_storage_commit_gets_error(
    monkeypatch: pytest.MonkeyPatch,
    *,
    set_value_effect: Exception | Callable[..., Awaitable[None]],
    timeout: timedelta | None,
    expected_type: type[Exception],
    expected_message: str,
) -> None:
    """An `after_storage_commit` callback gets the error of applying the writes, and the commit raises it."""
    kvs = await KeyValueStore.open()
    monkeypatch.setattr(kvs._backend, 'set_value', AsyncMock(side_effect=set_value_effect))
    transaction = StorageTransaction()
    callback = AsyncMock()

    with transaction.activate():
        await kvs.set_value('key', 'value')
        transaction.after_storage_commit(callback)

    with pytest.raises(expected_type, match=expected_message) as exc_info:
        await transaction.commit(timeout=timeout)

    callback.assert_awaited_once_with(exc_info.value)


@pytest.mark.parametrize(
    ('fail_writes', 'callback_error_type', 'expected_type'),
    [
        pytest.param(False, RuntimeError, AfterCommitError, id='applied-wrapped'),
        pytest.param(False, NonRetryableError, NonRetryableError, id='applied-non-retryable'),
        pytest.param(True, RuntimeError, RuntimeError, id='failed-replaced'),
    ],
)
async def test_after_storage_commit_callback_raises(
    monkeypatch: pytest.MonkeyPatch,
    *,
    fail_writes: bool,
    callback_error_type: type[Exception],
    expected_type: type[Exception],
) -> None:
    """The first callback that raises stops the rest and sets the commit error, wrapped only after applied writes."""
    kvs = await KeyValueStore.open()
    if fail_writes:
        monkeypatch.setattr(kvs._backend, 'set_value', AsyncMock(side_effect=RuntimeError('storage unavailable')))
    callback_error = callback_error_type('callback failed')
    next_callback = Mock()
    transaction = StorageTransaction()

    with transaction.activate():
        await kvs.set_value('key', 'value')
        transaction.after_storage_commit(Mock(side_effect=callback_error))
        transaction.after_storage_commit(next_callback)

    with pytest.raises(expected_type, match=r'^callback failed$') as exc_info:
        await transaction.commit()

    assert type(exc_info.value) is expected_type
    raised = exc_info.value.__cause__ if expected_type is AfterCommitError else exc_info.value
    assert raised is callback_error
    next_callback.assert_not_called()


async def test_after_storage_commit_stray_cancel() -> None:
    """A `CancelledError` that no cancellation explains is raised from a callback as an `AfterCommitError`."""
    transaction = StorageTransaction()
    transaction.after_storage_commit(Mock(side_effect=asyncio.CancelledError()))

    with pytest.raises(AfterCommitError) as exc_info:
        await transaction.commit()

    assert isinstance(exc_info.value.__cause__, RuntimeError)
    assert isinstance(exc_info.value.__cause__.__cause__, asyncio.CancelledError)


async def test_after_storage_commit_timeout_wrapped() -> None:
    """`after_storage_commit` callbacks that run out of the commit timeout raise an `AfterCommitError`."""
    transaction = StorageTransaction()
    transaction.after_storage_commit(AsyncMock(side_effect=_stall))

    message = r'^Calling the `after_storage_commit` callbacks timed out after 0.1 seconds$'
    with pytest.raises(AfterCommitError, match=message) as exc_info:
        await transaction.commit(timeout=timedelta(seconds=0.1))

    assert isinstance(exc_info.value.__cause__, TimeoutError)


async def test_after_storage_commit_own_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """The `after_storage_commit` callbacks get a time limit of their own, apart from the one of the writes."""
    kvs = await KeyValueStore.open()
    set_value = kvs._backend.set_value

    async def slow_set_value(*args: Any, **kwargs: Any) -> None:
        await asyncio.sleep(0.6)
        await set_value(*args, **kwargs)

    async def slow_callback(_error: Exception | None) -> None:
        await asyncio.sleep(0.6)

    monkeypatch.setattr(kvs._backend, 'set_value', AsyncMock(side_effect=slow_set_value))
    callback = AsyncMock(side_effect=slow_callback)
    transaction = StorageTransaction()

    with transaction.activate():
        await kvs.set_value('key', 'value')
        transaction.after_storage_commit(callback)

    await transaction.commit(timeout=timedelta(seconds=1))

    callback.assert_awaited_once_with(None)


async def test_after_storage_commit_timeout_extended() -> None:
    """A callback that extends the active timeouts gets more time than the commit timeout."""

    async def extend_and_sleep(_error: Exception | None) -> None:
        extend_active_timeouts(timedelta(seconds=1))
        await asyncio.sleep(0.6)

    callback = AsyncMock(side_effect=extend_and_sleep)
    transaction = StorageTransaction()
    transaction.after_storage_commit(callback)

    await transaction.commit(timeout=timedelta(seconds=0.3))

    callback.assert_awaited_once_with(None)


async def test_reopened_store_shares_writes() -> None:
    """A store opened by ID and by name inside a transaction reads and commits the same writes."""
    transaction = StorageTransaction()

    with transaction.activate():
        by_name = await KeyValueStore.open(name='shared')
        await by_name.set_value('first', 1)
        by_id = await KeyValueStore.open(id=by_name.id)
        await by_id.set_value('second', 2)
        assert await by_id.get_value('first') == 1

        await transaction.commit()

    assert await by_name.get_value('first') == 1
    assert await by_name.get_value('second') == 2


async def test_commit_writes_kvs_first(monkeypatch: pytest.MonkeyPatch) -> None:
    """The commit sets the records first, then adds the requests and pushes the items, and calls the callbacks last."""
    dataset = await Dataset.open()
    kvs = await KeyValueStore.open()
    rq = await RequestQueue.open()
    calls = Mock()
    calls.push_data = AsyncMock()
    calls.set_value = AsyncMock()
    calls.add_batch_of_requests = AsyncMock(wraps=rq._backend.add_batch_of_requests)
    monkeypatch.setattr(dataset._backend, 'push_data', calls.push_data)
    monkeypatch.setattr(kvs._backend, 'set_value', calls.set_value)
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', calls.add_batch_of_requests)
    transaction = StorageTransaction(defer_request_queue_adds=True)

    with transaction.activate():
        await dataset.push_data({'n': 1})
        await rq.add_request('https://example.com')
        await kvs.set_value('key', 'value')
        transaction.after_commit(calls.after_commit)
        transaction.after_storage_commit(calls.after_storage_commit)

        await transaction.commit()

    assert [call[0] for call in calls.mock_calls] == [
        'set_value',
        'add_batch_of_requests',
        'push_data',
        'after_commit',
        'after_storage_commit',
    ]


async def test_failed_commit_writes_pass_through(monkeypatch: pytest.MonkeyPatch) -> None:
    """After a failed commit, the transaction drops its writes, and later writes go straight to the storage."""
    dataset = await Dataset.open()
    kvs = await KeyValueStore.open()
    error = RuntimeError('storage unavailable')
    monkeypatch.setattr(kvs._backend, 'set_value', AsyncMock(side_effect=error))
    transaction = StorageTransaction()

    with transaction.activate():
        await kvs.set_value('key', 'value')
        await dataset.push_data({'n': 1})

        with pytest.raises(RuntimeError) as exc_info:
            await transaction.commit()
        assert exc_info.value is error
        assert transaction.view().dataset_items == {}

        await dataset.push_data({'n': 2})
        assert (await dataset.get_data()).items == [{'n': 2}]


@pytest.mark.parametrize(
    'handler_fails',
    [
        pytest.param(True, id='rolled-back-on-error'),
        pytest.param(False, id='taken-over'),
    ],
)
async def test_late_task_writes_pass_through(*, handler_fails: bool) -> None:
    """A task that outlives its transaction writes straight to the storage once the transaction is closed."""
    dataset = await Dataset.open()
    transaction = StorageTransaction()
    release = asyncio.Event()

    async def push_later() -> None:
        await release.wait()
        await dataset.push_data({'n': 1})

    with suppress(RuntimeError), transaction.activate():
        task = asyncio.create_task(push_later())
        if handler_fails:
            raise RuntimeError('handler failed')

    if not handler_fails:
        StorageTransaction().absorb(transaction)

    release.set()
    await task
    assert (await dataset.get_data()).items == [{'n': 1}]


@pytest.mark.parametrize(
    'operation',
    [
        pytest.param(lambda dataset, _kvs, _rq: dataset.drop(), id='dataset-drop'),
        pytest.param(lambda dataset, _kvs, _rq: dataset.purge(), id='dataset-purge'),
        pytest.param(lambda _dataset, kvs, _rq: kvs.drop(), id='kvs-drop'),
        pytest.param(lambda _dataset, kvs, _rq: kvs.purge(), id='kvs-purge'),
        pytest.param(lambda _dataset, _kvs, rq: rq.drop(), id='rq-drop'),
        pytest.param(lambda _dataset, _kvs, rq: rq.purge(), id='rq-purge'),
        pytest.param(lambda _dataset, _kvs, rq: rq.fetch_next_request(), id='rq-fetch-next-request'),
        pytest.param(
            lambda _dataset, _kvs, rq: rq.mark_request_as_handled(Request.from_url('https://example.com')),
            id='rq-mark-request-as-handled',
        ),
        pytest.param(
            lambda _dataset, _kvs, rq: rq.reclaim_request(Request.from_url('https://example.com')),
            id='rq-reclaim-request',
        ),
    ],
)
async def test_operation_rejected_in_transaction(
    operation: Callable[[Dataset, KeyValueStore, RequestQueue], Awaitable[object]],
) -> None:
    """An operation that can't be rolled back raises inside a transaction and runs inside `direct_storage_access`."""
    dataset = await Dataset.open()
    kvs = await KeyValueStore.open()
    rq = await RequestQueue.open()
    await rq.add_request('https://example.com')

    with StorageTransaction().activate():
        with pytest.raises(RuntimeError, match=r"can't be used inside a storage transaction"):
            await operation(dataset, kvs, rq)

        with direct_storage_access():
            await operation(dataset, kvs, rq)


def test_reject_raises_only_in_transaction() -> None:
    """`reject_in_storage_transaction` raises inside a transaction, but not outside or in `direct_storage_access`."""
    reject_in_storage_transaction('custom()')

    with StorageTransaction().activate():
        with pytest.raises(RuntimeError, match=r"custom\(\) can't be used inside a storage transaction"):
            reject_in_storage_transaction('custom()')

        with direct_storage_access():
            reject_in_storage_transaction('custom()')


async def test_direct_access_writes_right_away() -> None:
    """Writes inside `direct_storage_access`, and in the tasks started there, aren't recorded by the transaction."""
    dataset = await Dataset.open()
    transaction = StorageTransaction()

    with transaction.activate():
        with direct_storage_access():
            await dataset.push_data({'n': 1})
            task = asyncio.create_task(dataset.push_data({'n': 2}))
        await task

        transaction.rollback()

    assert (await dataset.get_data()).items == [{'n': 1}, {'n': 2}]


async def test_deferred_adds_applied_on_commit() -> None:
    """With deferred adds, requests are added only on commit, each once, and a later change of one isn't added."""
    rq = await RequestQueue.open()
    request = Request.from_url('https://example.com/1')
    transaction = StorageTransaction(defer_request_queue_adds=True)

    with transaction.activate():
        first = await rq.add_request(request)
        duplicate = await rq.add_request('https://example.com/1')
        await rq.add_requests(['https://example.com/2', 'https://example.com/3'], batch_size=1)
        await rq.add_request('https://example.com/4', forefront=True)
        request.user_data['changed'] = True

        assert first is not None
        assert not first.was_already_present
        assert duplicate is not None
        assert duplicate.was_already_present
        fetched = await rq.get_request(request.unique_key)
        assert fetched is not None
        fetched.user_data['fetched'] = True
        assert (await rq._backend.get_metadata()).total_request_count == 0

        await transaction.commit()

    assert await rq.get_total_count() == 4
    stored = await rq.get_request(request.unique_key)
    assert stored is not None
    assert 'changed' not in stored.user_data
    assert 'fetched' not in stored.user_data
    next_request = await rq.fetch_next_request()
    assert next_request is not None
    assert next_request.url == 'https://example.com/4'


async def test_deferred_new_adds_counted() -> None:
    """The counts of a queue include the deferred requests new to it."""
    rq = await RequestQueue.open()
    await rq.add_request('https://example.com/stored')

    with StorageTransaction(defer_request_queue_adds=True).activate():
        await rq.add_requests(['https://example.com/stored', 'https://example.com/1'], max_new_requests=2)
        await rq.add_request('https://example.com/stored', forefront=True)
        await rq.add_request('https://example.com/2')

        metadata = await rq.get_metadata()
        assert (metadata.total_request_count, metadata.pending_request_count) == (3, 3)
        assert await rq.get_total_count() == 3
        assert await rq.get_pending_count() == 3


async def test_deferred_readd_moves_to_front() -> None:
    """A deferred forefront add of a request that the transaction holds puts it before the earlier forefront adds."""
    rq = await RequestQueue.open()
    transaction = StorageTransaction(defer_request_queue_adds=True)

    with transaction.activate():
        await rq.add_request('https://example.com/b')
        await rq.add_request('https://example.com/a', forefront=True)
        await rq.add_request('https://example.com/b', forefront=True)

        await transaction.commit()

    first = await rq.fetch_next_request()
    second = await rq.fetch_next_request()
    assert first is not None
    assert second is not None
    assert [first.url, second.url] == ['https://example.com/b', 'https://example.com/a']


@pytest.mark.parametrize(
    ('known', 'looked_up'),
    [
        pytest.param(False, ['https://example.com/stored', 'https://example.com/1'], id='looked-up'),
        pytest.param(True, ['https://example.com/1'], id='known'),
    ],
)
async def test_deferred_limit_skips_stored_requests(
    monkeypatch: pytest.MonkeyPatch, looked_up: list[str], *, known: bool
) -> None:
    """With `max_new_requests`, deferred adds look up only unknown requests, and a stored one doesn't count."""
    rq = await RequestQueue.open()
    await rq.add_request('https://example.com/stored')
    stored = await rq.fetch_next_request()
    assert stored is not None
    await rq.mark_request_as_handled(stored)
    if not known:
        rq = RequestQueue(rq._backend, id=rq.id, name=rq.name)
    get_request = AsyncMock(wraps=rq._backend.get_request)
    monkeypatch.setattr(rq._backend, 'get_request', get_request)
    transaction = StorageTransaction(defer_request_queue_adds=True)

    with transaction.activate():
        result = await rq.add_requests(
            ['https://example.com/stored', 'https://example.com/1', 'https://example.com/2'], max_new_requests=1
        )
        await transaction.commit()

    assert [
        (request.unique_key, request.was_already_present, request.was_already_handled)
        for request in result.processed_requests
    ] == [('https://example.com/stored', True, True), ('https://example.com/1', False, False)]
    assert [request.url for request in result.requests_over_limit] == ['https://example.com/2']
    assert [call.args[0] for call in get_request.await_args_list] == looked_up
    assert await rq.get_total_count() == 2


async def test_deferred_readds_not_counted() -> None:
    """Deferred adds of requests that the queue knows report their state and don't change the counts of the queue."""
    rq = await RequestQueue.open()
    await rq.add_requests(['https://example.com/handled', 'https://example.com/pending'])
    handled = await rq.fetch_next_request()
    assert handled is not None
    await rq.mark_request_as_handled(handled)

    with StorageTransaction(defer_request_queue_adds=True).activate():
        single_result = await rq.add_request('https://example.com/handled')
        batch_result = await rq.add_requests(['https://example.com/pending'])

        assert await rq.get_total_count() == 2
        assert await rq.get_pending_count() == 1

    assert single_result is not None
    assert [
        (request.unique_key, request.was_already_present, request.was_already_handled)
        for request in [single_result, *batch_result.processed_requests]
    ] == [('https://example.com/handled', True, True), ('https://example.com/pending', True, False)]


async def test_deferred_adds_skip_lookup_without_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without `max_new_requests`, deferred adds don't look up the queue."""
    rq = await RequestQueue.open()
    get_request = AsyncMock(wraps=rq._backend.get_request)
    monkeypatch.setattr(rq._backend, 'get_request', get_request)

    with StorageTransaction(defer_request_queue_adds=True).activate():
        await rq.add_requests(['https://example.com/1'])

    get_request.assert_not_awaited()


async def test_deferred_add_closed_in_lookup(monkeypatch: pytest.MonkeyPatch) -> None:
    """A deferred add whose transaction closes during the lookup adds the requests to the queue right away."""
    rq = await RequestQueue.open()
    transaction = StorageTransaction(defer_request_queue_adds=True)

    def close_transaction(_unique_key: str) -> None:
        transaction.rollback()

    monkeypatch.setattr(rq._backend, 'get_request', AsyncMock(side_effect=close_transaction))

    with transaction.activate():
        result = await rq.add_requests(['https://example.com/1', 'https://example.com/2'], max_new_requests=1)

    assert [request.unique_key for request in result.processed_requests] == ['https://example.com/1']
    assert [request.url for request in result.requests_over_limit] == ['https://example.com/2']
    assert await rq.get_total_count() == 1


async def test_deferred_add_closed_keeps_batch_size(monkeypatch: pytest.MonkeyPatch) -> None:
    """A deferred add whose transaction closes during the lookup adds the requests in batches of its `batch_size`."""
    rq = await RequestQueue.open()
    transaction = StorageTransaction(defer_request_queue_adds=True)

    def close_transaction(_unique_key: str) -> None:
        transaction.rollback()

    monkeypatch.setattr(rq._backend, 'get_request', AsyncMock(side_effect=close_transaction))
    add_batch = AsyncMock(wraps=rq._backend.add_batch_of_requests)
    monkeypatch.setattr(rq._backend, 'add_batch_of_requests', add_batch)

    with transaction.activate():
        await rq.add_requests([f'https://example.com/{index}' for index in range(3)], batch_size=1, max_new_requests=3)

    assert add_batch.await_count == 3


async def test_rq_adds_right_away_by_default() -> None:
    """Without deferred adds, a transaction adds requests to the queue right away, and a rollback keeps them."""
    rq = await RequestQueue.open()
    transaction = StorageTransaction()

    with transaction.activate():
        await rq.add_request('https://example.com')
        assert await rq.get_total_count() == 1

        transaction.rollback()

    assert await rq.get_total_count() == 1


async def test_autosaved_value_saved_right_away() -> None:
    """An autosaved value is saved right away inside a transaction, and stays after a rollback."""
    kvs = await KeyValueStore.open()
    transaction = StorageTransaction()

    with transaction.activate():
        state = await kvs.get_auto_saved_value('state', {'count': 0})
        state['count'] = 1
        await kvs.persist_autosaved_values()

        transaction.rollback()

    assert await kvs.get_value('state') == {'count': 1}
