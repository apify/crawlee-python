from __future__ import annotations

from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest

from crawlee.storages import (
    Dataset,
    DatasetStats,
    KeyValueStore,
    KeyValueStoreStats,
    RequestQueue,
    RequestQueueStats,
)
from crawlee.storages._transaction import StorageTransaction

if TYPE_CHECKING:
    from crawlee.storage_backends import StorageBackend


async def test_dataset_stats(storage_backend: StorageBackend) -> None:
    """Each push counts as one write and each page read as one read."""
    dataset = await Dataset.open(storage_backend=storage_backend)
    assert dataset.stats == DatasetStats()

    await dataset.push_data({'n': 1})
    await dataset.push_data([{'n': 2}, {'n': 3}])
    await dataset.push_data([])
    assert dataset.stats == DatasetStats(write_count=2)

    await dataset.get_data()
    assert dataset.stats == DatasetStats(read_count=1, write_count=2)

    assert len(await dataset.list_items(chunk_size=2)) == 3
    assert dataset.stats == DatasetStats(read_count=3, write_count=2)

    await dataset.drop()


async def test_key_value_store_stats(storage_backend: StorageBackend) -> None:
    """Reads, writes, deletes and listed pages count separately, and an iteration counts each record it reads."""
    kvs = await KeyValueStore.open(storage_backend=storage_backend)
    assert kvs.stats == KeyValueStoreStats()

    for key in ('a', 'b', 'c', 'd'):
        await kvs.set_value(key, key)
    await kvs.delete_value('c')
    await kvs.set_value('d', None)
    assert kvs.stats == KeyValueStoreStats(write_count=4, delete_count=2)

    await kvs.get_value('a')
    await kvs.get_record('missing')
    assert kvs.stats == KeyValueStoreStats(read_count=2, write_count=4, delete_count=2)

    assert len(await kvs.list_keys()) == 2
    assert kvs.stats == KeyValueStoreStats(read_count=2, write_count=4, delete_count=2, list_count=1)

    assert [value async for value in kvs.iterate_values(chunk_size=1, limit=2)] == ['a', 'b']
    assert kvs.stats.read_count == 4
    assert kvs.stats.list_count > 1

    await kvs.drop()


async def test_key_value_store_stats_with_auto_saved_value() -> None:
    """A write to the record of an auto-saved value counts once."""
    kvs = await KeyValueStore.open()
    await kvs.get_auto_saved_value('state')
    write_count = kvs.stats.write_count

    await kvs.set_value('state', {'n': 1})

    assert kvs.stats.write_count == write_count + 1


async def test_request_queue_stats(storage_backend: StorageBackend) -> None:
    """Each added batch, handled request and reclaimed request counts as one write, and each fetch as a head read."""
    rq = await RequestQueue.open(storage_backend=storage_backend)
    assert rq.stats == RequestQueueStats()

    await rq.add_request('https://example.com/1')
    await rq.add_requests(
        ['https://example.com/2', 'https://example.com/3', 'https://example.com/4'],
        batch_size=2,
        wait_for_all_requests_to_be_added=True,
    )
    assert rq.stats == RequestQueueStats(write_count=3)

    first = await rq.fetch_next_request()
    second = await rq.fetch_next_request()
    assert first is not None
    assert second is not None
    assert rq.stats == RequestQueueStats(write_count=3, head_item_read_count=2)

    await rq.mark_request_as_handled(first)
    await rq.reclaim_request(second)
    assert rq.stats == RequestQueueStats(write_count=5, head_item_read_count=2)

    await rq.drop()


async def test_stats_count_transaction_writes_on_commit() -> None:
    """Writes recorded by a storage transaction count only once they reach the storage backend."""
    dataset = await Dataset.open()
    # The request queue saves its state to the default key-value store.
    kvs = await KeyValueStore.open(alias='stats')
    rq = await RequestQueue.open()
    transaction = StorageTransaction(defer_request_queue_adds=True)

    with transaction.activate():
        await dataset.push_data({'n': 1})
        await dataset.push_data({'n': 2})
        await kvs.set_value('key', 'value')
        await kvs.get_value('key')
        await rq.add_request('https://example.com')
        assert dataset.stats == DatasetStats()
        assert kvs.stats == KeyValueStoreStats()
        assert rq.stats == RequestQueueStats()

        await transaction.commit()

    assert dataset.stats == DatasetStats(write_count=1)
    assert kvs.stats == KeyValueStoreStats(write_count=1)
    assert rq.stats == RequestQueueStats(write_count=1)


async def test_stats_count_failed_operation(monkeypatch: pytest.MonkeyPatch) -> None:
    """An operation counts also when the storage backend fails it."""
    dataset = await Dataset.open()
    monkeypatch.setattr(dataset._backend, 'push_data', AsyncMock(side_effect=RuntimeError('failed')))

    with pytest.raises(RuntimeError, match='failed'):
        await dataset.push_data({'n': 1})

    assert dataset.stats == DatasetStats(write_count=1)


async def test_stats_returns_copy() -> None:
    """A change to the returned stats doesn't change the counters, and later operations don't change the copy."""
    dataset = await Dataset.open()
    stats = dataset.stats
    stats.read_count = 10

    await dataset.push_data({'n': 1})

    assert stats == DatasetStats(read_count=10)
    assert dataset.stats == DatasetStats(write_count=1)
