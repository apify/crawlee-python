from __future__ import annotations

from dataclasses import dataclass

from crawlee._utils.docs import docs_group


@docs_group('Storage data')
@dataclass(kw_only=True)
class DatasetStats:
    """The number of operations a `Dataset` instance issued to its storage backend."""

    read_count: int = 0
    """The number of pages of items read."""

    write_count: int = 0
    """The number of pushes, each of one or more items."""


@docs_group('Storage data')
@dataclass(kw_only=True)
class KeyValueStoreStats:
    """The number of operations a `KeyValueStore` instance issued to its storage backend."""

    read_count: int = 0
    """The number of records read. Records read in one batch count separately."""

    write_count: int = 0
    """The number of records set."""

    delete_count: int = 0
    """The number of records deleted."""

    list_count: int = 0
    """The number of pages of keys listed."""


@docs_group('Storage data')
@dataclass(kw_only=True)
class RequestQueueStats:
    """The number of operations a `RequestQueue` instance issued to its storage backend."""

    write_count: int = 0
    """The number of added batches of requests, and of requests marked as handled or reclaimed."""

    head_item_read_count: int = 0
    """The number of attempts to fetch the next request, including those that found none."""
