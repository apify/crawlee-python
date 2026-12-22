from __future__ import annotations

from typing import TYPE_CHECKING

from crawlee._utils.docs import docs_group

from ._key_value_store import KeyValueStore

if TYPE_CHECKING:
    from collections.abc import MutableMapping

    from crawlee._types import JsonSerializable
    from crawlee.configuration import Configuration
    from crawlee.storage_backends import StorageBackend

GLOBAL_STATE_KEY = 'CRAWLEE_GLOBAL_STATE'


@docs_group('Functions')
async def use_state(
    key: str = GLOBAL_STATE_KEY,
    default_value: MutableMapping[str, JsonSerializable] | None = None,
    *,
    key_value_store_name: str | None = None,
    configuration: Configuration | None = None,
    storage_backend: StorageBackend | None = None,
) -> MutableMapping[str, JsonSerializable]:
    """Return a dictionary that is persisted automatically to a key-value store.

    Every call with the same `key` and key-value store returns the same dictionary, so crawlers and any other code
    in the process can share state through it. The dictionary is saved on every `PERSIST_STATE` event and loaded
    back from the key-value store when it already holds a record under `key`. Values have to be JSON serializable.

    Warning:
        This is an experimental feature. The behavior and interface may change in future versions.

    Args:
        key: Key of the key-value store record that holds the state.
        default_value: Initial value used when the key-value store has no record under `key` yet.
        key_value_store_name: Name of the key-value store that holds the state. The default store is used if
            not provided.
        configuration: Configuration used to open the key-value store. If not provided, the active one is used: the
            crawler's within its methods, the global one elsewhere.
        storage_backend: Storage backend used to open the key-value store. If not provided, the active one is used:
            the crawler's within its methods, the global one elsewhere.

    Returns:
        The persisted state dictionary.

    Raises:
        ValueError: If `key` isn't a valid key-value store key.
    """
    kvs = await KeyValueStore.open(
        name=key_value_store_name,
        configuration=configuration,
        storage_backend=storage_backend,
    )
    return await kvs.get_auto_saved_value(key, default_value)
