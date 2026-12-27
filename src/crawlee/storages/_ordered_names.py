from __future__ import annotations

import asyncio
from logging import WARNING, getLogger
from typing import TYPE_CHECKING
from weakref import WeakKeyDictionary

from crawlee._utils.log import LoggerOnce
from crawlee.errors import CriticalError

from ._transaction import direct_storage_access

if TYPE_CHECKING:
    from ._key_value_store import KeyValueStore

OWNERS_KEY = 'CRAWLEE_PERSISTENCE_OWNERS'
"""Key of the record that maps each name that follows a creation order to a description of its owner."""

_ID_HINT = 'Give each crawler a unique `id`.'

_logger_once = LoggerOnce(getLogger(__name__))

_claimed_names: set[tuple[str, str]] = set()
"""Names claimed in this process, with the ID of the key-value store that records them. A recorded name that is missing
here was claimed before a restart."""

_locks: WeakKeyDictionary[KeyValueStore, asyncio.Lock] = WeakKeyDictionary()


async def claim_ordered_name(kvs: KeyValueStore, name: str, *, record: str, owner: str, has_twin: bool) -> None:
    """Record the owner of a key-value store record named by creation order, and check that it hasn't changed.

    Crawlers without an `id` name their records by creation order. A restarted script that creates them in a different
    order, e.g. because it skips a crawler that has already finished, would have them load each other's records.

    Args:
        kvs: The key-value store that holds the record.
        name: The key of the record.
        record: What the record holds, for the error message.
        owner: Description of the owner, which stays the same after a restart.
        has_twin: Whether this process has, or had, another object with the same description.

    Raises:
        CriticalError: If the name belongs to another owner, or if the owner has another name from before a restart
            and no twin that could claim it.
    """
    owned_record = f'{record} of {owner}'

    # Serialized, so that claims made at once don't drop each other's entries, and outside any transaction, as a rolled
    # back entry would let another owner take the name after a restart.
    async with _locks.setdefault(kvs, asyncio.Lock()):
        with direct_storage_access():
            owners: dict[str, str] = await kvs.get_value(OWNERS_KEY) or {}
            recorded = owners.get(name)
            lookalikes = [key for key, value in owners.items() if key != name and value == owned_record]
            previous = next((key for key in lookalikes if (kvs.id, key) not in _claimed_names), None)

            conflict = None
            if recorded is not None and recorded != owned_record:
                conflict = f'"{name}" belongs to the {recorded}, not to the {owned_record}'
            elif recorded is None and previous is not None and not has_twin:
                # With a twin, the previous name may belong to the twin, which hasn't claimed it, e.g. because it had
                # nothing left to do after the restart.
                conflict = f'the {owned_record} would use a new "{name}" instead of its own "{previous}"'

            if conflict is not None:
                raise CriticalError(
                    'Crawlee names some records by the creation order of the crawlers, and the order, or the class or '
                    'routes of a crawler without an `id`, changed since they were stored, e.g. after a restart: '
                    f'{conflict}. {_ID_HINT} A crawler with a new `id` starts from scratch. To drop the recorded '
                    f'owners and start over, delete the "{OWNERS_KEY}" record from the key-value store.'
                )

            if lookalikes:
                _logger_once.log(
                    'There is more than one %s, and Crawlee names their records by creation order, so it cannot tell '
                    'them apart if a restart creates them in a different order. %s',
                    owner,
                    _ID_HINT,
                    key=owner,
                    level=WARNING,
                )

            _claimed_names.add((kvs.id, name))

            if recorded is None:
                await kvs.set_value(OWNERS_KEY, {**owners, name: owned_record})
