from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest

from crawlee import service_locator
from crawlee.events import EventManager
from crawlee.events._types import Event, EventPersistStateData
from crawlee.sessions import Session, SessionPool
from crawlee.sessions._models import SessionPoolModel
from crawlee.storages import KeyValueStore

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

MAX_POOL_SIZE = 3
KVS_NAME = 'test-session-pool'
PERSIST_STATE_KEY = 'crawlee_session_pool_state'


@pytest.fixture
async def kvs() -> AsyncGenerator[KeyValueStore, None]:
    kvs = await KeyValueStore.open(name=KVS_NAME)
    yield kvs
    await kvs.drop()


@pytest.fixture
async def event_manager() -> AsyncGenerator[EventManager, None]:
    async with EventManager() as em:
        yield em


@pytest.fixture
async def session_pool() -> AsyncGenerator[SessionPool, None]:
    async with SessionPool(max_pool_size=MAX_POOL_SIZE, persistence_enabled=False) as sp:
        yield sp


async def test_session_pool_init(session_pool: SessionPool) -> None:
    """Ensure that the session pool initializes correctly with predefined parameters."""
    assert session_pool.session_count == MAX_POOL_SIZE
    assert session_pool.usable_session_count == MAX_POOL_SIZE
    assert session_pool.retired_session_count == 0


async def test_add_session(session_pool: SessionPool) -> None:
    """Test adding sessions to the session pool increases session counts appropriately."""
    session_01 = Session(id='test_session_01')
    session_02 = Session(id='test_session_02')
    session_pool.add_session(session=session_01)
    session_pool.add_session(session=session_02)
    assert session_pool.session_count == MAX_POOL_SIZE + 2
    assert session_pool.usable_session_count == MAX_POOL_SIZE + 2
    assert session_pool.retired_session_count == 0


async def test_add_session_duplicate(caplog: pytest.LogCaptureFixture, session_pool: SessionPool) -> None:
    """Verify that adding a duplicate session logs a warning and does not increase count."""
    session_01 = Session(id='test_session_01')
    session_02 = Session(id='test_session_01')

    session_pool.add_session(session=session_01)
    assert session_pool.session_count == MAX_POOL_SIZE + 1

    with caplog.at_level(logging.WARNING):
        session_pool.add_session(session=session_02)

    assert session_pool.session_count == MAX_POOL_SIZE + 1


async def test_get_session(session_pool: SessionPool) -> None:
    """Check retrieval of a session from the pool and verify its properties."""
    session = await session_pool.get_session()
    assert session is not None
    assert session.expires_at >= datetime.now(UTC)
    assert not session.is_blocked
    assert not session.is_expired
    assert not session.is_max_usage_count_reached
    assert session.is_usable


async def test_pool_does_not_reuse_retired_session_after_success() -> None:
    """Neither pool lookup returns a retired session after a successful request."""
    async with SessionPool(max_pool_size=1, persistence_enabled=False) as pool:
        session = await pool.get_session()
        session.retire()
        session.mark_good()

        assert await pool.get_session_by_id(session.id) is None
        replacement = await pool.get_session()
        assert replacement.id != session.id
        assert replacement.is_usable


async def test_get_session_no_usable(caplog: pytest.LogCaptureFixture, session_pool: SessionPool) -> None:
    """Ensure that retrieval of a non-existent or retired session returns None and logs warning."""
    session = await session_pool.get_session_by_id('non_existent')
    assert session is None

    session = Session(id='test_session_not_usable')
    session.retire()
    assert not session.is_usable
    session_pool.add_session(session=session)
    assert session_pool.session_count == MAX_POOL_SIZE + 1

    with caplog.at_level(logging.WARNING):
        session = await session_pool.get_session_by_id('test_session_not_usable')
        assert session is None


async def test_create_session_function() -> None:
    """Validate that a session created via a custom function works and has the expected fields set."""
    user_data = {'created_by': 'test_create_session_function'}
    async with SessionPool(
        max_pool_size=MAX_POOL_SIZE,
        persistence_enabled=False,
        create_session_function=lambda: Session(user_data=user_data),
    ) as sp:
        session = await sp.get_session()
        assert session is not None
        assert session.user_data == user_data


async def test_persists_by_default() -> None:
    """Without `persistence_enabled`, the pool persists its state under its default key."""
    async with SessionPool(max_pool_size=1) as session_pool:
        session = await session_pool.get_session()

    kvs = await KeyValueStore.open()
    record = await kvs.get_value(f'CRAWLEE_SESSION_POOL_STATE_{session_pool._id}')
    assert [persisted['id'] for persisted in record['sessions']] == [session.id]


@pytest.mark.parametrize('kvs_name', [pytest.param(KVS_NAME, id='named-kvs'), pytest.param(None, id='default-kvs')])
async def test_session_pool_persist(event_manager: EventManager, kvs_name: str | None) -> None:
    """Test persistence of session pool state to KVS and validate stored data integrity."""
    service_locator.set_event_manager(event_manager)

    async with SessionPool(
        max_pool_size=MAX_POOL_SIZE,
        persistence_enabled=True,
        persist_state_kvs_name=kvs_name,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        # Emit persist state event and wait for the persistence to complete
        event_manager.emit(event=Event.PERSIST_STATE, event_data=EventPersistStateData(is_migrating=False))
        await event_manager.wait_for_all_listeners_to_complete()

        # Get the persisted state from the key-value store
        kvs = await KeyValueStore.open(name=kvs_name)
        previous_state = await kvs.get_value(key=PERSIST_STATE_KEY)
        assert isinstance(previous_state, dict)
        sp_model = SessionPoolModel(**previous_state)

        # Check if the state is correctly persisted
        assert sp_model.session_count == sp.session_count
        assert sp_model.usable_session_count == sp.usable_session_count
        assert sp_model.retired_session_count == sp.retired_session_count

        # Check if all the sessions are correctly persisted
        for kvs_session in sp_model.sessions.values():
            session = await sp.get_session_by_id(kvs_session.id)
            assert kvs_session == session


async def test_session_pool_persist_and_restore(event_manager: EventManager, kvs: KeyValueStore) -> None:
    """Check session pool's ability to persist its state and then restore it accurately after reset."""
    service_locator.set_event_manager(event_manager)

    async with SessionPool(
        max_pool_size=MAX_POOL_SIZE,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ):
        # Emit persist state event and wait for the persistence to complete
        event_manager.emit(event=Event.PERSIST_STATE, event_data=EventPersistStateData(is_migrating=False))
        await event_manager.wait_for_all_listeners_to_complete()

    async with SessionPool(
        max_pool_size=MAX_POOL_SIZE,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        with pytest.raises(RuntimeError, match=r'Use reset\(\) to reset the state itself'):
            await sp.reset_store()

    # The record can be cleared only once the pool is exited, since its final persist would write it back.
    await sp.reset_store()
    previous_state = await kvs.get_value(key=PERSIST_STATE_KEY)
    assert previous_state is None


async def test_reset_discards_sessions_and_keeps_record(kvs: KeyValueStore) -> None:
    """`reset` discards the sessions in memory and leaves the persisted record alone."""
    session_pool = SessionPool(
        max_pool_size=MAX_POOL_SIZE,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    )
    async with session_pool:
        pass

    session_pool.reset()

    assert session_pool.session_count == 0
    saved_pool = SessionPoolModel.model_validate(await kvs.get_value(PERSIST_STATE_KEY))
    assert len(saved_pool.sessions) == MAX_POOL_SIZE


async def test_default_persist_state_key_uses_id(kvs: KeyValueStore) -> None:
    """Without a `persist_state_key`, each pool persists under a key derived from its `id`."""
    async with SessionPool(id='my-pool', persistence_enabled=True, persist_state_kvs_name=KVS_NAME):
        pass
    async with SessionPool(persistence_enabled=True, persist_state_kvs_name=KVS_NAME) as generated_id_pool:
        pass

    assert await kvs.get_value('CRAWLEE_SESSION_POOL_STATE_my-pool') is not None
    assert await kvs.get_value(f'CRAWLEE_SESSION_POOL_STATE_{generated_id_pool._id}') is not None


def test_id_defaults_to_counter() -> None:
    """Pools without an ID take the next counter value, and pools with an explicit ID don't advance it."""
    assert SessionPool()._id == '0'
    assert SessionPool(id='custom')._id == 'custom'
    assert SessionPool()._id == '1'


async def test_reentering_keeps_sessions() -> None:
    """Entering the pool again keeps the sessions of the previous entry."""
    session_pool = SessionPool(max_pool_size=MAX_POOL_SIZE)

    async with session_pool:
        session_ids = set(session_pool.get_state(as_dict=False).sessions)

    async with session_pool:
        assert set(session_pool.get_state(as_dict=False).sessions) == session_ids


async def test_retired_session_is_not_restored(event_manager: EventManager, kvs: KeyValueStore) -> None:
    """A saved retired session is excluded when the pool is reopened."""
    service_locator.set_event_manager(event_manager)

    async with SessionPool(
        max_pool_size=1,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as pool:
        session = await pool.get_session()
        session.retire()
        session.mark_good()
        event_manager.emit(event=Event.PERSIST_STATE, event_data=EventPersistStateData(is_migrating=False))
        await event_manager.wait_for_all_listeners_to_complete()

        saved_state = await kvs.get_value(PERSIST_STATE_KEY)
        assert isinstance(saved_state, dict)
        saved_pool = SessionPoolModel.model_validate(saved_state)
        assert saved_pool.sessions[session.id].retired
        assert not saved_pool.sessions[session.id].is_usable

    async with SessionPool(
        max_pool_size=1,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as restored_pool:
        assert await restored_pool.get_session_by_id(session.id) is None
        replacement = await restored_pool.get_session()
        assert replacement.id != session.id
        assert replacement.is_usable


async def test_methods_raise_error_when_not_active() -> None:
    session = Session()
    session_pool = SessionPool()

    assert session_pool.active is False

    with pytest.raises(RuntimeError, match=r'SessionPool is not active.'):
        session_pool.get_state(as_dict=True)

    with pytest.raises(RuntimeError, match=r'SessionPool is not active.'):
        session_pool.add_session(session)

    with pytest.raises(RuntimeError, match=r'SessionPool is not active.'):
        await session_pool.get_session()

    with pytest.raises(RuntimeError, match=r'SessionPool is not active.'):
        await session_pool.get_session_by_id(session.id)

    await session_pool.reset_store()

    with pytest.raises(RuntimeError, match=r'SessionPool is already active.'):
        async with session_pool, session_pool:
            pass

    async with session_pool:
        assert session_pool.active is True


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(RuntimeError('fill failed'), id='failed'),
        pytest.param(asyncio.CancelledError(), id='cancelled'),
    ],
)
async def test_failed_enter_frees_pool(monkeypatch: pytest.MonkeyPatch, error: BaseException) -> None:
    """A pool whose entry fails or is cancelled tears its state down, stays inactive and can be entered again."""
    session_pool = SessionPool(max_pool_size=MAX_POOL_SIZE, persistence_enabled=False)
    teardown = AsyncMock(wraps=session_pool._state.teardown)
    monkeypatch.setattr(session_pool._state, 'teardown', teardown)
    monkeypatch.setattr(session_pool, '_fill_sessions_to_max', AsyncMock(side_effect=error))

    with pytest.raises(type(error)):
        async with session_pool:
            pass

    assert not session_pool.active
    teardown.assert_awaited_once()
    monkeypatch.undo()

    async with session_pool:
        assert session_pool.active


async def test_failed_exit_frees_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    """A pool whose exit fails is no longer active, so it can be entered again."""
    session_pool = SessionPool(max_pool_size=MAX_POOL_SIZE, persistence_enabled=False)

    with pytest.raises(RuntimeError, match='teardown failed'):
        async with session_pool:
            monkeypatch.setattr(session_pool._state, 'teardown', AsyncMock(side_effect=RuntimeError('teardown failed')))

    assert not session_pool.active
    monkeypatch.undo()

    async with session_pool:
        assert session_pool.active


async def test_enter_during_exit_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """A pool can't be entered again until its exit has torn the state down."""
    session_pool = SessionPool(max_pool_size=MAX_POOL_SIZE, persistence_enabled=False)
    teardown_started = asyncio.Event()
    release_teardown = asyncio.Event()

    async def wait_for_release() -> None:
        teardown_started.set()
        await release_teardown.wait()

    await session_pool.__aenter__()
    monkeypatch.setattr(session_pool._state, 'teardown', AsyncMock(side_effect=wait_for_release))
    exit_task = asyncio.create_task(session_pool.__aexit__(None, None, None))
    await teardown_started.wait()

    with pytest.raises(RuntimeError, match='already active'):
        await session_pool.__aenter__()

    release_teardown.set()
    await exit_task
