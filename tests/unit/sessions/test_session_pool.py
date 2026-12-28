from __future__ import annotations

import asyncio
import json
import logging
from contextlib import nullcontext
from datetime import UTC, datetime
from functools import partial
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, Mock

import pytest

from crawlee import service_locator
from crawlee._utils.urls import REDACTED_PROXY_PASSWORD
from crawlee.events import EventManager
from crawlee.events._types import Event, EventPersistStateData
from crawlee.proxy_configuration import IProxyConfiguration, ProxyConfiguration, ProxyInfo
from crawlee.sessions import Session, SessionOptions, SessionPool
from crawlee.sessions._models import SessionPoolModel
from crawlee.storages import KeyValueStore

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable

    from crawlee.sessions import SessionReuseStrategy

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
    """Ensure that the session pool starts without sessions."""
    assert session_pool.session_count == 0
    assert session_pool.usable_session_count == 0
    assert session_pool.retired_session_count == 0


async def test_get_session_creates_up_to_max_pool_size(session_pool: SessionPool) -> None:
    """Test that `get_session` creates a new session until the pool is full and then reuses them."""
    new_sessions = list[Session]()
    for expected_count in range(1, MAX_POOL_SIZE + 1):
        new_sessions.append(await session_pool.get_session())
        assert session_pool.session_count == expected_count

    reused_session = await session_pool.get_session()

    assert len({session.id for session in new_sessions}) == MAX_POOL_SIZE
    assert reused_session in new_sessions
    assert session_pool.session_count == MAX_POOL_SIZE


async def test_add_session(session_pool: SessionPool) -> None:
    """Test adding sessions to the session pool increases session counts appropriately."""
    session_01 = Session(id='test_session_01')
    session_02 = Session(id='test_session_02')
    await session_pool.add_session(session=session_01)
    await session_pool.add_session(session=session_02)
    assert session_pool.session_count == 2
    assert session_pool.usable_session_count == 2
    assert session_pool.retired_session_count == 0


async def test_add_session_options_build_session() -> None:
    """Test that `add_session` builds a session from options with the settings, factory and proxy configuration."""
    create_session_function = Mock(side_effect=lambda options: Session(**options))
    passed_proxy_info = ProxyInfo(
        url=f'http://user:{REDACTED_PROXY_PASSWORD}@proxy.com:8000',
        scheme='http',
        hostname='proxy.com',
        port=8000,
        username='user',
        password=REDACTED_PROXY_PASSWORD,
    )
    proxy_info = ProxyInfo(
        url='http://user:s3cret@proxy.com:8000',
        scheme='http',
        hostname='proxy.com',
        port=8000,
        username='user',
        password='s3cret',
    )
    proxy_configuration = Mock(spec=IProxyConfiguration)
    proxy_configuration.new_proxy_info = AsyncMock(return_value=proxy_info)

    async with SessionPool(
        create_session_settings={'max_usage_count': 5},
        create_session_function=create_session_function,
        proxy_configuration=proxy_configuration,
        persistence_enabled=False,
    ) as sp:
        session = await sp.add_session({'id': 'named', 'proxy_info': passed_proxy_info})
        assert await sp.get_session('named') is session

    proxy_configuration.new_proxy_info.assert_awaited_once_with(passed_proxy_info)
    create_session_function.assert_called_once_with({'max_usage_count': 5, 'id': 'named', 'proxy_info': proxy_info})


async def test_add_session_keeps_passed_session() -> None:
    """Test that `add_session` adds a passed `Session` as it is, without the factory or a proxy."""
    create_session_function = Mock(side_effect=lambda options: Session(**options))
    proxy_configuration = Mock(spec=IProxyConfiguration)
    passed_session = Session(id='named')

    async with SessionPool(
        create_session_function=create_session_function,
        proxy_configuration=proxy_configuration,
        persistence_enabled=False,
    ) as sp:
        session = await sp.add_session(passed_session)
        assert await sp.get_session('named') is passed_session

    assert session is passed_session
    proxy_configuration.new_proxy_info.assert_not_called()
    create_session_function.assert_not_called()


@pytest.mark.parametrize(
    ('create_session', 'make_duplicate', 'factory_calls'),
    [
        pytest.param(lambda options: Session(**options), lambda _: Session(id='named'), 0, id='session'),
        pytest.param(lambda options: Session(**options), lambda _: SessionOptions(id='named'), 0, id='options'),
        pytest.param(lambda _: Session(id='named'), lambda _: None, 1, id='factory-id'),
        pytest.param(lambda options: Session(**options), lambda session: session, 0, id='same-session'),
    ],
)
async def test_add_session_with_usable_id_raises(
    create_session: Callable[[SessionOptions], Session],
    make_duplicate: Callable[[Session], Session | SessionOptions | None],
    factory_calls: int,
) -> None:
    """Test that `add_session` with the ID of a usable session raises, keeps it, and calls no factory for a known ID."""
    create_session_function = Mock(side_effect=create_session)

    async with SessionPool(create_session_function=create_session_function, persistence_enabled=False) as sp:
        session = await sp.add_session(Session(id='named'))

        with pytest.raises(ValueError, match='already holds a usable session with ID named'):
            await sp.add_session(make_duplicate(session))

        assert await sp.get_session('named') is session

    assert create_session_function.call_count == factory_calls


@pytest.mark.parametrize(
    ('settings', 'options'),
    [
        pytest.param(None, SessionOptions(id='named'), id='options-id'),
        pytest.param(SessionOptions(id='named'), None, id='settings-id'),
    ],
)
async def test_add_session_ignored_id_raises(settings: SessionOptions | None, options: SessionOptions | None) -> None:
    """Test that `add_session` raises when the factory ignores the requested ID, and doesn't add the session."""
    async with SessionPool(
        max_pool_size=1,
        create_session_settings=settings,
        create_session_function=lambda _: Session(),
        persistence_enabled=False,
    ) as sp:
        with pytest.raises(ValueError, match='instead of the requested ID named'):
            await sp.add_session(options)

        assert sp.session_count == 0


async def test_add_session_replaces_unusable(session_pool: SessionPool) -> None:
    """Test that `add_session` replaces an unusable session with the same ID without counting it toward a full pool."""
    other_retired_session = await session_pool.add_session({'id': 'other'})
    other_retired_session.retire()
    await session_pool.add_session({'id': 'kept'})
    retired_session = await session_pool.add_session({'id': 'named'})
    retired_session.retire()

    session = await session_pool.add_session({'id': 'named'})

    assert await session_pool.get_session('named') is session
    assert session_pool.retired_session_count == 1


async def test_add_session_beyond_max_pool_size() -> None:
    """Test that `add_session` removes retired sessions only from a full pool and adds beyond `max_pool_size`."""
    async with SessionPool(max_pool_size=2, persistence_enabled=False) as sp:
        retired_session = await sp.get_session()
        retired_session.retire()

        await sp.add_session()
        assert sp.retired_session_count == 1

        await sp.add_session()
        assert sp.retired_session_count == 0

        await sp.add_session()
        assert sp.session_count == 3


async def test_add_session_survives_reset() -> None:
    """Test that a session added by `add_session` stays in the pool when `reset` is called during its creation."""
    creation_started = asyncio.Event()
    release_creation = asyncio.Event()

    async def create_session(options: SessionOptions) -> Session:
        creation_started.set()
        await release_creation.wait()
        return Session(**options)

    async with SessionPool(create_session_function=create_session, persistence_enabled=False) as sp:
        add_task = asyncio.create_task(sp.add_session({'id': 'named'}))
        await creation_started.wait()
        sp.reset()
        release_creation.set()
        session = await add_task

        assert await sp.get_session('named') is session


@pytest.mark.parametrize(
    'method', [pytest.param('get_session', id='get-session'), pytest.param('add_session', id='add-session')]
)
async def test_exit_during_build_raises(method: str) -> None:
    """Test that `get_session` and `add_session` raise when the pool is exited during a build, and add no session."""
    creation_started = asyncio.Event()
    release_creation = asyncio.Event()

    async def create_session(options: SessionOptions) -> Session:
        creation_started.set()
        await release_creation.wait()
        return Session(**options)

    session_pool = SessionPool(create_session_function=create_session, persistence_enabled=False)
    await session_pool.__aenter__()
    build_task = asyncio.create_task(getattr(session_pool, method)())
    await creation_started.wait()
    await session_pool.__aexit__(None, None, None)
    release_creation.set()

    with pytest.raises(RuntimeError, match='SessionPool is not active'):
        await build_task

    assert session_pool.session_count == 0


async def test_settings_id_needs_pool_size_one() -> None:
    """Test that a settings `id` needs `max_pool_size=1`, and that `add_session` rejects it before the factory."""
    with pytest.raises(ValueError, match='An `id` in `create_session_settings`'):
        SessionPool(max_pool_size=2, create_session_settings={'id': 'login'})

    create_session_function = Mock(side_effect=lambda options: Session(**options))
    async with SessionPool(
        max_pool_size=1,
        create_session_settings={'id': 'login'},
        create_session_function=create_session_function,
        persistence_enabled=False,
    ) as sp:
        assert (await sp.get_session()).id == 'login'

        with pytest.raises(ValueError, match='already holds a usable session with ID login'):
            await sp.add_session()

    create_session_function.assert_called_once()


async def test_get_session_reuses_after_sweep(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a pool still full after removing its retired sessions returns a usable one instead of creating one."""
    retired_first = Mock(side_effect=lambda sessions: min(sessions, key=lambda session: session.is_usable))
    monkeypatch.setattr('crawlee.sessions._session_pool.random', Mock(choice=retired_first))

    async with SessionPool(max_pool_size=1, create_session_settings={'id': 'login'}) as session_pool:
        login_session = await session_pool.get_session()
        extra_session = await session_pool.add_session(Session())
        extra_session.retire()

        assert await session_pool.get_session() is login_session
        assert session_pool.session_count == 1


def test_unknown_reuse_strategy_raises() -> None:
    """Test that the pool rejects an unknown `session_reuse_strategy`."""
    with pytest.raises(ValueError, match='session_reuse_strategy'):
        SessionPool(session_reuse_strategy='round_robin')  # ty: ignore[invalid-argument-type]


async def test_round_robin_cycles_in_order() -> None:
    """Test that a round-robin pool fills up, then cycles through its sessions in order, from the first after reset."""
    async with SessionPool(
        max_pool_size=MAX_POOL_SIZE, session_reuse_strategy='round-robin', persistence_enabled=False
    ) as session_pool:
        session_ids = [(await session_pool.get_session()).id for _ in range(MAX_POOL_SIZE)]
        # The extra pick leaves the index off the first session, which the check after `reset` relies on.
        picked_ids = [(await session_pool.get_session()).id for _ in range(2 * MAX_POOL_SIZE + 1)]

        assert len(set(session_ids)) == MAX_POOL_SIZE
        assert picked_ids == [*session_ids, *session_ids, session_ids[0]]

        session_pool.reset()
        new_session_ids = [(await session_pool.get_session()).id for _ in range(MAX_POOL_SIZE)]

        assert (await session_pool.get_session()).id == new_session_ids[0]


async def test_round_robin_replaces_retired_session() -> None:
    """Test that a full round-robin pool replaces a retired session with a new one and stays at `max_pool_size`."""
    async with SessionPool(
        max_pool_size=MAX_POOL_SIZE, session_reuse_strategy='round-robin', persistence_enabled=False
    ) as session_pool:
        retired_session = await session_pool.get_session()
        for _ in range(MAX_POOL_SIZE - 1):
            await session_pool.get_session()
        retired_session.retire()

        await session_pool.get_session()

        assert retired_session.id not in session_pool.get_state(as_dict=False).sessions
        assert session_pool.session_count == MAX_POOL_SIZE


async def test_use_until_failure_keeps_session() -> None:
    """Test that a use-until-failure pool returns its first usable session and creates one only when none is usable."""
    async with SessionPool(
        max_pool_size=2, session_reuse_strategy='use-until-failure', persistence_enabled=False
    ) as session_pool:
        first_session = await session_pool.get_session()
        assert await session_pool.get_session() is first_session

        second_session = await session_pool.add_session()
        assert await session_pool.get_session() is first_session

        first_session.retire()
        assert await session_pool.get_session() is second_session

        second_session.retire()
        new_session = await session_pool.get_session()

        assert new_session.id not in {first_session.id, second_session.id}
        assert session_pool.session_count == 1


async def test_get_session_keeps_retired_until_full(session_pool: SessionPool) -> None:
    """Test that `get_session` creates a new session without removing the retired ones while the pool has room."""
    retired_session = await session_pool.get_session()
    retired_session.retire()

    await session_pool.get_session()

    assert session_pool.retired_session_count == 1
    assert session_pool.session_count == 2


@pytest.mark.parametrize(
    'strategy',
    [
        pytest.param('random', id='random'),
        pytest.param('round-robin', id='round-robin'),
        pytest.param('use-until-failure', id='use-until-failure'),
    ],
)
async def test_get_session_zero_size_pool_raises(strategy: SessionReuseStrategy) -> None:
    """Test that `get_session` raises `ValueError` on an empty pool with `max_pool_size=0` under every strategy."""
    async with SessionPool(max_pool_size=0, session_reuse_strategy=strategy, persistence_enabled=False) as sp:
        with pytest.raises(ValueError, match='No sessions available in the pool'):
            await sp.get_session()


@pytest.mark.parametrize(
    'shared',
    [pytest.param(False, id='new-session'), pytest.param(True, id='shared-session')],
)
async def test_get_session_factory_id_raises(*, shared: bool) -> None:
    """Test that `get_session` raises when the factory returns a session with the ID of a usable one, and keeps it."""
    shared_session = Session(id='login')

    def create_session(_: SessionOptions) -> Session:
        return shared_session if shared else Session(id='login')

    async with SessionPool(max_pool_size=2, create_session_function=create_session, persistence_enabled=False) as sp:
        session = await sp.get_session()

        with pytest.raises(ValueError, match='returned a session with the ID login'):
            await sp.get_session()

        assert await sp.get_session('login') is session


@pytest.mark.parametrize(
    ('method', 'args', 'match'),
    [
        pytest.param('get_session', (), 'which is no longer usable', id='get-session'),
        pytest.param('add_session', (), 'which is no longer usable', id='add-session'),
        pytest.param('add_session', (Session(retired=True),), 'passed to `add_session` is no longer', id='passed'),
    ],
)
async def test_retired_session_raises(method: str, args: tuple[Session, ...], match: str) -> None:
    """Test that a retired session from the factory or passed to `add_session` raises, and isn't added."""
    async with SessionPool(create_session_function=lambda _: Session(retired=True), persistence_enabled=False) as sp:
        with pytest.raises(ValueError, match=match):
            await getattr(sp, method)(*args)

        assert sp.session_count == 0


async def test_restore_factory_id_raises() -> None:
    """Test that the entry of the pool raises when the factory gives two restored sessions one ID."""
    async with SessionPool(
        max_pool_size=2,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        await sp.get_session()
        await sp.get_session()

    session_pool = SessionPool(
        max_pool_size=2,
        create_session_function=lambda _: Session(id='same'),
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    )
    with pytest.raises(ValueError, match='gave two restored sessions the ID same'):
        async with session_pool:
            pass


async def test_restore_drops_retired_factory_session(caplog: pytest.LogCaptureFixture) -> None:
    """Test that the entry of the pool drops a restored session that the factory recreates retired, with a warning."""
    async with SessionPool(
        max_pool_size=1,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        await sp.get_session()

    def create_retired_session(options: SessionOptions) -> Session:
        options['retired'] = True
        return Session(**options)

    with caplog.at_level(logging.WARNING):
        async with SessionPool(
            max_pool_size=1,
            create_session_function=create_retired_session,
            persistence_enabled=True,
            persist_state_kvs_name=KVS_NAME,
            persist_state_key=PERSIST_STATE_KEY,
        ) as sp:
            assert sp.session_count == 0

    assert 'Dropped 1 restored session(s) that `create_session_function` recreated as no longer usable' in caplog.text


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

        assert await pool.get_session(session.id) is None
        replacement = await pool.get_session()
        assert replacement.id != session.id
        assert replacement.is_usable


async def test_get_session_no_usable(caplog: pytest.LogCaptureFixture, session_pool: SessionPool) -> None:
    """Ensure that retrieval of a non-existent or retired session returns None and logs a DEBUG message."""
    session = Session(id='test_session_not_usable')
    await session_pool.add_session(session=session)
    session.retire()
    assert not session.is_usable
    assert session_pool.session_count == 1

    with caplog.at_level(logging.DEBUG):
        assert await session_pool.get_session('non_existent') is None
        assert await session_pool.get_session('test_session_not_usable') is None

    levels = {record.getMessage(): record.levelno for record in caplog.records}
    assert levels['Session with ID non_existent not found.'] == logging.DEBUG
    assert levels['Session with ID test_session_not_usable is not usable.'] == logging.DEBUG


@pytest.mark.parametrize(
    'mock_type',
    [pytest.param(Mock, id='sync-function'), pytest.param(AsyncMock, id='async-function')],
)
async def test_create_session_function(mock_type: type[Mock]) -> None:
    """Test that a sync or async factory gets `create_session_settings` as its options and creates the session."""
    user_data = {'created_by': 'factory'}
    create_session_function = mock_type(side_effect=lambda options: Session(**options, user_data=user_data))

    async with SessionPool(
        max_pool_size=1,
        create_session_settings={'max_usage_count': 5},
        create_session_function=create_session_function,
    ) as sp:
        session = await sp.get_session()

    create_session_function.assert_called_once_with({'max_usage_count': 5})
    assert session.user_data == user_data


async def test_proxy_configuration_sets_session_proxy() -> None:
    """Test that the pool passes a proxy from its `proxy_configuration` to the factory of every new session."""
    create_session_function = Mock(side_effect=lambda options: Session(**options))
    proxy_urls: list[str | None] = ['http://proxy-1.com:8000', 'http://proxy-2.com:8000']

    async with SessionPool(
        max_pool_size=2,
        create_session_function=create_session_function,
        proxy_configuration=ProxyConfiguration(proxy_urls=proxy_urls),
    ) as sp:
        await sp.get_session()
        await sp.get_session()

    factory_proxy_infos = [call.args[0]['proxy_info'] for call in create_session_function.call_args_list]
    assert [proxy_info.url for proxy_info in factory_proxy_infos] == proxy_urls


async def test_falsy_proxy_configuration_sets_proxy() -> None:
    """Test that the pool takes proxies from a proxy configuration that is falsy, such as an empty sized one."""
    proxy_info = ProxyInfo(url='http://proxy.com:8000', scheme='http', hostname='proxy.com', port=8000)
    proxy_configuration = Mock(new_proxy_info=AsyncMock(return_value=proxy_info), __bool__=Mock(return_value=False))

    async with SessionPool(proxy_configuration=proxy_configuration, persistence_enabled=False) as sp:
        session = await sp.get_session()

    assert session.proxy_info == proxy_info


async def test_restored_session_is_recreated_by_factory() -> None:
    """Test that a restored session goes through the factory with its state and the refreshed persisted proxy."""
    persisted_proxy_info = ProxyInfo(
        url='http://old-proxy.com:8000', scheme='http', hostname='old-proxy.com', port=8000
    )
    refreshed_proxy_info = ProxyInfo(
        url='http://new-proxy.com:8000', scheme='http', hostname='new-proxy.com', port=8000
    )

    async with SessionPool(
        max_pool_size=1,
        create_session_function=lambda _: Session(
            id='restored', cookies={'token': 'abc'}, proxy_info=persisted_proxy_info
        ),
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        await sp.get_session()

    proxy_configuration = Mock(spec=IProxyConfiguration)
    proxy_configuration.new_proxy_info = AsyncMock(return_value=refreshed_proxy_info)
    create_session_function = Mock(side_effect=lambda options: Session(**options))

    async with SessionPool(
        max_pool_size=1,
        create_session_function=create_session_function,
        proxy_configuration=proxy_configuration,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        session = await sp.get_session('restored')

    proxy_configuration.new_proxy_info.assert_awaited_once_with(persisted_proxy_info)
    create_session_function.assert_called_once()
    assert session is not None
    assert session.proxy_info == refreshed_proxy_info
    assert session.cookies.get_cookies_as_dicts()[0]['value'] == 'abc'


async def test_restored_state_overrides_settings() -> None:
    """Test that the state of a restored session takes precedence over `create_session_settings`."""
    async with SessionPool(
        max_pool_size=1,
        create_session_settings={'cookies': {'token': 'restored'}},
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        session = await sp.get_session()

    async with SessionPool(
        max_pool_size=1,
        create_session_settings={'cookies': {'token': 'default'}},
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        restored_session = await sp.get_session(session.id)

    assert restored_session is not None
    assert restored_session.cookies.get_cookies_as_dicts()[0]['value'] == 'restored'


@pytest.mark.parametrize(
    ('persisted_proxy_info', 'restore_kwargs', 'restored_proxy_info'),
    [
        pytest.param(
            ProxyInfo(url='http://proxy.com:8000', scheme='http', hostname='proxy.com', port=8000),
            {},
            ProxyInfo(url='http://proxy.com:8000', scheme='http', hostname='proxy.com', port=8000),
            id='proxy-without-a-password-is-kept',
        ),
        pytest.param(
            ProxyInfo(
                url='http://user:s3cret@proxy.com:8000',
                scheme='http',
                hostname='proxy.com',
                port=8000,
                username='user',
                password='s3cret',
            ),
            {},
            None,
            id='proxy-with-a-password-is-dropped',
        ),
        pytest.param(
            None,
            {'proxy_configuration': ProxyConfiguration(proxy_urls=['http://proxy.com:8000'])},
            ProxyInfo(url='http://proxy.com:8000', scheme='http', hostname='proxy.com', port=8000),
            id='session-without-a-proxy-gets-one-from-proxy-configuration',
        ),
        pytest.param(
            None,
            {
                'create_session_settings': {
                    'proxy_info': ProxyInfo(url='http://proxy.com:8000', scheme='http', hostname='proxy.com', port=8000)
                }
            },
            ProxyInfo(url='http://proxy.com:8000', scheme='http', hostname='proxy.com', port=8000),
            id='session-without-a-proxy-gets-one-from-create-session-settings',
        ),
    ],
)
async def test_restored_session_proxy(
    persisted_proxy_info: ProxyInfo | None,
    restore_kwargs: dict[str, Any],
    restored_proxy_info: ProxyInfo | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test which proxy a restored session gets, and that a lost proxy password drops it with a warning."""
    pool_kwargs: dict[str, Any] = {
        'max_pool_size': 1,
        'persistence_enabled': True,
        'persist_state_kvs_name': KVS_NAME,
        'persist_state_key': PERSIST_STATE_KEY,
    }

    async with SessionPool(**pool_kwargs, create_session_settings={'proxy_info': persisted_proxy_info}) as sp:
        session = await sp.get_session()

    with caplog.at_level(logging.WARNING):
        async with SessionPool(**pool_kwargs, **restore_kwargs) as sp:
            restored_session = await sp.get_session(session.id)

    is_dropped = restored_proxy_info is None
    assert (restored_session is None) is is_dropped
    assert restored_session is None or restored_session.proxy_info == restored_proxy_info
    assert ('Dropped 1 restored session(s)' in caplog.text) is is_dropped


async def test_proxy_password_restored_from_proxy_urls(kvs: KeyValueStore) -> None:
    """Test that the persisted state has no proxy password, and restored sessions get it from `proxy_urls`."""
    proxy_urls: list[str | None] = ['http://user-1:s3cret-1@proxy.com:8000', 'http://user-2:s3cret-2@proxy.com:8000']

    async with SessionPool(
        max_pool_size=2,
        proxy_configuration=ProxyConfiguration(proxy_urls=proxy_urls),
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        sessions = [await sp.get_session(), await sp.get_session()]

    saved_state = await kvs.get_value(PERSIST_STATE_KEY)
    assert 's3cret' not in json.dumps(saved_state)

    # The reversed order tells a lookup of the matching URL apart from the next URL of the rotation.
    async with SessionPool(
        max_pool_size=2,
        proxy_configuration=ProxyConfiguration(proxy_urls=list(reversed(proxy_urls))),
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        restored_sessions = [await sp.get_session(session.id) for session in sessions]

    assert [session.proxy_info for session in restored_sessions if session] == [
        session.proxy_info for session in sessions
    ]


def test_rejects_settings_proxy_with_configuration() -> None:
    """Test that the pool rejects a `proxy_info` in `create_session_settings` together with `proxy_configuration`."""
    proxy_info = ProxyInfo(url='http://proxy.com:8000', scheme='http', hostname='proxy.com', port=8000)

    with pytest.raises(ValueError, match='proxy_configuration'):
        SessionPool(
            create_session_settings={'proxy_info': proxy_info},
            proxy_configuration=ProxyConfiguration(proxy_urls=['http://proxy.com:8000']),
        )


async def test_restore_is_retried_after_failed_entry() -> None:
    """Test that the restored sessions go through the factory again when the factory failed on the previous entry."""
    async with SessionPool(
        max_pool_size=1,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        session = await sp.get_session()

    create_session_function = Mock(side_effect=RuntimeError('factory failed'))
    session_pool = SessionPool(
        max_pool_size=1,
        create_session_function=create_session_function,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    )

    with pytest.raises(RuntimeError, match='factory failed'):
        async with session_pool:
            pass

    create_session_function.side_effect = lambda options: Session(**options)
    async with session_pool:
        restored_session = await session_pool.get_session()

    assert create_session_function.call_count == 2
    assert restored_session.id == session.id


async def test_concurrent_get_session_no_overfill() -> None:
    """Test that concurrent `get_session` calls with an async factory keep the pool within its size."""

    async def create_session(options: SessionOptions) -> Session:
        await asyncio.sleep(0)
        return Session(**options)

    async with SessionPool(max_pool_size=1, create_session_function=create_session) as sp:
        session = await sp.get_session()
        session.retire()

        sessions = await asyncio.gather(sp.get_session(), sp.get_session())

        assert sp.session_count == 1
        assert sessions[0] is sessions[1]


async def test_lookup_by_id_skips_creation_wait() -> None:
    """Test that `get_session` with an ID returns a session while another call waits for a slow factory."""
    creation_started = asyncio.Event()
    release_creation = asyncio.Event()

    async def create_session(options: SessionOptions) -> Session:
        creation_started.set()
        await release_creation.wait()
        return Session(**options)

    async with SessionPool(max_pool_size=2, create_session_function=create_session) as sp:
        existing_session = Session(id='existing')
        await sp.add_session(existing_session)

        create_task = asyncio.create_task(sp.get_session())
        await creation_started.wait()

        try:
            async with asyncio.timeout(5):
                found_session = await sp.get_session(existing_session.id)
        finally:
            release_creation.set()
            await create_task

    assert found_session is existing_session


async def test_entry_cancelled_while_waiting_for_lock_deactivates_pool() -> None:
    """Test that an entry cancelled while it waits for the lock held by `get_session` leaves the pool inactive."""
    creation_started = asyncio.Event()
    release_creation = asyncio.Event()

    async def create_session(options: SessionOptions) -> Session:
        creation_started.set()
        await release_creation.wait()
        return Session(**options)

    session_pool = SessionPool(max_pool_size=1, create_session_function=create_session)
    async with session_pool:
        create_task = asyncio.create_task(session_pool.get_session())
        await creation_started.wait()

    enter_task = asyncio.create_task(session_pool.__aenter__())
    await asyncio.sleep(0)
    enter_task.cancel()

    try:
        with pytest.raises(asyncio.CancelledError):
            await enter_task
        assert not session_pool.active
    finally:
        release_creation.set()
        with pytest.raises(RuntimeError, match='SessionPool is not active'):
            await create_task

    async with session_pool:
        assert session_pool.active


@pytest.mark.parametrize(
    'by_id',
    [pytest.param(False, id='get-session'), pytest.param(True, id='by-id')],
)
async def test_get_session_waits_for_restore(*, by_id: bool) -> None:
    """Test that a session lookup during the entry of the pool gets the session recreated by the factory."""
    async with SessionPool(
        max_pool_size=1,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        persisted_session = await sp.get_session()

    kvs_requested = asyncio.Event()
    release_kvs = asyncio.Event()

    async def open_kvs() -> KeyValueStore:
        kvs_requested.set()
        await release_kvs.wait()
        return await KeyValueStore.open(name=KVS_NAME)

    def create_session(options: SessionOptions) -> Session:
        options['user_data'] = {'recreated': True}
        return Session(**options)

    session_pool = SessionPool(
        max_pool_size=1,
        create_session_function=create_session,
        persistence_enabled=True,
        persist_state_key=PERSIST_STATE_KEY,
        persist_state_kvs_factory=open_kvs,
    )
    enter_task = asyncio.create_task(session_pool.__aenter__())
    await kvs_requested.wait()
    lookup = session_pool.get_session(persisted_session.id) if by_id else session_pool.get_session()
    lookup_task = asyncio.create_task(lookup)
    await asyncio.sleep(0)
    release_kvs.set()
    await enter_task

    try:
        session = await lookup_task
    finally:
        await session_pool.__aexit__(None, None, None)

    assert session is not None
    assert session.user_data == {'recreated': True}


async def test_add_session_waits_for_restore() -> None:
    """Test that `add_session` during the entry of the pool sees the restored session with the same ID."""
    async with SessionPool(
        max_pool_size=1,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        persisted_session = await sp.get_session()

    kvs_requested = asyncio.Event()
    release_kvs = asyncio.Event()

    async def open_kvs() -> KeyValueStore:
        kvs_requested.set()
        await release_kvs.wait()
        return await KeyValueStore.open(name=KVS_NAME)

    session_pool = SessionPool(
        max_pool_size=1,
        persistence_enabled=True,
        persist_state_key=PERSIST_STATE_KEY,
        persist_state_kvs_factory=open_kvs,
    )
    enter_task = asyncio.create_task(session_pool.__aenter__())
    await kvs_requested.wait()
    add_task = asyncio.create_task(session_pool.add_session({'id': persisted_session.id}))
    await asyncio.sleep(0)
    release_kvs.set()
    await enter_task

    try:
        with pytest.raises(ValueError, match='already holds a usable session'):
            await add_task
    finally:
        await session_pool.__aexit__(None, None, None)


@pytest.mark.parametrize(
    'lookup',
    [
        pytest.param('get_session', id='get-session'),
        pytest.param('by_id', id='by-id'),
        pytest.param('add_session', id='add-session'),
    ],
)
async def test_lookup_during_failed_entry_raises(lookup: str) -> None:
    """Test that a call waiting for a failed entry of the pool raises that it isn't active, and builds no session."""
    async with SessionPool(
        max_pool_size=2,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        persisted_session = await sp.get_session()

    kvs_requested = asyncio.Event()
    release_kvs = asyncio.Event()

    async def open_kvs() -> KeyValueStore:
        kvs_requested.set()
        await release_kvs.wait()
        return await KeyValueStore.open(name=KVS_NAME)

    def restore_fails(options: SessionOptions) -> Session:
        if 'id' in options:
            raise RuntimeError('restore failed')
        return Session(**options)

    create_session_function = Mock(side_effect=restore_fails)
    session_pool = SessionPool(
        max_pool_size=2,
        create_session_function=create_session_function,
        persistence_enabled=True,
        persist_state_key=PERSIST_STATE_KEY,
        persist_state_kvs_factory=open_kvs,
    )
    lookups = {
        'get_session': session_pool.get_session,
        'by_id': partial(session_pool.get_session, persisted_session.id),
        'add_session': session_pool.add_session,
    }
    enter_task = asyncio.create_task(session_pool.__aenter__())
    await kvs_requested.wait()
    lookup_task = asyncio.create_task(lookups[lookup]())
    await asyncio.sleep(0)
    release_kvs.set()

    with pytest.raises(RuntimeError, match='restore failed'):
        await enter_task

    with pytest.raises(RuntimeError, match='SessionPool is not active'):
        await lookup_task

    # Only the failed restore called the factory.
    create_session_function.assert_called_once()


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
        for _ in range(MAX_POOL_SIZE):
            await sp.get_session()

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
            session = await sp.get_session(kvs_session.id)
            assert kvs_session == session


async def test_session_pool_persist_and_restore() -> None:
    """Check session pool's ability to persist its sessions and then restore them accurately."""
    pool_kwargs: dict[str, Any] = {
        'max_pool_size': MAX_POOL_SIZE,
        'persistence_enabled': True,
        'persist_state_kvs_name': KVS_NAME,
        'persist_state_key': PERSIST_STATE_KEY,
    }

    async with SessionPool(**pool_kwargs) as sp:
        sessions = [await sp.get_session() for _ in range(MAX_POOL_SIZE)]
        sessions[0].mark_bad()
        sessions[1].user_data['token'] = 'abc'

    async with SessionPool(**pool_kwargs) as sp:
        restored_sessions = sp.get_state(as_dict=False).sessions

    assert restored_sessions == {session.id: session for session in sessions}


async def test_reset_store_clears_record_after_exit(kvs: KeyValueStore) -> None:
    """`reset_store` refuses to run while the pool is active and clears the persisted record once it's exited."""
    async with SessionPool(
        max_pool_size=MAX_POOL_SIZE,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        with pytest.raises(RuntimeError, match=r'Use reset\(\) to reset the state itself'):
            await sp.reset_store()

    assert await kvs.get_value(key=PERSIST_STATE_KEY) is not None

    # The record can be cleared only once the pool is exited, since its final persist would write it back.
    await sp.reset_store()
    assert await kvs.get_value(key=PERSIST_STATE_KEY) is None


async def test_reset_discards_sessions_and_keeps_record(kvs: KeyValueStore) -> None:
    """`reset` discards the sessions in memory and leaves the persisted record alone."""
    session_pool = SessionPool(
        max_pool_size=MAX_POOL_SIZE,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    )
    async with session_pool:
        for _ in range(MAX_POOL_SIZE):
            await session_pool.get_session()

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
    """Pools without an ID take the next counter value, which an explicit ID or failed construction doesn't use."""
    assert SessionPool()._id == '0'
    assert SessionPool(id='custom')._id == 'custom'
    with pytest.raises(ValueError, match='A key-value store key must'):
        SessionPool(persist_state_key='a/b')
    assert SessionPool()._id == '1'


async def test_reentering_keeps_sessions() -> None:
    """Entering the pool again keeps the sessions of the previous entry, without passing them through the factory."""
    create_session_function = Mock(side_effect=lambda options: Session(**options))
    session_pool = SessionPool(max_pool_size=MAX_POOL_SIZE, create_session_function=create_session_function)

    async with session_pool:
        session = await session_pool.get_session()

    async with session_pool:
        assert set(session_pool.get_state(as_dict=False).sessions) == {session.id}

    assert create_session_function.call_count == 1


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
        assert await restored_pool.get_session(session.id) is None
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
        await session_pool.add_session(session)

    with pytest.raises(RuntimeError, match=r'SessionPool is not active.'):
        await session_pool.get_session()

    with pytest.raises(RuntimeError, match=r'SessionPool is not active.'):
        await session_pool.get_session(session.id)

    await session_pool.reset_store()

    with pytest.raises(RuntimeError, match=r'SessionPool is already active.'):
        async with session_pool, session_pool:
            pass

    async with session_pool:
        assert session_pool.active is True


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(RuntimeError('enter failed'), id='failed'),
        pytest.param(asyncio.CancelledError(), id='cancelled'),
    ],
)
async def test_failed_enter_frees_pool(monkeypatch: pytest.MonkeyPatch, error: BaseException) -> None:
    """A pool whose entry fails or is cancelled tears its state down, stays inactive and can be entered again."""
    session_pool = SessionPool(max_pool_size=MAX_POOL_SIZE, persistence_enabled=False)
    teardown = AsyncMock(wraps=session_pool._state.teardown)
    monkeypatch.setattr(session_pool._state, 'teardown', teardown)
    monkeypatch.setattr(session_pool, '_remove_retired_sessions', Mock(side_effect=error))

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


@pytest.mark.parametrize(
    'entry_fails',
    [pytest.param(False, id='entry-succeeds'), pytest.param(True, id='entry-fails')],
)
async def test_exit_waits_for_entry(monkeypatch: pytest.MonkeyPatch, *, entry_fails: bool) -> None:
    """Test that an exit during the entry of the pool tears it down only after the entry, and raises if it failed."""
    async with SessionPool(
        max_pool_size=1,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    ) as sp:
        await sp.get_session()

    creation_started = asyncio.Event()
    release_creation = asyncio.Event()

    async def create_session(options: SessionOptions) -> Session:
        creation_started.set()
        await release_creation.wait()
        if entry_fails:
            raise RuntimeError('restore failed')
        return Session(**options)

    session_pool = SessionPool(
        max_pool_size=1,
        create_session_function=create_session,
        persistence_enabled=True,
        persist_state_kvs_name=KVS_NAME,
        persist_state_key=PERSIST_STATE_KEY,
    )
    teardown = AsyncMock(wraps=session_pool._state.teardown)
    monkeypatch.setattr(session_pool._state, 'teardown', teardown)

    enter_task = asyncio.create_task(session_pool.__aenter__())
    await creation_started.wait()
    exit_task = asyncio.create_task(session_pool.__aexit__(None, None, None))
    await asyncio.sleep(0)
    assert teardown.await_count == 0

    release_creation.set()
    enter_raises = pytest.raises(RuntimeError, match='restore failed') if entry_fails else nullcontext()
    exit_raises = pytest.raises(RuntimeError, match='SessionPool is not active') if entry_fails else nullcontext()
    with enter_raises:
        await enter_task
    with exit_raises:
        await exit_task

    teardown.assert_awaited_once()
