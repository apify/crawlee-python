# Inspiration: https://github.com/apify/crawlee/blob/v3.9.0/packages/core/src/session_pool/session_pool.ts

from __future__ import annotations

import asyncio
import inspect
import random
from collections.abc import Awaitable, Callable
from logging import getLogger
from typing import TYPE_CHECKING, Literal, cast, get_args, overload

from crawlee._utils.context import ensure_context
from crawlee._utils.docs import docs_group
from crawlee._utils.ids import validate_id
from crawlee._utils.recoverable_state import RecoverableState
from crawlee.sessions import Session, SessionOptions
from crawlee.sessions._models import SessionPoolModel

if TYPE_CHECKING:
    from collections.abc import Coroutine
    from types import TracebackType

    from crawlee.proxy_configuration import IProxyConfiguration
    from crawlee.storages import KeyValueStore

logger = getLogger(__name__)

CreateSessionFunctionType = Callable[[SessionOptions], Session | Awaitable[Session]]

SessionReuseStrategy = Literal['random', 'round-robin', 'use-until-failure']
"""How `SessionPool.get_session` picks a session when it's called without `session_id`."""


@docs_group('Session management')
class SessionPool:
    """A pool of sessions that are managed, rotated, and persisted based on usage and age.

    It ensures effective session management by maintaining a pool of sessions and rotating them based on
    usage count, expiration time, or custom rules. It provides methods to retrieve sessions, manage their
    lifecycle, and optionally persist the state to enable recovery.
    """

    __next_id = 0

    def __init__(
        self,
        *,
        id: str | None = None,
        max_pool_size: int = 1000,
        session_reuse_strategy: SessionReuseStrategy = 'random',
        create_session_settings: SessionOptions | None = None,
        create_session_function: CreateSessionFunctionType | None = None,
        proxy_configuration: IProxyConfiguration | None = None,
        persistence_enabled: bool = True,
        persist_state_kvs_name: str | None = None,
        persist_state_key: str | None = None,
        persist_state_kvs_factory: Callable[[], Coroutine[None, None, KeyValueStore]] | None = None,
    ) -> None:
        """Initialize a new instance.

        Args:
            id: An identifier of the pool, used in the default `persist_state_key`. Defaults to a per-process counter of
                the `SessionPool` instances created without an `id`, which includes the pools that crawlers without an
                `id` create. Pass an `id` to a pool you persist, so that its key doesn't depend on the creation order.
                Explicit IDs share one namespace with the generated ones, so avoid explicit IDs like `'0'` or `'1'`. It
                must be at most 217 characters long and contain only the characters `a-zA-Z0-9!-_.'()`.
            max_pool_size: Maximum number of sessions to maintain in the pool. You can add more sessions to the pool
                by using the `add_session` method.
            session_reuse_strategy: How `get_session` picks a session when it's called without `session_id`. With
                `'random'` and `'round-robin'`, the pool creates a new session on every call until it holds
                `max_pool_size` sessions, and then picks a random one or cycles through them in order. With
                `'use-until-failure'`, it keeps returning its first usable session until that session is no longer
                usable, and creates a new session only when it has no usable one.
            create_session_settings: Default options of the sessions that the pool creates.
            create_session_function: A function, sync or async, that creates a session from the given options. The pool
                calls it for every new session and for every session restored from the persisted state, with
                `create_session_settings` merged with the state of the restored session. Build the session from these
                options, so that a restored session keeps its state. The persisted state doesn't store proxy passwords,
                so put the password back into both `url` and `password` of a restored `proxy_info` that still
                `has_redacted_password`, or the pool drops the restored session. Defaults to `Session(**options)`.
            proxy_configuration: A `ProxyConfiguration`, or another implementation of `IProxyConfiguration`, that
                assigns proxies to the sessions that the pool creates or restores. Before calling
                `create_session_function`, the pool sets `proxy_info` in the options to the result of
                `proxy_configuration.new_proxy_info()`, called with the proxy of a restored session or of the options
                passed to `add_session`. A `Session` passed to `add_session` keeps its own `proxy_info`. With a
                `ProxyConfiguration`, a restored session without a proxy, for example because `new_url_function`
                returned `None` for it, gets a new one, and so does one whose password `new_proxy_info()` can't recover,
                since the persisted state doesn't store it. The cookies of such a session then go out through a new IP.
            persistence_enabled: Flag to enable or disable state persistence of the pool.
            persist_state_kvs_name: The name of the `KeyValueStore` used for state persistence.
            persist_state_key: The key under which the session pool's state is stored in the `KeyValueStore`.
                Defaults to `CRAWLEE_SESSION_POOL_STATE_{id}`.
            persist_state_kvs_factory: A function that opens the `KeyValueStore` used for state persistence. Can't be
                combined with `persist_state_kvs_name`.

        Raises:
            ValueError: If both `proxy_configuration` and a `proxy_info` in `create_session_settings` are passed, if
                `create_session_settings` has an `id` and `max_pool_size` is over 1, or if `session_reuse_strategy` is
                unknown.
        """
        reuse_strategies = get_args(SessionReuseStrategy)
        if session_reuse_strategy not in reuse_strategies:
            raise ValueError(
                f'session_reuse_strategy must be one of {reuse_strategies}, got {session_reuse_strategy!r}.'
            )

        if proxy_configuration is not None and create_session_settings and 'proxy_info' in create_session_settings:
            raise ValueError(
                'Both `proxy_configuration` and a `proxy_info` in `create_session_settings` were passed to the session '
                'pool, but every session would get that `proxy_info`, and the configuration would never be used. Pass '
                'only one of them.'
            )

        if max_pool_size > 1 and create_session_settings and create_session_settings.get('id') is not None:
            raise ValueError(
                'An `id` in `create_session_settings` gives every session of the pool the same ID, but the pool holds '
                'only one usable session per ID. Pass `max_pool_size=1`, or add the sessions with their own IDs with '
                '`add_session`.'
            )

        if id is not None:
            validate_id(id, type(self).__name__)

        self._id = str(SessionPool.__next_id) if id is None else id

        self._state = RecoverableState(
            default_state=SessionPoolModel(
                max_pool_size=max_pool_size,
                sessions={},
            ),
            logger=logger,
            persistence_enabled=persistence_enabled,
            persist_state_kvs_name=persist_state_kvs_name,
            persist_state_key=persist_state_key or f'CRAWLEE_SESSION_POOL_STATE_{self._id}',
            persist_state_kvs_factory=persist_state_kvs_factory,
        )

        # A generated ID is counted only after the calls that can raise, so a failed construction doesn't skip one.
        if id is None:
            SessionPool.__next_id += 1

        self._max_pool_size = max_pool_size
        self._session_reuse_strategy = session_reuse_strategy
        self._round_robin_index = 0
        self._session_settings = create_session_settings or SessionOptions()
        self._create_session_function = create_session_function or (lambda options: Session(**options))
        self._proxy_configuration = proxy_configuration

        # Keeps concurrent `get_session` calls from overfilling the pool while a session is being created, and holds
        # them and `add_session` calls until the pool is entered and its restored sessions are recreated.
        self._lock = asyncio.Lock()

        # Set once an entry of the pool finishes or fails. A lookup by ID waits only for it, so it doesn't wait for
        # `_lock` while a session is being created.
        self._entry_finished = asyncio.Event()

        # Set once the sessions of the persisted record are recreated, so an entry that fails before that retries it.
        self._restored_sessions_recreated = False

        # Flag to indicate the context state.
        self._active = False

    def __repr__(self) -> str:
        """Get a string representation."""
        return f'<{self.__class__.__name__} {self.get_state(as_dict=False)}>'

    @property
    def max_pool_size(self) -> int:
        """Get the maximum number of sessions that the pool creates. The `add_session` method can add more."""
        return self._max_pool_size

    @property
    def session_count(self) -> int:
        """Get the total number of sessions currently maintained in the pool."""
        return len(self._state.current_value.sessions)

    @property
    def usable_session_count(self) -> int:
        """Get the number of sessions that are currently usable."""
        return self._state.current_value.usable_session_count

    @property
    def retired_session_count(self) -> int:
        """Get the number of sessions that are no longer usable."""
        return self._state.current_value.retired_session_count

    @property
    def active(self) -> bool:
        """Indicate whether the context is active."""
        return self._active

    async def __aenter__(self) -> SessionPool:
        """Initialize the pool upon entering the context manager.

        Raises:
            RuntimeError: If the context manager is already active.
        """
        if self._active:
            raise RuntimeError(f'The {self.__class__.__name__} is already active.')

        self._active = True
        self._entry_finished.clear()

        try:
            # A failed entry deactivates the pool before it releases the lock and sets `_entry_finished`, so the
            # lookups waiting for either raise.
            async with self._lock:
                try:
                    state = await self._state.initialize()
                    state.max_pool_size = self._max_pool_size
                    self._remove_retired_sessions()

                    if not self._restored_sessions_recreated:
                        restored_sessions = dict[str, Session]()
                        dropped_session_count = 0
                        unusable_session_count = 0
                        for session in state.sessions.values():
                            restored_session = await self._build_session(_get_session_options(session))
                            if not restored_session.is_usable:
                                unusable_session_count += 1
                                continue
                            # A proxy whose password neither `proxy_configuration` nor the factory restored fails auth.
                            restored_proxy_info = restored_session.proxy_info
                            if restored_proxy_info is not None and restored_proxy_info.has_redacted_password:
                                dropped_session_count += 1
                                continue
                            _add_restored_session(restored_sessions, restored_session)
                        state.sessions = restored_sessions

                        if dropped_session_count:
                            logger.warning(
                                'Dropped %s restored session(s) whose proxy passwords could not be recovered, since '
                                'the persisted state does not store them. To keep them, pass the session pool a '
                                '`proxy_configuration` that restores the passwords, such as a `ProxyConfiguration` '
                                'with their proxy URLs.',
                                dropped_session_count,
                            )
                        if unusable_session_count:
                            logger.warning(
                                'Dropped %s restored session(s) that `create_session_function` recreated as no longer '
                                'usable. Build the session from the options it gets, so that a restored session keeps '
                                'its state.',
                                unusable_session_count,
                            )
                        self._restored_sessions_recreated = True
                except BaseException:
                    try:
                        if self._state.is_initialized:
                            await self._state.teardown()
                    finally:
                        self._active = False
                    raise
        except BaseException:
            # Also deactivates the pool when the entry fails before it gets the lock, such as when it's cancelled.
            self._active = False
            raise
        finally:
            self._entry_finished.set()

        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        """Deinitialize the pool upon exiting the context manager.

        Raises:
            RuntimeError: If the context manager is not active.
        """
        if not self._active:
            raise RuntimeError(f'The {self.__class__.__name__} is not active.')

        # An exit during an entry waits for it, so that it doesn't tear the state down while the sessions are restored.
        await self._entry_finished.wait()
        if not self._active:
            raise RuntimeError(f'The {self.__class__.__name__} is not active.')

        try:
            await self._state.teardown()
        finally:
            self._active = False

    @overload
    def get_state(self, *, as_dict: Literal[True]) -> dict: ...

    @overload
    def get_state(self, *, as_dict: Literal[False]) -> SessionPoolModel: ...

    @ensure_context
    def get_state(self, *, as_dict: bool = False) -> SessionPoolModel | dict:
        """Retrieve the current state of the pool either as a model or as a dictionary."""
        model = self._state.current_value.model_copy(deep=True)
        if as_dict:
            return model.model_dump()
        return model

    @ensure_context
    async def add_session(self, session: Session | SessionOptions | None = None) -> Session:
        """Add a session to the pool, even beyond `max_pool_size`.

        The pool creates sessions as needed, so add only a session that needs specific options, such as a fixed `id`.
        The pool builds a session from options the same way as the sessions it creates, and adds a `Session` instance as
        it is. A session with the same `id` that's no longer usable is replaced. A full pool first removes its retired
        sessions.

        Args:
            session: The `Session` to add, or the options of the session to create.

        Returns:
            The added session.

        Raises:
            ValueError: If the pool already holds a usable session with the same `id`, if the passed or built session is
                no longer usable, or if `create_session_function` gives the session an ID other than the requested one.
        """
        async with self._lock:
            self._raise_if_deactivated()

            if isinstance(session, Session):
                if not session.is_usable:
                    raise ValueError(f'The session {session.id} passed to `add_session` is no longer usable.')
                new_session = session
            else:
                options = session or SessionOptions()
                # A duplicate `id` in the options or the settings is rejected before the factory and the proxy
                # configuration run.
                options_id = options.get('id', self._session_settings.get('id'))
                if self._holds_usable_session(options_id):
                    raise ValueError(f'The session pool already holds a usable session with ID {options_id}.')
                new_session = await self._build_usable_session(options)
                if options_id is not None and new_session.id != options_id:
                    raise ValueError(
                        f'`create_session_function` returned a session with the ID {new_session.id} instead of the '
                        f'requested ID {options_id}. Build the session from the options it gets.'
                    )

            # Covers a passed `Session` and an ID set by the factory.
            if self._holds_usable_session(new_session.id):
                raise ValueError(f'The session pool already holds a usable session with ID {new_session.id}.')

            # A replaced session doesn't count toward a full pool.
            self._state.current_value.sessions.pop(new_session.id, None)
            if self.session_count >= self._max_pool_size:
                self._remove_retired_sessions()

            self._state.current_value.sessions[new_session.id] = new_session
            return new_session

    @overload
    async def get_session(self, session_id: None = None) -> Session: ...

    @overload
    async def get_session(self, session_id: str) -> Session | None: ...

    @ensure_context
    async def get_session(self, session_id: str | None = None) -> Session | None:
        """Retrieve a session from the pool.

        Without `session_id`, the pool picks a session by its `session_reuse_strategy`. When the strategy picks none or
        the picked session isn't usable, a full pool removes its retired sessions. The pool then creates a new session
        if it has room, or picks one of the remaining sessions if it's still full, for example because `add_session`
        grew it beyond `max_pool_size`.

        With `session_id`, the pool returns the usable session with this ID and doesn't create one.

        Args:
            session_id: The ID of the session to retrieve.

        Returns:
            The session. With `session_id`, `None` if the pool has no usable session with this ID.

        Raises:
            ValueError: If the new session is no longer usable, or if `create_session_function` gives it the ID of a
                usable session already in the pool.
        """
        if session_id is not None:
            return await self._get_session_by_id(session_id)

        async with self._lock:
            self._raise_if_deactivated()

            session = self._pick_session()
            if session is not None:
                return session

            # A full pool removes its retired sessions to make room for a new one. A pool grown beyond `max_pool_size`
            # by `add_session` or a restored record can still be full after that, so it reuses one of its sessions.
            if self.session_count >= self._max_pool_size:
                self._remove_retired_sessions()
            if self.session_count < self._max_pool_size:
                return await self._create_new_session()

            session = self._pick_session()
            if session is None:
                raise ValueError('No sessions available in the pool.')
            return session

    async def _get_session_by_id(self, session_id: str) -> Session | None:
        """Get the usable session with the given ID, without waiting for a session that's being created."""
        await self._entry_finished.wait()
        self._raise_if_deactivated()
        session = self._state.current_value.sessions.get(session_id)

        if not session:
            logger.warning('Session with ID %s not found.', session_id)
            return None

        if not session.is_usable:
            logger.warning('Session with ID %s is not usable.', session_id)
            return None

        return session

    def reset(self) -> None:
        """Discard all sessions in the pool, leaving the persisted record alone.

        Use `reset_store` to clear the persisted record as well.
        """
        self._state.reset()
        self._round_robin_index = 0

    async def reset_store(self) -> None:
        """Clear the persisted pool record, leaving the in-memory sessions alone.

        Raises:
            RuntimeError: If the pool is active with persistence enabled, since the next persist would write the record
                straight back.
        """
        await self._state.reset_store()

    def _raise_if_deactivated(self) -> None:
        """Raise if the pool was exited, or its entry failed, while the caller waited or built a session."""
        if not self._active:
            raise RuntimeError(f'The {self.__class__.__name__} is not active. Use it within the async context.')

    async def _build_session(self, options: SessionOptions) -> Session:
        """Build a session from `options` merged over `create_session_settings`."""
        merged_options = self._session_settings.copy()
        merged_options.update(options)

        if self._proxy_configuration is not None:
            merged_options['proxy_info'] = await self._proxy_configuration.new_proxy_info(
                merged_options.get('proxy_info')
            )

        session = self._create_session_function(merged_options)
        if inspect.isawaitable(session):
            session = await session

        return session

    async def _build_usable_session(self, options: SessionOptions) -> Session:
        """Build a session like `_build_session`, and raise if it's no longer usable or the pool was exited."""
        session = await self._build_session(options)
        # An exit doesn't wait for `_lock`, so the pool can be exited while the factory or the proxy configuration runs.
        self._raise_if_deactivated()
        if not session.is_usable:
            raise ValueError(
                f'The session pool built the session {session.id}, which is no longer usable. Check that '
                '`create_session_settings`, the options passed to `add_session` and `create_session_function` give a '
                'usable session, for example a new session instead of a retired one returned on every call.'
            )
        return session

    async def _create_new_session(self) -> Session:
        """Create a new session, add it to the pool and return it."""
        new_session = await self._build_usable_session(SessionOptions())
        if self._holds_usable_session(new_session.id):
            raise ValueError(
                f'`create_session_function` returned a session with the ID {new_session.id} of a usable session '
                'already in the pool. Give every new session its own ID, pass `max_pool_size=1` to use a single '
                'session, or add the sessions with fixed IDs with `add_session`.'
            )
        self._state.current_value.sessions[new_session.id] = new_session
        return new_session

    def _holds_usable_session(self, session_id: str | None) -> bool:
        """Check whether the pool holds a usable session with the given ID."""
        if session_id is None:
            return False
        existing_session = self._state.current_value.sessions.get(session_id)
        return existing_session is not None and existing_session.is_usable

    def _pick_session(self) -> Session | None:
        """Pick a usable session by the session reuse strategy, or return `None` if the strategy reuses none."""
        sessions = self._state.current_value.sessions

        if self._session_reuse_strategy == 'use-until-failure':
            for session in sessions.values():
                if session.is_usable:
                    return session
            return None

        # The other strategies fill the pool before they reuse a session.
        if not sessions or len(sessions) < self._max_pool_size:
            return None

        session_list = list(sessions.values())
        if self._session_reuse_strategy == 'round-robin':
            index = self._round_robin_index % len(session_list)
            self._round_robin_index = index + 1
            session = session_list[index]
        else:
            session = random.choice(session_list)

        return session if session.is_usable else None

    def _remove_retired_sessions(self) -> None:
        """Remove all sessions from the pool that are no longer usable."""
        state = self._state.current_value
        state.sessions = {session.id: session for session in state.sessions.values() if session.is_usable}


def _add_restored_session(restored_sessions: dict[str, Session], session: Session) -> None:
    """Add a recreated session to `restored_sessions`, unless the factory gave another restored session its ID."""
    if session.id in restored_sessions:
        raise ValueError(
            f'`create_session_function` gave two restored sessions the ID {session.id}. Build the session from the '
            'options it gets, so that a restored session keeps its ID.'
        )
    restored_sessions[session.id] = session


def _get_session_options(session: Session) -> SessionOptions:
    """Get the options that recreate the given session."""
    state = session.get_state(as_dict=False)
    options = cast('SessionOptions', state.model_dump(exclude={'proxy_info'}))
    # A session saved without a proxy takes the one of `create_session_settings`, as a new session does.
    if state.proxy_info is not None:
        options['proxy_info'] = state.proxy_info
    return options
