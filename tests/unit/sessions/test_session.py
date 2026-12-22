from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from crawlee.proxy_configuration import ProxyInfo
from crawlee.sessions._cookies import SessionCookies
from crawlee.sessions._models import SessionModel
from crawlee.sessions._session import Session


@pytest.fixture
def session() -> Session:
    return Session(
        id='test_session',
        max_age=timedelta(minutes=30),
        user_data={'user_key': 'user_value'},
        max_error_score=3.0,
        error_score_decrement=0.5,
        created_at=datetime.now(UTC),
        usage_count=0,
        max_usage_count=10,
        error_score=0.0,
        cookies={'cookie_key': 'cookie_value'},
    )


def test_session_init(session: Session) -> None:
    """Verify that the session initializes correctly with the expected properties."""
    assert session.id == 'test_session'
    assert session.user_data == {'user_key': 'user_value'}
    assert session.cookies == SessionCookies({'cookie_key': 'cookie_value'})
    assert session.expires_at >= datetime.now(UTC)
    assert not session.is_blocked
    assert not session.is_expired
    assert not session.is_max_usage_count_reached
    assert session.is_usable
    assert not session.retired


def test_session_get_state(session: Session) -> None:
    """Check if the session state is correctly retrievable in both dict and model forms."""
    session_state_dict = session.get_state(as_dict=True)
    assert session_state_dict['id'] == 'test_session'

    session_state_model = session.get_state(as_dict=False)
    assert session_state_model.id == 'test_session'

    session_2 = Session.from_model(session_state_model)
    assert session_2.id == 'test_session'


def test_mark_good(session: Session) -> None:
    """Test the mark_good method increases usage count and potentially decreases error score."""
    initial_usage_count = session.usage_count
    session.mark_good()
    assert session.usage_count == initial_usage_count + 1
    assert session.error_score == 0


def test_mark_bad(session: Session) -> None:
    """Test the mark_bad method affects the session's error score and usage."""
    initial_error_score = session.error_score
    session.mark_bad()
    assert session.error_score == initial_error_score + 1


def test_multiple_marks(session: Session) -> None:
    """Test the mark_good and mark_bad methods in sequence."""
    initial_usage_count = session.usage_count
    session.mark_bad()
    session.mark_bad()
    assert session.error_score == initial_usage_count + 2
    session.mark_good()
    session.mark_good()
    assert session.error_score == initial_usage_count + 1
    session.mark_bad()
    session.mark_bad()
    session.mark_good()
    assert session.is_blocked
    assert not session.is_usable


def test_retire_method(session: Session) -> None:
    """Test that retire method properly sets the session as unusable."""
    session.retire()
    assert not session.is_usable
    assert session.error_score == 3.0
    assert session.usage_count == 1
    assert session.retired
    assert session.is_blocked


def test_mark_good_leaves_retired_session_unchanged() -> None:
    """A successful request leaves a retired session's state unchanged."""
    session = Session()
    session.retire()
    state = session.get_state(as_dict=True)
    session.mark_good()

    assert session.get_state(as_dict=True) == state
    assert session.retired
    assert session.is_blocked
    assert not session.is_usable


def test_retirement_survives_serialization() -> None:
    """Retirement survives a JSON round trip even with a reduced error score."""
    session = Session(retired=True, error_score=1.0)
    state = session.get_state(as_dict=False).model_dump_json(by_alias=True)
    restored = Session.from_model(SessionModel.model_validate_json(state))
    restored.mark_good()

    assert restored.retired
    assert restored.error_score == 1.0
    assert restored.usage_count == 0
    assert not restored.is_blocked
    assert not restored.is_usable


@pytest.mark.parametrize(
    ('password', 'redacted_password'),
    [
        pytest.param('s3cret', '**********', id='password-in-both-fields'),
        pytest.param('', '', id='password-only-in-the-url'),
    ],
)
def test_proxy_info_survives_serialization(password: str, redacted_password: str) -> None:
    """Test that the proxy of a session survives a JSON round trip, and that the state and `repr` hide its password."""
    proxy_info = ProxyInfo(
        url='http://user:s3cret@proxy.com:8000',
        scheme='http',
        hostname='proxy.com',
        port=8000,
        username='user',
        password=password,
        ignore_tls_errors=True,
    )
    session = Session(proxy_info=proxy_info)
    state = session.get_state(as_dict=False).model_dump_json(by_alias=True)
    restored = Session.from_model(SessionModel.model_validate_json(state))

    assert 's3cret' not in state
    assert 's3cret' not in repr(session)
    assert "url='http://user:**********@proxy.com:8000'" in repr(session)
    assert restored.proxy_info == replace(
        proxy_info, url='http://user:**********@proxy.com:8000', password=redacted_password
    )
    assert restored.proxy_info is not None
    assert restored.proxy_info.has_redacted_password
    assert proxy_info.password == password


def test_proxy_password_affects_equality() -> None:
    """Test that two sessions whose proxies differ only in the password aren't equal."""
    proxy_info = ProxyInfo(url='http://proxy.com:8000', scheme='http', hostname='proxy.com', port=8000, password='a')
    state = Session(proxy_info=proxy_info).get_state(as_dict=False)

    same = Session.from_model(state)
    other_password = Session.from_model(state.model_copy(update={'proxy_info': replace(proxy_info, password='b')}))

    assert same == Session.from_model(state)
    assert other_password != same


@pytest.mark.parametrize(
    ('field', 'default'),
    [
        pytest.param('retired', False, id='retired'),
        pytest.param('proxy_info', None, id='proxy-info'),
    ],
)
def test_state_without_new_field_restores(field: str, default: object) -> None:
    """Saved sessions without a field added in v2 remain loadable, with the field's default."""
    state = Session().get_state(as_dict=True)
    del state[field]
    restored = Session.from_model(SessionModel.model_validate(state))

    assert getattr(restored, field) == default


@pytest.mark.parametrize(
    'mark_method',
    [pytest.param('mark_good', id='successful-request'), pytest.param('mark_bad', id='failed-request')],
)
@pytest.mark.parametrize(
    'expired',
    [pytest.param(False, id='usage-limit'), pytest.param(True, id='expired')],
)
def test_automatic_retirement_preserves_error_score(mark_method: str, *, expired: bool) -> None:
    """Expiration and usage limits retire sessions without adding a blocking penalty."""
    session = Session(
        error_score=0.5,
        max_usage_count=10 if expired else 1,
        created_at=datetime.now(UTC) - timedelta(hours=1) if expired else None,
    )
    getattr(session, mark_method)()

    assert session.retired
    assert not session.is_usable
    assert not session.is_blocked
    assert session.error_score == (0.0 if mark_method == 'mark_good' else 1.5)
    assert session.usage_count == 1

    state = session.get_state(as_dict=True)
    session.mark_good()
    assert session.get_state(as_dict=True) == state


@pytest.mark.parametrize(
    'expired',
    [pytest.param(False, id='usage-limit'), pytest.param(True, id='expired')],
)
def test_retire_after_automatic_retirement_adds_penalty(*, expired: bool) -> None:
    """Calling `retire()` on a session retired by its usage or age limit adds the blocking penalty once."""
    session = Session(
        error_score=0.5,
        max_usage_count=10 if expired else 1,
        created_at=datetime.now(UTC) - timedelta(hours=1) if expired else None,
    )
    session.mark_bad()
    assert session.retired
    assert not session.is_blocked

    state = session.get_state(as_dict=True)
    session.retire()
    assert session.error_score == state['error_score'] + state['max_error_score']
    assert session.usage_count == state['usage_count'] + 1
    assert session.retired
    assert session.is_blocked

    state = session.get_state(as_dict=True)
    session.retire()
    assert session.get_state(as_dict=True) == state


def test_automatic_retirement_at_error_limit_preserves_score() -> None:
    """Reaching the error limit retires a session without a second error penalty."""
    session = Session(max_error_score=1.0)
    session.mark_bad()

    assert session.retired
    assert session.is_blocked
    assert not session.is_usable
    assert session.error_score == 1.0
    assert session.usage_count == 1


def test_retire_is_idempotent() -> None:
    """Retiring an already retired and blocked session leaves its state unchanged."""
    session = Session()
    session.retire()
    state = session.get_state(as_dict=True)
    session.retire()

    assert session.get_state(as_dict=True) == state


def test_mark_good_at_usage_limit_no_double_increment() -> None:
    """Test that mark_good at max usage count does not double-increment usage_count via retire."""
    session = Session(max_usage_count=5, usage_count=4)
    session.mark_good()
    assert session.usage_count == 5
    assert not session.is_usable


def test_mark_bad_at_usage_limit_no_double_increment() -> None:
    """Test that mark_bad at max usage count does not double-increment usage_count via retire."""
    session = Session(max_usage_count=5, usage_count=4)
    session.mark_bad()
    assert session.usage_count == 5
    assert not session.is_usable


def test_session_expiration() -> None:
    """Test the expiration logic of the session."""
    session = Session(created_at=datetime.now(UTC) - timedelta(hours=1))
    assert session.is_expired
