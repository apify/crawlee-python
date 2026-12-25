import traceback
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import TypeAdapter, ValidationError

from crawlee.statistics import Statistics
from crawlee.statistics._error_snapshotter import ErrorSnapshotter
from crawlee.statistics._error_tracker import ErrorTracker


@pytest.mark.parametrize(
    ('error_tracker', 'expected_unique_errors'),
    [
        pytest.param(ErrorTracker(), 5, id='default'),
        pytest.param(ErrorTracker(show_file_and_line_number=False), 4, id='no-file-and-line'),
        pytest.param(ErrorTracker(show_error_name=False), 4, id='no-error-name'),
        pytest.param(ErrorTracker(show_error_message=False), 3, id='no-error-message'),
        pytest.param(
            ErrorTracker(show_error_name=False, show_file_and_line_number=False), 3, id='no-error-name-and-file'
        ),
        pytest.param(
            ErrorTracker(show_file_and_line_number=False, show_error_message=False), 2, id='no-file-and-message'
        ),
        pytest.param(
            ErrorTracker(show_error_name=False, show_file_and_line_number=False, show_error_message=False),
            1,
            id='no-name-file-and-message',
        ),
    ],
)
async def test_error_tracker_counts(error_tracker: ErrorTracker, expected_unique_errors: int) -> None:
    """Use different settings of `error_tracker` and test unique errors count."""

    for error in [
        Exception('Some value error abc'),
        ValueError('Some value error abc'),  # Different type, different error
        ValueError('Some value error cde'),  # Same type and similar message to previous, considered the same.
        ValueError(
            'Another value error efg'
        ),  # Same type, but too different message to previous, considered different.
        ValueError(),  # Same type but don't have message, considered different.
    ]:
        try:
            raise error  # Errors raised on same line
        except Exception as e:  # noqa:PERF203
            await error_tracker.add(e)

    try:
        raise ValueError('Some value error abc')  # Same as one previous error, but different line.
    except Exception as e:
        await error_tracker.add(e)

    assert error_tracker.total == 6
    assert error_tracker.unique_error_count == expected_unique_errors


@pytest.mark.parametrize(
    ('message_1', 'message_2', 'expected_generic_message'),
    [
        pytest.param(
            'Some error number 123', 'Some error number 456', 'Some error number ***', id='different-last-number'
        ),
        pytest.param(
            'Some error number 123 456',
            'Some error number 123 456 789',
            'Some error number 123 456 ***',
            id='extra-word',
        ),
        pytest.param(
            'Some error number 0 0 0',
            'Some error number 1 0 1',
            'Some error number *** 0 ***',
            id='different-first-and-last-number',
        ),
    ],
)
async def test_error_tracker_similar_messages_full_stack(
    message_1: str, message_2: str, expected_generic_message: str
) -> None:
    """Test that similar messages collapse into same group with generic name that contains wildcard symbols."""
    error_tracker = ErrorTracker()
    for error in [
        KeyError(message_1),
        KeyError(message_1),
        KeyError(message_1),
        ValueError(message_1),
        ValueError(message_2),
        RuntimeError(message_2),
    ]:
        try:
            raise error  # Errors raised on the same line
        except Exception as e:  # noqa:PERF203
            await error_tracker.add(e)
            line = traceback.extract_tb(e.__traceback__)[0].lineno

    file_name = Path(__file__).name
    errors = error_tracker.get_most_common_errors()
    assert errors[0][0] == f'{file_name}:{line}:KeyError:{message_1}'
    assert errors[0][1] == 3
    assert errors[1][0] == f'{file_name}:{line}:ValueError:{expected_generic_message}'
    assert errors[1][1] == 2
    assert errors[2][0] == f'{file_name}:{line}:RuntimeError:{message_2}'
    assert errors[2][1] == 1


async def test_error_tracker_shows_file_name_without_directories() -> None:
    """Test that the error group shows the file name only, whatever separator the platform puts in the path."""
    error_tracker = ErrorTracker()
    path = str(Path('some_directory', 'nested', 'failing_module.py'))

    try:
        exec(compile('raise ValueError("Some value error")', path, 'exec'))
    except Exception as e:
        await error_tracker.add(e)

    assert error_tracker.get_most_common_errors()[0][0] == 'failing_module.py:1:ValueError:Some value error'


@pytest.mark.parametrize(
    ('show_full_message', 'expected_message'),
    [
        pytest.param(True, 'Error line 1\n Error line 2', id='full-message'),
        pytest.param(False, 'Error line 1', id='first-line-only'),
    ],
)
async def test_show_full_message(*, show_full_message: bool, expected_message: str) -> None:
    """Test error message settings with both options of `show_full_message`."""
    error_tracker = ErrorTracker(
        show_error_name=False, show_file_and_line_number=False, show_full_message=show_full_message
    )

    try:
        raise RuntimeError('Error line 1\n Error line 2')  # Errors raised on the same line
    except Exception as e:
        await error_tracker.add(e)

    assert error_tracker.get_most_common_errors()[0][0] == expected_message


@pytest.mark.parametrize(
    ('error', 'expected_message'),
    [
        pytest.param(
            ConnectionRefusedError(111, 'Connection refused'),
            '[Errno 111] Connection refused',
            id='os-error',
        ),
        pytest.param(OSError('Proxy closed'), 'Proxy closed', id='os-error-with-text-only'),
        pytest.param(
            ConnectionError(ValueError('Bad reply'), 'https://example.com'),
            'Bad reply',
            id='os-error-with-exception-first',
        ),
        pytest.param(
            UnicodeDecodeError('utf-8', b'\xff', 0, 1, 'invalid start byte'),
            "'utf-8' codec can't decode byte 0xff in position 0: invalid start byte",
            id='unicode-error',
        ),
        pytest.param(
            UnicodeEncodeError('ascii', '\xe9', 0, 1, 'ordinal not in range(128)'),
            "'ascii' codec can't encode character '\\xe9' in position 0: ordinal not in range(128)",
            id='unicode-encode-error',
        ),
        pytest.param(
            UnicodeTranslateError('\xe9', 0, 1, 'character maps to <undefined>'),
            "can't translate character '\\xe9' in position 0: character maps to <undefined>",
            id='unicode-translate-error',
        ),
    ],
)
async def test_error_message_shown(error: Exception, expected_message: str) -> None:
    """The error group shows the text of OS and Unicode errors, not just an error number or an encoding."""
    error_tracker = ErrorTracker(show_error_name=False, show_file_and_line_number=False)

    await error_tracker.add(error)

    assert error_tracker.get_most_common_errors()[0][0] == expected_message


async def test_validation_error_message_shown() -> None:
    """The error group shows the message of a Pydantic validation error, which has no arguments."""
    error_tracker = ErrorTracker(show_error_name=False, show_file_and_line_number=False)

    with pytest.raises(ValidationError) as exc_info:
        TypeAdapter(int).validate_python('sold out')
    await error_tracker.add(exc_info.value)

    assert error_tracker.get_most_common_errors()[0][0] == '1 validation error for int'


async def test_os_error_with_number_set_later() -> None:
    """An OS error raised with a text only shows that text, also when an error number is set on it afterwards."""
    error_tracker = ErrorTracker(show_error_name=False, show_file_and_line_number=False)
    error = OSError('Proxy closed')
    error.errno = 5

    await error_tracker.add(error)

    assert error_tracker.get_most_common_errors()[0][0] == 'Proxy closed'


async def test_os_errors_of_different_files_share_group() -> None:
    """The same error of files with different names is one group, however many words the names have."""
    error_tracker = ErrorTracker(show_error_name=False, show_file_and_line_number=False)

    for file_name in ('Blue shirt.json', 'Red wool socks for the winter, pack of three.json'):
        await error_tracker.add(FileNotFoundError(2, 'No such file or directory', file_name))

    assert error_tracker.get_most_common_errors() == [('[Errno 2] No such file or directory', 2)]


@pytest.mark.parametrize(
    ('error_type', 'first_argument', 'expected_message'),
    [
        pytest.param(ConnectionError, 'Upstream API is down', 'Upstream API is down', id='os-error-with-text'),
        pytest.param(OSError, 404, '[Errno 404] ***', id='os-error-with-number'),
        pytest.param(UnicodeError, 'Upstream API is down', 'Upstream API is down', id='unicode-error'),
    ],
)
async def test_errors_with_different_urls_share_group(
    error_type: type[Exception], first_argument: str | int, expected_message: str
) -> None:
    """The same error raised with different URLs as its second argument is one group."""
    error_tracker = ErrorTracker(show_error_name=False, show_file_and_line_number=False)

    for number in range(20):
        await error_tracker.add(error_type(first_argument, f'https://example.com/{number}'))

    assert error_tracker.get_most_common_errors() == [(expected_message, 20)]


async def test_error_tracker_with_errors_chain() -> None:
    """Test error tracker with errors chain."""
    error_tracker = ErrorTracker(show_error_name=False, show_file_and_line_number=False, show_full_message=True)

    try:
        raise ZeroDivisionError('Zero division error')  # Errors raised on the same line
    except Exception as e:
        try:
            raise ValueError from e
        except Exception as e:
            await error_tracker.add(e)

    assert error_tracker.get_most_common_errors()[0][0] == 'Zero division error'


async def test_error_tracker_error_without_traceback() -> None:
    """Test that an exception with no traceback (never raised) is tracked without crashing."""
    error_tracker = ErrorTracker()

    # A freshly constructed exception has `__traceback__` set to None.
    await error_tracker.add(ValueError('Some value error'))

    assert error_tracker.total == 1
    assert error_tracker.unique_error_count == 1
    # With no traceback there is no file and line, so the group has just the name and message.
    assert error_tracker.get_most_common_errors()[0][0] == 'ValueError:Some value error'


async def test_reset_keeps_options() -> None:
    """Resetting the tracker forgets the errors and keeps its options."""
    error_tracker = ErrorTracker(show_error_name=False, save_error_snapshots=True)
    await error_tracker.add(ValueError('Some value error'))

    error_tracker.reset()
    assert error_tracker.total == 0

    # Without the error name in the group, two errors with the same message share one group.
    await error_tracker.add(ValueError('Some error'))
    await error_tracker.add(TypeError('Some error'))
    assert error_tracker.total == 2
    assert error_tracker.unique_error_count == 1


async def test_statistics_reset_keeps_error_snapshots(monkeypatch: pytest.MonkeyPatch) -> None:
    """Resetting the statistics forgets the errors and keeps saving error snapshots."""
    capture_snapshot = AsyncMock()
    monkeypatch.setattr(ErrorSnapshotter, 'capture_snapshot', capture_snapshot)
    statistics = Statistics.with_default_state(save_error_snapshots=True)
    await statistics.error_tracker.add(ValueError('Some value error'), context=Mock())

    await statistics.reset()
    await statistics.error_tracker.add(ValueError('Some value error'), context=Mock())

    assert statistics.error_tracker.total == 1
    assert capture_snapshot.await_count == 2
