from __future__ import annotations

import errno
from datetime import UTC, datetime
from io import StringIO
from typing import TYPE_CHECKING, cast
from unittest.mock import AsyncMock, Mock, call

import pytest

from crawlee._utils import file as file_module
from crawlee._utils.file import (
    atomic_write,
    export_csv_to_stream,
    json_dumps,
    parse_content_type_charset,
    validate_subdirectory,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping
    from pathlib import Path

    from crawlee._types import JsonSerializable


async def test_json_dumps() -> None:
    assert await json_dumps({'key': 'value'}) == '{\n  "key": "value"\n}'
    assert await json_dumps(['one', 2, 3.0]) == '[\n  "one",\n  2,\n  3.0\n]'
    assert await json_dumps('string') == '"string"'
    assert await json_dumps(123) == '123'
    assert await json_dumps(datetime(2022, 1, 1, tzinfo=UTC)) == '"2022-01-01 00:00:00+00:00"'


async def async_iter(
    items: list[Mapping[str, JsonSerializable]],
) -> AsyncIterator[Mapping[str, JsonSerializable]]:
    for item in items:
        yield item


async def test_export_csv_to_stream_keeps_columns_aligned_for_heterogeneous_items() -> None:
    """Values must be written under their own header column even when items have different key orders/sets."""
    dst = StringIO()
    await export_csv_to_stream(
        async_iter(
            [
                {'name': 'Alice', 'age': 30},
                {'name': 'Bob', 'city': 'NYC', 'age': 25},
                {'age': 40, 'name': 'Carol'},
            ]
        ),
        dst,
        lineterminator='\n',
    )

    assert dst.getvalue() == 'name,age\nAlice,30\nBob,25\nCarol,40\n'


async def test_export_csv_to_stream_uses_dialect_line_terminator() -> None:
    """Rows end with the line terminator of the given dialect."""
    dst = StringIO()
    await export_csv_to_stream(async_iter([{'id': 1}]), dst, dialect='excel')

    assert dst.getvalue() == 'id\r\n1\r\n'


async def test_export_csv_to_stream_collects_all_keys_when_requested() -> None:
    """All item keys are included when key collection is enabled."""
    dst = StringIO()
    await export_csv_to_stream(
        async_iter([{'name': 'Alice', 'age': 30}, {'name': 'Bob', 'city': 'NYC', 'age': 25}]),
        dst,
        collect_all_keys=True,
        lineterminator='\n',
    )

    assert dst.getvalue() == 'name,age,city\nAlice,30,\nBob,25,NYC\n'


@pytest.mark.parametrize(
    'collect_all_keys',
    [
        pytest.param(False, id='header-from-first-item'),
        pytest.param(True, id='all-keys-collected'),
    ],
)
async def test_export_csv_to_stream_skips_empty_items(*, collect_all_keys: bool) -> None:
    """Empty mappings are skipped and neither define the header nor emit a blank row, in either column mode."""
    dst = StringIO()
    await export_csv_to_stream(
        async_iter([{}, {'id': 1, 'name': 'Item 1'}, {}, {'id': 2, 'name': 'Item 2'}]),
        dst,
        collect_all_keys=collect_all_keys,
        lineterminator='\n',
    )

    assert dst.getvalue() == 'id,name\n1,Item 1\n2,Item 2\n'


async def test_export_csv_to_stream_handles_empty_iterator() -> None:
    """An empty iterator produces no CSV content."""
    dst = StringIO()
    await export_csv_to_stream(async_iter([]), dst)

    assert dst.getvalue() == ''


@pytest.mark.parametrize(
    'items',
    [
        pytest.param([], id='no-items'),
        pytest.param([{}, {}], id='only-empty-items'),
    ],
)
async def test_export_csv_to_stream_collects_all_keys_without_writable_items(
    items: list[Mapping[str, JsonSerializable]],
) -> None:
    """Key collection produces no CSV content, not a bare header line, when there is nothing to write."""
    dst = StringIO()
    await export_csv_to_stream(async_iter(items), dst, collect_all_keys=True)

    assert dst.getvalue() == ''


async def test_export_csv_to_stream_writes_before_consuming_all_items() -> None:
    """The default export writes its header before requesting the second item."""
    dst = StringIO()

    async def items() -> AsyncIterator[Mapping[str, JsonSerializable]]:
        yield {'id': 1}
        assert dst.getvalue() == 'id\n1\n'
        yield {'id': 2}

    await export_csv_to_stream(items(), dst, lineterminator='\n')

    assert dst.getvalue() == 'id\n1\n2\n'


@pytest.mark.parametrize(
    'collect_all_keys',
    [
        pytest.param(False, id='header-from-first-item'),
        pytest.param(True, id='all-keys-collected'),
    ],
)
async def test_export_csv_to_stream_writes_nested_values_as_json(*, collect_all_keys: bool) -> None:
    """Only a dict or a list is written as JSON, in either column mode, and the item itself doesn't change."""
    dst = StringIO()
    item = {
        'price': {'amount': 1500, 'currency': 'K\u010d', 'old': None},
        'images': ['a.jpg', 'b.jpg'],
        'new': True,
        'note': None,
    }
    await export_csv_to_stream(async_iter([item]), dst, collect_all_keys=collect_all_keys, lineterminator='\n')

    assert dst.getvalue() == (
        'price,images,new,note\n'
        '"{""amount"":1500,""currency"":""K\u010d"",""old"":null}","[""a.jpg"",""b.jpg""]",True,\n'
    )
    assert item['images'] == ['a.jpg', 'b.jpg']


async def test_export_csv_to_stream_preserves_non_json_values() -> None:
    """A value JSON doesn't support is written in its `str()` form, also inside a dict or a list."""
    dst = StringIO()
    value = cast('JsonSerializable', datetime(2020, 1, 1, tzinfo=UTC))

    await export_csv_to_stream(
        async_iter([{'created_at': value, 'visits': [value]}]),
        dst,
        lineterminator='\n',
    )

    assert dst.getvalue() == 'created_at,visits\n2020-01-01 00:00:00+00:00,"[""2020-01-01 00:00:00+00:00""]"\n'


async def test_export_csv_to_stream_escapes_unpaired_surrogate_in_nested_value() -> None:
    """An unpaired surrogate in a dict or a list is escaped, so the CSV can be encoded as UTF-8."""
    dst = StringIO()
    await export_csv_to_stream(async_iter([{'tags': ['cut emoji \ud83d']}]), dst, lineterminator='\n')

    assert dst.getvalue() == 'tags\n"[""cut emoji \\ud83d""]"\n'


async def test_export_csv_to_stream_warns_about_dropped_keys(caplog: pytest.LogCaptureFixture) -> None:
    """Keys dropped because they are absent from the first item are reported once, naming every dropped key."""
    dst = StringIO()
    with caplog.at_level('WARNING', logger='crawlee._utils.file'):
        await export_csv_to_stream(
            async_iter([{'name': 'Alice'}, {'name': 'Bob', 'city': 'NYC'}, {'name': 'Carol', 'age': 40}]),
            dst,
            lineterminator='\n',
        )

    assert dst.getvalue() == 'name\nAlice\nBob\nCarol\n'
    assert len(caplog.records) == 1
    assert 'age, city' in caplog.records[0].message
    assert 'collect_all_keys=True' in caplog.records[0].message


async def test_export_csv_to_stream_warns_about_dropped_keys_that_are_not_strings(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Dropped keys are reported even when they are not strings, which a storage backend may hand over as pushed."""
    dst = StringIO()
    items = cast('list[Mapping[str, JsonSerializable]]', [{'name': 'Alice'}, {1: 'x', 'city': 'NYC'}])

    with caplog.at_level('WARNING', logger='crawlee._utils.file'):
        await export_csv_to_stream(async_iter(items), dst, lineterminator='\n')

    # The second item has no value for the only column, so its row holds a single empty field, written as '""' to
    # keep it distinguishable from a blank line.
    assert dst.getvalue() == 'name\nAlice\n""\n'
    assert len(caplog.records) == 1
    assert '1, city' in caplog.records[0].message


async def test_export_csv_to_stream_does_not_warn_when_nothing_is_dropped(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Collecting all keys drops nothing, so it must not warn even for items with differing key sets."""
    dst = StringIO()
    with caplog.at_level('WARNING', logger='crawlee._utils.file'):
        await export_csv_to_stream(
            async_iter([{'name': 'Alice'}, {'name': 'Bob', 'city': 'NYC'}]),
            dst,
            collect_all_keys=True,
            lineterminator='\n',
        )

    assert dst.getvalue() == 'name,city\nAlice,\nBob,NYC\n'
    assert caplog.records == []


@pytest.mark.parametrize(
    'collect_all_keys',
    [
        pytest.param(False, id='header-from-first-item'),
        pytest.param(True, id='all-keys-collected'),
    ],
)
async def test_export_csv_to_stream_rejects_invalid_writer_options_for_empty_iterator(
    *, collect_all_keys: bool
) -> None:
    """Writer options are validated up front, so a misconfigured export fails even when there is nothing to write."""
    # Match only the option name: the rest of the message is CPython's wording and it changed in 3.14.
    with pytest.raises(TypeError, match='"delimiter"'):
        await export_csv_to_stream(async_iter([]), StringIO(), delimiter='ab', collect_all_keys=collect_all_keys)


async def test_export_csv_to_stream_honors_restval() -> None:
    """`restval` fills the cells of columns an item does not contain."""
    dst = StringIO()
    await export_csv_to_stream(
        async_iter([{'name': 'Alice'}, {'name': 'Bob', 'city': 'NYC'}]),
        dst,
        collect_all_keys=True,
        restval='N/A',
        lineterminator='\n',
    )

    assert dst.getvalue() == 'name,city\nAlice,N/A\nBob,NYC\n'


async def test_export_csv_to_stream_honors_restval_without_collecting_all_keys() -> None:
    """`restval` also fills the cells of header columns a later item does not contain in the default column mode."""
    dst = StringIO()
    await export_csv_to_stream(
        async_iter([{'name': 'Alice', 'city': 'NYC'}, {'name': 'Bob'}]),
        dst,
        restval='N/A',
        lineterminator='\n',
    )

    assert dst.getvalue() == 'name,city\nAlice,NYC\nBob,N/A\n'


# Tests for validate_subdirectory (storage name/alias directory validation).


@pytest.mark.parametrize(
    'subdirectory',
    [
        pytest.param('my-store', id='simple'),
        pytest.param('store_with_underscores', id='underscores'),
        pytest.param('store.with.dots', id='dots'),
        pytest.param('__default__', id='reserved-default'),
    ],
)
def test_validate_subdirectory_accepts_safe_segments(tmp_path: Path, subdirectory: str) -> None:
    base_dir = tmp_path / 'key_value_stores'
    result = validate_subdirectory(base_dir, subdirectory)
    # The resolved path must be a direct child of the base directory.
    assert result.parent == base_dir


@pytest.mark.parametrize(
    'subdirectory',
    [
        pytest.param('../outside', id='parent-ref'),
        pytest.param('../../outside', id='deep-parent-ref'),
        pytest.param('..', id='bare-parent'),
        pytest.param('.', id='bare-current'),
        pytest.param('a/../../outside', id='mixed-parent-ref'),
        pytest.param('/etc/passwd', id='absolute-path'),
        pytest.param('', id='empty'),
        pytest.param('nested/inside', id='nested-path'),
        pytest.param('with/slash', id='with-slash'),
    ],
)
def test_validate_subdirectory_rejects_invalid_segments(tmp_path: Path, subdirectory: str) -> None:
    base_dir = tmp_path / 'key_value_stores'
    with pytest.raises(ValueError, match='Invalid storage name or alias'):
        validate_subdirectory(base_dir, subdirectory)


@pytest.mark.parametrize(
    ('content_type', 'expected'),
    [
        pytest.param('text/html; charset=windows-1250', 'windows-1250', id='plain'),
        pytest.param('text/html; charset="windows-1250"', 'windows-1250', id='quoted'),
        pytest.param('text/html;charset = windows-1250 ; foo=bar', 'windows-1250', id='spaces'),
        pytest.param('text/html; CHARSET=Windows-1250', 'Windows-1250', id='uppercase'),
        pytest.param('multipart/form-data; boundary="charset=foo"', None, id='inside-other-parameter'),
        pytest.param('text/html', None, id='missing'),
        pytest.param(None, None, id='no-header'),
    ],
)
def test_parse_content_type_charset(content_type: str | None, expected: str | None) -> None:
    """The charset parameter is read from a `Content-Type` header."""
    assert parse_content_type_charset(content_type) == expected


@pytest.mark.parametrize(
    ('error', 'platform'),
    [
        pytest.param(OSError(errno.EMFILE, 'Too many open files'), 'linux', id='too-many-open-files'),
        pytest.param(OSError(errno.ENFILE, 'Too many open files in system'), 'linux', id='too-many-files-in-system'),
        pytest.param(TimeoutError(errno.ETIMEDOUT, 'Connection timed out'), 'linux', id='timeout'),
        pytest.param(PermissionError(errno.EACCES, 'Permission denied'), 'win32', id='windows-file-in-use'),
    ],
)
async def test_atomic_write_retries_transient(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, error: OSError, platform: str
) -> None:
    """Test that a write that fails with a transient error is logged and tried again after a pause."""
    write_file = Mock(side_effect=[error, None])
    sleep = AsyncMock()
    monkeypatch.setattr(file_module, '_write_file', write_file)
    monkeypatch.setattr(file_module, '_retry_sleep', sleep)
    monkeypatch.setattr(file_module, 'sys', Mock(platform=platform))
    path = tmp_path / 'file.json'

    with caplog.at_level('DEBUG', logger=file_module.logger.name):
        await atomic_write(path, 'data')

    assert write_file.call_count == 2
    sleep.assert_awaited_once_with(0.5)
    messages = [record.getMessage() for record in caplog.records if record.name == file_module.logger.name]
    assert messages == [f'Writing {path}: attempt 1/3 failed. Retrying in 0.50 seconds.']


async def test_atomic_write_stops_retrying(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a write that keeps failing with a transient error raises after 3 attempts."""
    write_file = Mock(side_effect=OSError(errno.EMFILE, 'Too many open files'))
    sleep = AsyncMock()
    monkeypatch.setattr(file_module, '_write_file', write_file)
    monkeypatch.setattr(file_module, '_retry_sleep', sleep)

    with pytest.raises(OSError, match='Too many open files'):
        await atomic_write(tmp_path / 'file.json', 'data')

    assert write_file.call_count == 3
    assert sleep.await_args_list == [call(0.5), call(1.0)]


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(OSError(errno.ENOSPC, 'No space left on device'), id='no-space'),
        pytest.param(PermissionError(errno.EACCES, 'Permission denied'), id='permission-denied'),
        pytest.param(FileNotFoundError(errno.ENOENT, 'No such file or directory'), id='missing-directory'),
    ],
)
async def test_atomic_write_raises_permanent(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: OSError) -> None:
    """Test that any other write error, such as a denied permission outside Windows, raises at once."""
    write_file = Mock(side_effect=error)
    sleep = AsyncMock()
    monkeypatch.setattr(file_module, '_write_file', write_file)
    monkeypatch.setattr(file_module, '_retry_sleep', sleep)
    monkeypatch.setattr(file_module, 'sys', Mock(platform='linux'))

    with pytest.raises(type(error)):
        await atomic_write(tmp_path / 'file.json', 'data')

    assert write_file.call_count == 1
    sleep.assert_not_awaited()
