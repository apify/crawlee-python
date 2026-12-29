from __future__ import annotations

from typing import Any

import pytest

from crawlee.browsers._utils import create_launch_error


@pytest.mark.parametrize(
    ('launch_options', 'is_at_home', 'expected_hints'),
    [
        pytest.param({}, False, {'--with-deps`'}, id='default'),
        pytest.param({'executable_path': '/a/chrome'}, False, {'executable path', '--with-deps`'}, id='custom-path'),
        pytest.param({'channel': 'chrome'}, False, {'--with-deps chrome`'}, id='channel'),
        pytest.param({}, True, {'apify/actor-python-playwright', '--with-deps`'}, id='apify-platform'),
    ],
)
def test_launch_error_hints(
    monkeypatch: pytest.MonkeyPatch, launch_options: dict[str, Any], expected_hints: set[str], *, is_at_home: bool
) -> None:
    """The message of a launch error has only the hints that apply."""
    if is_at_home:
        monkeypatch.setenv('APIFY_IS_AT_HOME', '1')
    else:
        monkeypatch.delenv('APIFY_IS_AT_HOME', raising=False)

    message = str(create_launch_error(launch_options))

    all_hints = {'executable path', 'apify/actor-python-playwright', '--with-deps`', '--with-deps chrome`'}
    assert {hint for hint in all_hints if hint in message} == expected_hints
