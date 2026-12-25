from __future__ import annotations

import subprocess
import sys

import pytest


@pytest.mark.parametrize(
    'module',
    [
        pytest.param('crawlee.utils', id='utils-first'),
        pytest.param('crawlee.crawlers', id='crawlers-first'),
    ],
)
def test_imports_in_a_clean_process(module: str) -> None:
    """The module can be imported before or after the crawlers without a circular import."""
    code = f'import {module}; import crawlee.crawlers; from crawlee.utils import RobotsTxtFile'
    subprocess.run([sys.executable, '-c', code], check=True, timeout=60)  # noqa: S603
