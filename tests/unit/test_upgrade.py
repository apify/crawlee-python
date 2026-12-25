from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from typer.testing import CliRunner

import crawlee._cli
from crawlee._upgrade import UPGRADE_GUIDES, UpgradeError, create_upgrade_prompt, detect_project_major

if TYPE_CHECKING:
    from pathlib import Path

runner = CliRunner()


@pytest.mark.parametrize(
    ('dependency', 'expected_major'),
    [
        pytest.param('crawlee>=1.4.0', 1, id='lower bound'),
        pytest.param('crawlee[playwright,cli]>=1.0,<3', 1, id='extras and upper bound'),
        pytest.param('crawlee==0.6.12', 0, id='pinned'),
        pytest.param('crawlee~=2.0', 2, id='compatible release'),
        pytest.param('crawlee==1.*', 1, id='wildcard'),
        pytest.param('Crawlee >= 1.2 ; python_version >= "3.11"', 1, id='marker and spacing'),
    ],
)
def test_detect_major_from_pyproject_dependencies(tmp_path: Path, dependency: str, expected_major: int) -> None:
    (tmp_path / 'pyproject.toml').write_text(f'[project]\nname = "app"\ndependencies = [{dependency!r}]\n')

    assert detect_project_major(tmp_path) == expected_major


def test_detect_major_from_optional_dependencies_and_groups(tmp_path: Path) -> None:
    (tmp_path / 'pyproject.toml').write_text(
        '[project]\nname = "app"\ndependencies = ["httpx"]\n'
        '[project.optional-dependencies]\nscraping = ["crawlee[parsel]>=1.1"]\n'
        '[dependency-groups]\ndev = ["crawlee[cli]>=1.3", {include-group = "test"}]\ntest = ["pytest"]\n'
    )

    assert detect_project_major(tmp_path) == 1


@pytest.mark.parametrize('version', ['"^1.2"', '{ version = "^1.2", extras = ["playwright"] }', '"1.2.0"'])
def test_detect_major_from_poetry(tmp_path: Path, version: str) -> None:
    (tmp_path / 'pyproject.toml').write_text(f'[tool.poetry.dependencies]\npython = "^3.11"\ncrawlee = {version}\n')

    assert detect_project_major(tmp_path) == 1


def test_detect_major_from_requirements_in_a_parent_directory(tmp_path: Path) -> None:
    (tmp_path / 'requirements.txt').write_text('# scraping\nhttpx\ncrawlee[beautifulsoup]>=1.0.0  # crawler\n')
    nested = tmp_path / 'src' / 'app'
    nested.mkdir(parents=True)

    assert detect_project_major(nested) == 1


def test_similarly_named_packages_are_ignored(tmp_path: Path) -> None:
    (tmp_path / 'pyproject.toml').write_text(
        '[project]\nname = "app"\ndependencies = ["crawlee-extras>=5.0", "crawlee>=1.0"]\n'
    )

    assert detect_project_major(tmp_path) == 1


@pytest.mark.parametrize(
    ('files', 'message'),
    [
        pytest.param({}, 'No pyproject.toml or requirements file found', id='no project'),
        pytest.param({'requirements.txt': 'httpx\n'}, 'No Crawlee dependency found', id='no crawlee'),
        pytest.param({'requirements.txt': 'crawlee<2\n'}, 'sets no lower bound', id='no lower bound'),
        pytest.param({'requirements.txt': 'crawlee\n'}, 'sets no lower bound', id='unpinned'),
        pytest.param(
            {'requirements.txt': 'crawlee>=1.0\n', 'requirements-dev.txt': 'crawlee>=2.0\n'},
            r'different majors \(1, 2\)',
            id='different majors',
        ),
    ],
)
def test_detect_major_errors(tmp_path: Path, files: dict[str, str], message: str) -> None:
    project = tmp_path / 'project'
    project.mkdir()
    for name, content in files.items():
        (project / name).write_text(content)

    with pytest.raises(UpgradeError, match=message):
        # The project has no parent with a manifest when it has none of its own, as `tmp_path` has none.
        detect_project_major(project)


def test_prompt_upgrades_one_major_at_a_time(tmp_path: Path) -> None:
    prompt = create_upgrade_prompt(from_major=0, to_major=2, cwd=tmp_path)

    assert prompt.startswith('# Crawlee for Python upgrade plan: v0 to v2')
    assert '1. Upgrade v0 to v1, then verify before continuing.' in prompt
    assert '2. Upgrade v1 to v2, then verify before continuing.' in prompt
    assert f'- v0 to v1: {UPGRADE_GUIDES[1]}' in prompt
    assert f'- v1 to v2: {UPGRADE_GUIDES[2]}' in prompt
    assert prompt.index('v0 to v1:') < prompt.index('v1 to v2:')


def test_prompt_defaults_to_the_project_major_and_the_newest_guide(tmp_path: Path) -> None:
    (tmp_path / 'requirements.txt').write_text(f'crawlee>={max(UPGRADE_GUIDES) - 1}.0\n')

    prompt = create_upgrade_prompt(cwd=tmp_path)

    newest = max(UPGRADE_GUIDES)
    assert prompt.startswith(f'# Crawlee for Python upgrade plan: v{newest - 1} to v{newest}')
    assert f'v{newest - 2} to v{newest - 1}' not in prompt


def test_prompt_assumes_code_is_unmigrated_when_dependencies_are_on_the_target(tmp_path: Path) -> None:
    newest = max(UPGRADE_GUIDES)
    (tmp_path / 'requirements.txt').write_text(f'crawlee>={newest}.0\n')

    prompt = create_upgrade_prompt(cwd=tmp_path)

    assert prompt.startswith(f'# Crawlee for Python upgrade plan: v{newest - 1} to v{newest}')


@pytest.mark.parametrize(
    ('from_major', 'to_major', 'message'),
    [
        pytest.param(2, 2, 'the target must be newer', id='same major'),
        pytest.param(2, 1, 'the target must be newer', id='downgrade'),
        pytest.param(None, None, 'No Crawlee dependency found', id='no dependency'),
        pytest.param(1, max(UPGRADE_GUIDES) + 1, 'No upgrading guide from', id='unknown target'),
    ],
)
def test_prompt_errors(tmp_path: Path, from_major: int | None, to_major: int | None, message: str) -> None:
    (tmp_path / 'requirements.txt').write_text('httpx\n')

    with pytest.raises(UpgradeError, match=message):
        create_upgrade_prompt(from_major=from_major, to_major=to_major, cwd=tmp_path)


def test_cli_prints_the_prompt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / 'pyproject.toml').write_text('[project]\nname = "app"\ndependencies = ["crawlee>=1.0"]\n')
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(crawlee._cli.cli, ['upgrade', '--to', '2'])

    assert result.exit_code == 0
    assert result.output.startswith('# Crawlee for Python upgrade plan: v1 to v2')


def test_cli_reports_errors_without_a_traceback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(crawlee._cli.cli, ['upgrade', '--from', '2', '--to', '1'])

    assert result.exit_code == 1
    assert 'Cannot upgrade from v2 to v1; the target must be newer.' in result.output
    assert result.exception is None or isinstance(result.exception, SystemExit)
