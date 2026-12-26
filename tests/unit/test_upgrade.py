from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from typer.testing import CliRunner

import crawlee._cli
from crawlee._upgrade import UPGRADE_GUIDES, V0X_GUIDE, UpgradeError, create_upgrade_prompt, detect_project_version

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

runner = CliRunner()


@pytest.fixture(autouse=True)
def _no_active_virtual_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv('VIRTUAL_ENV', raising=False)


def _write_files(directory: Path, files: Mapping[str, str | bytes]) -> None:
    for name, content in files.items():
        path = directory / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            path.write_bytes(content)
        else:
            path.write_text(content, encoding='utf-8')


@pytest.mark.parametrize(
    ('dependency', 'expected_major'),
    [
        pytest.param('crawlee>=1.4.0', 1, id='lower-bound'),
        pytest.param('crawlee[playwright,cli]>=1.0,<3', 1, id='extras-and-upper-bound'),
        pytest.param('crawlee==0.6.12', 0, id='pinned'),
        pytest.param('crawlee~=2.0', 2, id='compatible-release'),
        pytest.param('crawlee==1.*', 1, id='wildcard'),
        pytest.param('Crawlee >= 1.2 ; python_version >= "3.11"', 1, id='marker-and-spacing'),
        pytest.param('crawlee[parsel] (>=1.11.9,<2.0.0)', 1, id='poetry-add-parentheses'),
    ],
)
def test_detect_major_from_pyproject_dependencies(tmp_path: Path, dependency: str, expected_major: int) -> None:
    """The major comes from a PEP 508 dependency in `[project]`, whatever form its version specifier takes."""
    _write_files(tmp_path, {'pyproject.toml': f'[project]\nname = "app"\ndependencies = [{dependency!r}]\n'})

    assert detect_project_version(tmp_path).major == expected_major


@pytest.mark.parametrize(
    'section',
    [
        pytest.param(
            '[project.optional-dependencies]\nscraping = ["crawlee[parsel]>=1.1"]\n', id='optional-dependencies'
        ),
        pytest.param(
            '[dependency-groups]\ndev = ["crawlee[cli]>=1.3", {include-group = "test"}]\ntest = ["pytest"]\n',
            id='dependency-groups',
        ),
    ],
)
def test_detect_major_from_optional_dependencies_and_groups(tmp_path: Path, section: str) -> None:
    """Optional dependencies and dependency groups count as declared dependencies, each on its own."""
    _write_files(tmp_path, {'pyproject.toml': f'[project]\nname = "app"\ndependencies = ["httpx"]\n{section}'})

    assert detect_project_version(tmp_path).major == 1


@pytest.mark.parametrize(
    'version',
    [
        pytest.param('"^1.2"', id='caret'),
        pytest.param('{ version = "^1.2", extras = ["playwright"] }', id='table'),
        pytest.param('"1.2.0"', id='bare-version'),
        pytest.param(
            '[{ version = "^1.2", python = "<3.13" }, { version = "^1.4", python = ">=3.13" }]',
            id='list-of-constraints',
        ),
    ],
)
def test_detect_major_from_poetry(tmp_path: Path, version: str) -> None:
    """Every form of a Poetry dependency gives its major."""
    _write_files(tmp_path, {'pyproject.toml': f'[tool.poetry.dependencies]\npython = "^3.11"\ncrawlee = {version}\n'})

    assert detect_project_version(tmp_path).major == 1


def test_detect_major_from_requirements_in_a_parent_directory(tmp_path: Path) -> None:
    """The nearest parent with a requirements file is the project, and comments and options are skipped."""
    _write_files(
        tmp_path,
        {'requirements.txt': '# scraping\n-r base.txt\nhttpx\ncrawlee[beautifulsoup]>=1.0.0  # crawler\n'},
    )
    nested = tmp_path / 'src' / 'app'
    nested.mkdir(parents=True)

    assert detect_project_version(nested).major == 1


@pytest.mark.parametrize(
    'files',
    [
        pytest.param(
            {
                'requirements.txt': 'crawlee==1.11.9 \\\n    --hash=sha256:aaaa \\\n    --hash=sha256:bbbb\n'
                'httpx==0.28.1 \\\n    --hash=sha256:cccc\n'
            },
            id='hashes',
        ),
        pytest.param({'requirements.txt': 'httpx==0.28.1\ncrawlee==1.11.9 \\'}, id='backslash-at-the-end'),
        pytest.param(
            {
                'pyproject.toml': '[project]\nname = "app"\ndependencies = ["crawlee==1.11.9"]\n',
                'requirements.txt': 'crawlee==1.11.9 \\\n    --hash=sha256:aaaa\n',
            },
            id='hashes-next-to-a-pinned-pyproject',
        ),
    ],
)
def test_detect_version_from_requirements_with_continuations(tmp_path: Path, files: dict[str, str]) -> None:
    """A requirement continued with a backslash, as in a file with hashes, is read as one line."""
    _write_files(tmp_path, files)

    assert detect_project_version(tmp_path).version == '1.11.9'


def test_an_unreadable_specifier_is_skipped_when_another_pins_the_version(tmp_path: Path) -> None:
    """A specifier the CLI can't read only fails the command when nothing else gives the version."""
    _write_files(
        tmp_path,
        {
            'pyproject.toml': '[project]\nname = "app"\ndependencies = ["crawlee==1.11.9"]\n',
            'requirements.txt': 'crawlee>=one\n',
        },
    )

    assert detect_project_version(tmp_path).version == '1.11.9'

    (tmp_path / 'pyproject.toml').unlink()
    with pytest.raises(UpgradeError, match='Cannot read the Crawlee version from ">=one"'):
        detect_project_version(tmp_path)


_ROOT_LOCK = 'version = 1\n[[package]]\nname = "crawlee"\nversion = "1.11.9"\n'


def _workspace_root(members: str = '"packages/*"') -> str:
    return f'[project]\nname = "root"\n[tool.uv.workspace]\nmembers = [{members}]\nexclude = ["packages/legacy"]\n'


@pytest.mark.parametrize(
    ('dependency', 'environment'),
    [
        pytest.param('crawlee>=0.6.0', {'uv.lock': _ROOT_LOCK}, id='lock'),
        pytest.param(
            'crawlee', {'.venv/lib/python3.13/site-packages/crawlee-1.11.9.dist-info/METADATA': ''}, id='venv'
        ),
    ],
)
@pytest.mark.parametrize(
    'members',
    [
        pytest.param('"packages/*"', id='glob'),
        pytest.param('"./packages/*"', id='leading-dot-slash'),
        pytest.param('"packages/*/"', id='trailing-slash'),
        pytest.param('"packages/app"', id='exact-path'),
    ],
)
def test_a_uv_workspace_member_uses_the_lockfile_and_venv_of_the_root(
    tmp_path: Path, dependency: str, environment: dict[str, str], members: str
) -> None:
    """In a uv workspace, the lockfile and the virtual environment are in the workspace root."""
    _write_files(
        tmp_path,
        {
            'pyproject.toml': _workspace_root(members),
            'packages/app/pyproject.toml': f'[project]\nname = "app"\ndependencies = [{dependency!r}]\n',
            **environment,
        },
    )

    detected = detect_project_version(tmp_path / 'packages' / 'app')

    assert detected.major == 1
    assert detected.version == '1.11.9'


@pytest.mark.parametrize(
    'project',
    [
        pytest.param('packages/legacy', id='excluded'),
        pytest.param('tools/script', id='not-in-members'),
        pytest.param('packages/app/demo', id='nested-below-a-member'),
    ],
)
def test_a_project_that_is_not_a_uv_workspace_member_does_not_use_the_root_lockfile(
    tmp_path: Path, project: str
) -> None:
    """Only a member shares the root lockfile. `*` doesn't match `/`, so a project below a member isn't one."""
    _write_files(
        tmp_path,
        {
            'pyproject.toml': _workspace_root(),
            'uv.lock': _ROOT_LOCK,
            'packages/app/pyproject.toml': '[project]\nname = "app"\ndependencies = ["crawlee"]\n',
            f'{project}/pyproject.toml': '[project]\nname = "other"\ndependencies = ["crawlee==0.6.12"]\n',
        },
    )

    assert detect_project_version(tmp_path / project).version == '0.6.12'


@pytest.mark.parametrize(
    'content',
    [
        pytest.param('crawlee==1.11.9\n'.encode('utf-16'), id='utf-16'),
        pytest.param('\ufeffcrawlee==1.11.9\n'.encode(), id='utf-8-bom'),
    ],
)
def test_detect_major_from_requirements_with_a_bom(tmp_path: Path, content: bytes) -> None:
    """A requirements file in UTF-16, as PowerShell 5 writes it, or in UTF-8 with a BOM is read."""
    _write_files(tmp_path, {'requirements.txt': content})

    assert detect_project_version(tmp_path).major == 1


def test_similarly_named_packages_are_ignored(tmp_path: Path) -> None:
    """A package whose name starts with `crawlee` isn't taken for Crawlee."""
    _write_files(
        tmp_path,
        {'pyproject.toml': '[project]\nname = "app"\ndependencies = ["crawlee-extras>=5.0", "crawlee>=1.0"]\n'},
    )

    assert detect_project_version(tmp_path).major == 1


@pytest.mark.parametrize(
    'files',
    [
        pytest.param(
            {
                'pyproject.toml': '[project]\nname = "app"\ndependencies = ["crawlee>=0.6.0"]\n',
                'uv.lock': 'version = 1\n[[package]]\nname = "crawlee"\nversion = "1.11.9"\n',
            },
            id='uv-lock-over-lower-bound',
        ),
        pytest.param(
            {
                'pyproject.toml': '[tool.poetry.dependencies]\ncrawlee = "*"\n',
                'poetry.lock': '[[package]]\nname = "crawlee"\nversion = "1.11.9"\n',
            },
            id='poetry-lock-for-unpinned',
        ),
        pytest.param(
            {
                'pyproject.toml': '[project]\nname = "app"\ndependencies = ["crawlee[playwright]"]\n',
                '.venv/lib/python3.13/site-packages/crawlee-1.11.9.dist-info/METADATA': '',
            },
            id='installed-for-unpinned',
        ),
        pytest.param(
            {
                'pyproject.toml': '[project]\nname = "app"\ndependencies = ["crawlee[playwright]"]\n',
                'requirements.txt': 'crawlee==1.11.9\n',
            },
            id='pinned-requirements-for-unpinned-pyproject',
        ),
    ],
)
def test_detect_version_prefers_the_version_the_project_uses(tmp_path: Path, files: dict[str, str]) -> None:
    """A lockfile, an installed package or a pinned version decides over a missing or loose specifier."""
    _write_files(tmp_path, files)

    detected = detect_project_version(tmp_path)

    assert detected.major == 1
    assert detected.version == '1.11.9'


def test_detect_version_uses_the_active_virtual_env_of_the_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An active virtual environment inside the project counts as the project's environment."""
    _write_files(
        tmp_path,
        {
            'pyproject.toml': '[project]\nname = "app"\ndependencies = ["crawlee"]\n',
            'env/Lib/site-packages/crawlee-1.2.0.dist-info/METADATA': '',
        },
    )
    monkeypatch.setenv('VIRTUAL_ENV', str(tmp_path / 'env'))

    assert detect_project_version(tmp_path).version == '1.2.0'


@pytest.mark.parametrize(
    ('files', 'message'),
    [
        pytest.param({}, 'No pyproject.toml or requirements file found', id='no-project'),
        pytest.param({'requirements.txt': 'httpx\n'}, 'No Crawlee dependency found', id='no-crawlee'),
        pytest.param({'requirements.txt': 'crawlee<2\n'}, 'has no version', id='no-lower-bound'),
        pytest.param({'requirements.txt': 'crawlee\n'}, 'has no version', id='unpinned'),
        pytest.param(
            {'requirements.txt': 'crawlee==1.0\n', 'requirements-dev.txt': 'crawlee==2.0\n'},
            'pinned Crawlee versions use different majors',
            id='different-pinned-majors',
        ),
        pytest.param({'pyproject.toml': '[project\n'}, 'Cannot parse', id='invalid-pyproject'),
        pytest.param({'requirements.txt': b'crawlee==1.0\n\xff\xfe\xfa'}, 'not UTF-8 or UTF-16', id='invalid-encoding'),
    ],
)
def test_detect_version_errors(tmp_path: Path, files: dict[str, str | bytes], message: str) -> None:
    """A project without a usable Crawlee version gives an error that asks for `--from`."""
    project = tmp_path / 'project'
    project.mkdir()
    _write_files(project, files)

    with pytest.raises(UpgradeError, match=message):
        detect_project_version(project)


def test_detect_version_takes_the_highest_lower_bound(tmp_path: Path) -> None:
    """All declared ranges apply together, so the highest lower bound decides."""
    _write_files(tmp_path, {'requirements.txt': 'crawlee>=0.6\n', 'requirements-dev.txt': 'crawlee>=1.2\n'})

    detected = detect_project_version(tmp_path)

    assert detected.major == 1
    assert detected.version is None


def test_prompt_upgrades_one_major_at_a_time(tmp_path: Path) -> None:
    """Each major gets its own step and guide, in order."""
    prompt = create_upgrade_prompt(from_major=1, to_major=2, cwd=tmp_path)

    assert prompt.startswith('# Crawlee for Python upgrade plan: v1 to v2')
    assert '1. Upgrade v1 to v2, then verify before continuing.' in prompt
    assert f'- v1 to v2: {UPGRADE_GUIDES[2]}' in prompt
    assert 'comes from the `--from` option' in prompt


def test_prompt_from_v0_includes_the_v0x_guide(tmp_path: Path) -> None:
    """A v0 project of unknown minor first goes to v0.6 with the v0.x guide, where the v1 guide starts."""
    prompt = create_upgrade_prompt(from_major=0, to_major=2, cwd=tmp_path)

    assert '1. Upgrade to v0.6 if the project is on an older v0 version' in prompt
    assert '2. Upgrade v0 to v1, then verify before continuing.' in prompt
    assert '3. Upgrade v1 to v2, then verify before continuing.' in prompt
    assert prompt.index(V0X_GUIDE) < prompt.index(UPGRADE_GUIDES[1]) < prompt.index(UPGRADE_GUIDES[2])


def test_prompt_skips_the_v0x_guide_from_v06(tmp_path: Path) -> None:
    """A project known to be on v0.6 or newer doesn't get the v0.x guide."""
    _write_files(tmp_path, {'requirements.txt': 'crawlee==0.6.12\n'})

    prompt = create_upgrade_prompt(to_major=1, cwd=tmp_path)

    assert V0X_GUIDE not in prompt
    assert 'crawlee 0.6.12 in' in prompt


def test_prompt_defaults_to_the_project_major_and_the_newest_guide(tmp_path: Path) -> None:
    """Without options, the prompt goes from the project's major to the newest major with a guide."""
    newest = max(UPGRADE_GUIDES)
    _write_files(tmp_path, {'requirements.txt': f'crawlee>={newest - 1}.0\n'})

    prompt = create_upgrade_prompt(cwd=tmp_path)

    assert prompt.startswith(f'# Crawlee for Python upgrade plan: v{newest - 1} to v{newest}')
    assert f'v{newest - 2} to v{newest - 1}' not in prompt
    assert 'the lower bound of' in prompt


def test_prompt_assumes_code_is_unmigrated_when_dependencies_are_on_the_target(tmp_path: Path) -> None:
    """Dependencies already on the target don't show the code was migrated, so the prompt starts one major lower."""
    newest = max(UPGRADE_GUIDES)
    _write_files(tmp_path, {'requirements.txt': f'crawlee>={newest}.0\n'})

    prompt = create_upgrade_prompt(cwd=tmp_path)

    assert prompt.startswith(f'# Crawlee for Python upgrade plan: v{newest - 1} to v{newest}')
    assert 'assumes it was not' in prompt


@pytest.mark.parametrize(
    ('from_major', 'to_major', 'message'),
    [
        pytest.param(2, 2, 'the target must be newer', id='same-major'),
        pytest.param(2, 1, 'the target must be newer', id='downgrade'),
        pytest.param(None, None, 'No Crawlee dependency found', id='no-dependency'),
        pytest.param(1, max(UPGRADE_GUIDES) + 1, 'No upgrading guide from', id='unknown-target'),
    ],
)
def test_prompt_errors(tmp_path: Path, from_major: int | None, to_major: int | None, message: str) -> None:
    """Options that can't make an upgrade plan give an error."""
    _write_files(tmp_path, {'requirements.txt': 'httpx\n'})

    with pytest.raises(UpgradeError, match=message):
        create_upgrade_prompt(from_major=from_major, to_major=to_major, cwd=tmp_path)


def test_cli_prints_the_prompt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`crawlee upgrade` prints the prompt for the project in the current directory."""
    _write_files(tmp_path, {'pyproject.toml': '[project]\nname = "app"\ndependencies = ["crawlee>=1.0"]\n'})
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(crawlee._cli.cli, ['upgrade', '--to', '2'])

    assert result.exit_code == 0
    assert result.output.startswith('# Crawlee for Python upgrade plan: v1 to v2')


@pytest.mark.parametrize(
    ('arguments', 'files', 'message'),
    [
        pytest.param(['--from', '2', '--to', '1'], {}, 'the target must be newer', id='invalid-options'),
        pytest.param([], {'pyproject.toml': '[project\n'}, 'Cannot parse', id='invalid-pyproject'),
    ],
)
def test_cli_reports_errors_without_a_traceback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, arguments: list[str], files: dict[str, str], message: str
) -> None:
    """An error ends the command with exit code 1 and a message instead of a traceback."""
    _write_files(tmp_path, files)
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(crawlee._cli.cli, ['upgrade', *arguments])

    assert result.exit_code == 1
    assert message in result.output
    assert result.exception is None or isinstance(result.exception, SystemExit)
