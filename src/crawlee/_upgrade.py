"""Build the AI migration prompt printed by `crawlee upgrade`."""

from __future__ import annotations

import os
import re
import tomllib
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

UPGRADE_GUIDES: dict[int, str] = {
    1: 'https://crawlee.dev/python/docs/upgrading/upgrading-to-v1.md',
    2: 'https://crawlee.dev/python/docs/upgrading/upgrading-to-v2.md',
}
"""The published upgrading guide for each major version, keyed by the major it upgrades to."""

V0X_GUIDE = 'https://crawlee.dev/python/docs/upgrading/upgrading-to-v0x.md'
"""The guide for the breaking changes between v0 versions, up to v0.6 where the v1 guide starts."""

_LOCKFILES = ('uv.lock', 'poetry.lock', 'pdm.lock')
_VENV_DIRECTORIES = ('.venv', 'venv')
_SITE_PACKAGES_PATTERNS = ('lib/python*/site-packages/crawlee-*.dist-info', 'Lib/site-packages/crawlee-*.dist-info')
_REQUIREMENT_RE = re.compile(r'^\s*(?P<name>[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?)\s*(?:\[[^\]]*\])?(?P<rest>.*)$')
_CLAUSE_RE = re.compile(r'^(?P<operator>===|==|~=|>=|>|<=|<|!=|\^|~)?\s*v?(?P<version>\d+(?:\.[0-9A-Za-z*+!-]+)*)$')
_REQUIREMENTS_LINE_END_RE = re.compile(r'(?:^|\s)(?:#|-)')
_LOWER_BOUND_OPERATORS = {'===', '==', '~=', '>=', '>', '^', '~', None}
_EXACT_OPERATORS = {'===', '==', None}


class UpgradeError(Exception):
    """The upgrade prompt can't be built from the given options or the project."""


@dataclass(frozen=True)
class ProjectVersion:
    """The Crawlee version a project uses, as far as the CLI can tell."""

    major: int
    """The major version."""

    version: str | None
    """The full version, when the project fixes one."""

    source: str
    """Where the CLI found the version, for the prompt."""


@dataclass(frozen=True)
class _Declared:
    specifier: str
    source: str


def _is_crawlee(name: str) -> bool:
    return re.sub(r'[-_.]+', '-', name).lower() == 'crawlee'


def _major(version: str, source: str) -> int:
    match = re.match(r'\d+', version)
    if match is None:
        raise UpgradeError(f'Cannot read the Crawlee version "{version}" in {source}. Specify --from <major>.')
    return int(match[0])


def _crawlee_specifier(requirement: str) -> str | None:
    """Return the version specifier of a PEP 508 requirement on `crawlee`, or `None` for any other package."""
    match = _REQUIREMENT_RE.match(requirement.split(';', 1)[0])
    if match is None or not _is_crawlee(match['name']):
        return None
    rest = match['rest'].strip()
    if rest.startswith('@'):
        return ''
    return rest.strip('() \t')


def _read_text(path: Path) -> str:
    """Read a text file in UTF-8, with or without a BOM, or in UTF-16 with a BOM."""
    data = path.read_bytes()
    encoding = 'utf-16' if data.startswith((b'\xff\xfe', b'\xfe\xff')) else 'utf-8-sig'
    try:
        return data.decode(encoding)
    except UnicodeDecodeError as exc:
        raise UpgradeError(f'Cannot read {path}, as it is not UTF-8 or UTF-16 text. Specify --from <major>.') from exc


def _read_toml(path: Path) -> dict[str, Any]:
    try:
        return tomllib.loads(_read_text(path))
    except tomllib.TOMLDecodeError as exc:
        raise UpgradeError(f'Cannot parse {path}: {exc}. Fix the file or specify --from <major>.') from exc


def _bounds(declared: _Declared) -> tuple[int | None, str | None]:
    """Return the major of the lowest version a specifier allows, and the version it pins if it pins one."""
    lower_majors = []
    exact = None
    for raw_clause in declared.specifier.split(','):
        clause = raw_clause.strip()
        if clause in {'', '*'}:
            continue
        match = _CLAUSE_RE.match(clause)
        if match is None:
            raise UpgradeError(
                f'Cannot read the Crawlee version from "{clause}" in {declared.source}. Specify --from <major>.'
            )
        if match['operator'] in _LOWER_BOUND_OPERATORS:
            lower_majors.append(_major(match['version'], declared.source))
        if match['operator'] in _EXACT_OPERATORS and '*' not in match['version']:
            exact = match['version']
    return (max(lower_majors) if lower_majors else None), exact


def _requirements_from_list(requirements: Any, source: str) -> list[_Declared]:
    if not isinstance(requirements, list):
        return []
    specifiers = [_crawlee_specifier(requirement) for requirement in requirements if isinstance(requirement, str)]
    return [_Declared(specifier, source) for specifier in specifiers if specifier is not None]


def _poetry_versions(value: Any) -> list[str]:
    """Return the version constraints of a Poetry dependency, which can be a string, a table or a list of tables."""
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        return [str(value.get('version', ''))]
    if isinstance(value, list):
        return [version for item in value for version in _poetry_versions(item)]
    return []


def _pyproject_declared(path: Path) -> list[_Declared]:
    """Return the `crawlee` dependencies declared in a `pyproject.toml`."""
    data = _read_toml(path)
    source = str(path)

    project = data.get('project', {})
    declared = _requirements_from_list(project.get('dependencies'), source)
    for group in project.get('optional-dependencies', {}).values():
        declared += _requirements_from_list(group, source)
    for group in data.get('dependency-groups', {}).values():
        declared += _requirements_from_list(group, source)

    poetry = data.get('tool', {}).get('poetry', {})
    tables = [poetry.get('dependencies', {})]
    tables += [group.get('dependencies', {}) for group in poetry.get('group', {}).values()]
    for table in tables:
        for name, value in table.items():
            if _is_crawlee(name):
                declared += [_Declared(version, source) for version in _poetry_versions(value)]

    return declared


def _requirements_txt_declared(path: Path) -> list[_Declared]:
    """Return the `crawlee` requirements listed in a requirements file, without comments and options.

    A line that ends with a backslash continues on the next one, as in the `--hash` lines of `uv export` or
    `pip-compile --generate-hashes`.
    """
    text = re.sub(r'\\[ \t]*\r?\n', ' ', _read_text(path))
    lines = [line.rstrip().removesuffix('\\') for line in text.splitlines()]
    requirements = [_REQUIREMENTS_LINE_END_RE.split(line, maxsplit=1)[0] for line in lines]
    return _requirements_from_list([requirement for requirement in requirements if requirement.strip()], str(path))


def _uv_workspace_root(directory: Path) -> Path | None:
    """Return the root of the uv workspace that `directory` is a member of, if it is one."""
    for parent in directory.parents:
        pyproject = parent / 'pyproject.toml'
        if not pyproject.is_file():
            continue
        try:
            workspace = _read_toml(pyproject).get('tool', {}).get('uv', {}).get('workspace')
        except UpgradeError:
            # A parent outside the project that can't be parsed doesn't decide anything.
            continue
        if not isinstance(workspace, dict):
            continue
        project = directory.resolve()
        members = _workspace_directories(parent, workspace.get('members'))
        excluded = _workspace_directories(parent, workspace.get('exclude'))
        return parent if project in members and project not in excluded else None
    return None


def _workspace_directories(root: Path, globs: Any) -> set[Path]:
    """Return the directories that the `members` or `exclude` globs of a uv workspace match.

    Like uv, the globs are expanded on disk relative to the root, so `*` doesn't match `/`, and a leading `./` or a
    trailing `/` doesn't change the match.
    """
    if not isinstance(globs, list):
        return set()
    directories = set()
    for glob in globs:
        if not isinstance(glob, str):
            continue
        pattern = PurePosixPath(glob).as_posix()
        if pattern == '.':
            directories.add(root.resolve())
            continue
        if pattern.startswith(('/', '../')) or '/../' in pattern:
            continue
        directories.update(path.resolve() for path in root.glob(pattern) if path.is_dir())
    return directories


def _environment_directories(directory: Path) -> list[Path]:
    """Return the directories that hold the lockfile and virtual environment of the project in `directory`.

    A uv workspace member shares the lockfile and environment of the workspace root.
    """
    root = _uv_workspace_root(directory)
    return [directory] if root is None else [directory, root]


def _locked_versions(directory: Path) -> list[tuple[str, str]]:
    """Return the `crawlee` versions in the lockfiles of a directory, each with its lockfile."""
    versions = []
    for name in _LOCKFILES:
        path = directory / name
        if not path.is_file():
            continue
        versions.extend(
            (str(package['version']), str(path))
            for package in _read_toml(path).get('package', [])
            if isinstance(package, dict) and _is_crawlee(str(package.get('name', ''))) and package.get('version')
        )
    return versions


def _installed_versions(directory: Path) -> list[tuple[str, str]]:
    """Return the `crawlee` versions installed in the virtual environments of the project, each with its location."""
    environments = [directory / name for name in _VENV_DIRECTORIES]
    active = os.environ.get('VIRTUAL_ENV')
    if active and Path(active).resolve().is_relative_to(directory.resolve()):
        environments.append(Path(active))

    versions = []
    for environment in dict.fromkeys(environments):
        for pattern in _SITE_PACKAGES_PATTERNS:
            for dist_info in environment.glob(pattern):
                version = dist_info.name.removeprefix('crawlee-').removesuffix('.dist-info')
                versions.append((version, str(environment)))
    return versions


def _single_major(versions: list[tuple[str, str]], kind: str) -> ProjectVersion:
    majors = {_major(version, source) for version, source in versions}
    if len(majors) > 1:
        found = ', '.join(f'{version} in {source}' for version, source in versions)
        raise UpgradeError(f'The {kind} Crawlee versions use different majors ({found}). Specify --from <major>.')
    version, source = versions[0]
    return ProjectVersion(majors.pop(), version, f'crawlee {version} in {source}')


def _version_in(directory: Path) -> ProjectVersion:
    """Return the Crawlee version of the project in `directory`.

    A lockfile comes first, then the project's virtual environment, since the declared dependencies often allow
    several majors or don't name a version. Both are also looked for in the root of a uv workspace the project is a
    member of. Of the declared dependencies, a pinned version comes before the lower bound of a range.
    """
    environment_directories = _environment_directories(directory)
    for environment_directory in environment_directories:
        if locked := _locked_versions(environment_directory):
            return _single_major(locked, 'locked')
    for environment_directory in environment_directories:
        if installed := _installed_versions(environment_directory):
            return _single_major(installed, 'installed')

    pyproject = directory / 'pyproject.toml'
    declared = _pyproject_declared(pyproject) if pyproject.is_file() else []
    for path in sorted(directory.glob('requirements*.txt')):
        declared += _requirements_txt_declared(path)
    if not declared:
        raise UpgradeError(f'No Crawlee dependency found in {directory}. Run in the project or specify --from <major>.')

    # A specifier the CLI can't read only fails the command when no other declaration gives the version.
    bounds = []
    unreadable: UpgradeError | None = None
    for item in declared:
        try:
            bounds.append((item, *_bounds(item)))
        except UpgradeError as exc:
            unreadable = unreadable or exc
    if pinned := [(exact, item.source) for item, _, exact in bounds if exact is not None]:
        return _single_major(pinned, 'pinned')

    lower = [(major, item) for item, major, _ in bounds if major is not None]
    if not lower and unreadable is not None:
        raise unreadable
    if not lower:
        raise UpgradeError(
            f'Cannot tell which Crawlee version the project in {directory} uses. Its Crawlee dependency has no '
            'version, and no lockfile or virtual environment of the project has Crawlee. '
            'Install the dependencies or specify --from <major>.'
        )
    major, item = max(lower, key=lambda entry: entry[0])
    return ProjectVersion(major, None, f'the lower bound of "{item.specifier}" in {item.source}')


def detect_project_version(start: Path) -> ProjectVersion:
    """Return the Crawlee version of the project in `start` or its nearest parent.

    The nearest directory with a `pyproject.toml` or a `requirements*.txt` file is the project.
    """
    for directory in [start, *start.parents]:
        if (directory / 'pyproject.toml').is_file() or any(directory.glob('requirements*.txt')):
            return _version_in(directory)

    raise UpgradeError('No pyproject.toml or requirements file found. Run in the project or specify --from <major>.')


def _before_v06(version: str | None) -> bool:
    """Return whether a v0 version is older than v0.6, assuming it may be when the version isn't known."""
    match = re.match(r'(\d+)\.(\d+)', version or '')
    return match is None or (int(match[1]), int(match[2])) < (0, 6)


def create_upgrade_prompt(*, from_major: int | None = None, to_major: int | None = None, cwd: Path) -> str:
    """Build the AI migration prompt that upgrades the project in `cwd` one Crawlee major at a time."""
    for name, value in (('from', from_major), ('to', to_major)):
        if value is not None and value < 0:
            raise UpgradeError(f'--{name} must be a major version number, such as 1.')

    to = max(UPGRADE_GUIDES) if to_major is None else to_major
    if from_major is None:
        detected = detect_project_version(cwd)
        start, version = detected.major, detected.version
        origin = f'The CLI read v{start} from {detected.source}.'
        # Bumping the dependencies is usually the first migration step, so the code may still be on the previous major.
        if start == to:
            start, version = to - 1, None
            origin += (
                ' That is already the target, which does not show whether the code was migrated, so the CLI assumes '
                f'it was not and starts from v{start}.'
            )
    else:
        start, version = from_major, None
        origin = f'The starting major v{start} comes from the `--from` option.'
    if start >= to:
        raise UpgradeError(f'Cannot upgrade from v{start} to v{to}; the target must be newer.')

    steps = []
    guides = []
    if start == 0 and _before_v06(version):
        steps.append('Upgrade to v0.6 if the project is on an older v0 version, then verify before continuing.')
        guides.append(f'- v0.x to v0.6: {V0X_GUIDE}')
    for major in range(start + 1, to + 1):
        guide = UPGRADE_GUIDES.get(major)
        if guide is None:
            raise UpgradeError(
                f'No upgrading guide from v{major - 1} to v{major}. '
                f'Choose a --to version up to v{max(UPGRADE_GUIDES)} or use a newer Crawlee CLI.'
            )
        steps.append(f'Upgrade v{major - 1} to v{major}, then verify before continuing.')
        guides.append(f'- v{major - 1} to v{major}: {guide}')

    plan = '\n'.join(f'{number}. {step}' for number, step in enumerate(steps, start=1))
    guide_list = '\n'.join(guides)
    return f"""# Crawlee for Python upgrade plan: v{start} to v{to}

Inspect this project and confirm its Crawlee version before changing files. {origin} If that does not match the code \
and dependencies, resolve the discrepancy with the user.

## Migration sequence

{plan}

Apply the guides below in this order. Complete each major upgrade, install compatible dependencies and run its \
verification before starting the next. Do not jump directly to the final major or mix changes from different steps. \
If a step fails verification, fix it or report the blocker before proceeding.

## Upgrading guides

Read each guide in full before planning its step. They list the breaking changes and how to update the code:

{guide_list}

## Inspect and plan

Inspect `pyproject.toml`, requirements files, lockfiles, crawler code, tests, the Python version, CI and \
Dockerfiles. Update `crawlee` and its extras together and refresh the lockfile. Search the project for what each \
guide's sections name, and ask about behavior the code does not establish.

## Git

For a Git project, inspect the branch and working tree. Ask once for permission to create a migration branch and \
make incremental commits, unless both are already authorized, and wait for approval before those Git actions. If \
approved, commit each coherent, verified step before continuing. Preserve user edits and data throughout the \
migration, and do not push unless asked.

## Verify

Run the project's type check and tests. Use fixtures or a bounded crawl with isolated storage to check affected \
behavior. Do not purge user storage or run a production crawl as verification. Report changes, failed or \
unavailable checks, and unresolved decisions."""
