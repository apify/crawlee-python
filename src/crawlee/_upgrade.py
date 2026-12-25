"""Build the AI migration prompt printed by `crawlee upgrade`."""

from __future__ import annotations

import re
import tomllib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pathlib import Path

UPGRADE_GUIDES: dict[int, str] = {
    1: 'https://crawlee.dev/python/docs/upgrading/upgrading-to-v1.md',
    2: 'https://crawlee.dev/python/docs/upgrading/upgrading-to-v2.md',
}
"""The published upgrading guide for each major version, keyed by the major it upgrades to."""

_REQUIREMENT_RE = re.compile(r'^\s*crawlee\s*(?:\[[^\]]*\])?\s*(?P<specifier>[^;#@]*)', re.IGNORECASE)
_SPECIFIER_RE = re.compile(r'^(?P<operator>===|==|~=|>=|>|<=|<|!=|\^|~)?\s*v?(?P<major>\d+)')
_LOWER_BOUND_OPERATORS = {'===', '==', '~=', '>=', '>', '^', '~', None}


class UpgradeError(Exception):
    """The upgrade prompt can't be built from the given options or the project."""


def _major_from_specifier(specifier: str, source: str) -> int:
    """Return the major version that a `crawlee` version specifier selects.

    The lowest version the specifier allows decides, so `>=1.4,<3` selects v1. A specifier with no lower bound,
    such as `<2` or an empty one, can't select a major.
    """
    majors = set()
    for raw_clause in specifier.split(','):
        clause = raw_clause.strip()
        if not clause:
            continue
        match = _SPECIFIER_RE.match(clause)
        if match is None:
            raise UpgradeError(f'Cannot read the Crawlee version from "{clause}" in {source}. Specify --from <major>.')
        if match['operator'] in _LOWER_BOUND_OPERATORS:
            majors.add(int(match['major']))

    if not majors:
        raise UpgradeError(
            f'Cannot determine the Crawlee major from "{specifier.strip() or "crawlee"}" in {source}, '
            'because it sets no lower bound. Specify --from <major>.'
        )
    return max(majors)


def _requirement_specifiers(requirements: list[Any]) -> list[str]:
    """Return the version specifiers of the `crawlee` entries in a list of PEP 508 requirement strings."""
    specifiers = []
    for requirement in requirements:
        if not isinstance(requirement, str):
            continue
        match = _REQUIREMENT_RE.match(requirement)
        # The negative lookahead keeps packages such as `crawlee-extra` out.
        if match and not re.match(r'^\s*crawlee[\w.-]', requirement, re.IGNORECASE):
            specifiers.append(match['specifier'])
    return specifiers


def _pyproject_specifiers(path: Path) -> list[str]:
    """Return the `crawlee` version specifiers declared in a `pyproject.toml`."""
    with path.open('rb') as file:
        data = tomllib.load(file)

    project = data.get('project', {})
    specifiers = _requirement_specifiers(project.get('dependencies', []))
    for group in project.get('optional-dependencies', {}).values():
        specifiers += _requirement_specifiers(group)
    for group in data.get('dependency-groups', {}).values():
        specifiers += _requirement_specifiers(group)

    poetry = data.get('tool', {}).get('poetry', {})
    poetry_tables = [poetry.get('dependencies', {})]
    poetry_tables += [group.get('dependencies', {}) for group in poetry.get('group', {}).values()]
    for table in poetry_tables:
        for name, value in table.items():
            if name.lower() != 'crawlee':
                continue
            version = value.get('version', '') if isinstance(value, dict) else value
            specifiers.append(version if version != '*' else '')

    return specifiers


def _requirements_txt_specifiers(path: Path) -> list[str]:
    """Return the `crawlee` version specifiers listed in a requirements file."""
    return _requirement_specifiers(path.read_text(encoding='utf-8').splitlines())


def detect_project_major(start: Path) -> int:
    """Return the Crawlee major version the project in `start` or its nearest parent depends on.

    The nearest directory with a `pyproject.toml` or a `requirements*.txt` file is the project. Every `crawlee`
    dependency it declares must select the same major.
    """
    for directory in [start, *start.parents]:
        pyproject = directory / 'pyproject.toml'
        requirements_files = sorted(directory.glob('requirements*.txt'))
        if not pyproject.is_file() and not requirements_files:
            continue

        majors = set()
        for path in [pyproject] if pyproject.is_file() else []:
            majors |= {_major_from_specifier(spec, str(path)) for spec in _pyproject_specifiers(path)}
        for path in requirements_files:
            majors |= {_major_from_specifier(spec, str(path)) for spec in _requirements_txt_specifiers(path)}

        if len(majors) != 1:
            reason = (
                f'Crawlee dependencies use different majors ({", ".join(str(m) for m in sorted(majors))})'
                if majors
                else 'No Crawlee dependency found'
            )
            raise UpgradeError(f'{reason} in {directory}. Run in the project directory or specify --from <major>.')
        return majors.pop()

    raise UpgradeError(
        'No pyproject.toml or requirements file found. Run inside the project or specify --from <major>.'
    )


def create_upgrade_prompt(*, from_major: int | None = None, to_major: int | None = None, cwd: Path) -> str:
    """Build the AI migration prompt that upgrades the project in `cwd` one Crawlee major at a time."""
    for name, value in (('from', from_major), ('to', to_major)):
        if value is not None and value < 0:
            raise UpgradeError(f'--{name} must be a major version number, such as 1.')

    to = max(UPGRADE_GUIDES) if to_major is None else to_major
    start = detect_project_major(cwd) if from_major is None else from_major
    # Bumping the dependencies is usually the first migration step, so the code may still be on the previous major.
    if from_major is None and start == to:
        start = to - 1
    if start >= to:
        raise UpgradeError(f'Cannot upgrade from v{start} to v{to}; the target must be newer.')

    steps = []
    guides = []
    for major in range(start + 1, to + 1):
        guide = UPGRADE_GUIDES.get(major)
        if guide is None:
            raise UpgradeError(
                f'No upgrading guide from v{major - 1} to v{major}. '
                f'Choose a --to version up to v{max(UPGRADE_GUIDES)} or use a newer Crawlee CLI.'
            )
        steps.append(f'{len(steps) + 1}. Upgrade v{major - 1} to v{major}, then verify before continuing.')
        guides.append(f'- v{major - 1} to v{major}: {guide}')

    plan = '\n'.join(steps)
    guide_list = '\n'.join(guides)
    return f"""# Crawlee for Python upgrade plan: v{start} to v{to}

Inspect this project and confirm its Crawlee version before changing files. The CLI selected v{start} as the \
starting major from the project or an explicit `--from` override. Dependencies that are already on v{to} do not \
show whether the code was migrated, so the CLI then assumes it was not. If that does not match the code and \
dependencies, resolve the discrepancy with the user.

## Migration sequence

{plan}

Apply the guides below in this order. Complete each major upgrade, install compatible dependencies and run its \
verification before starting the next. Do not jump directly to the final major or mix changes from different steps. \
If a step fails verification, fix it or report the blocker before proceeding.

## Upgrading guides

Read each guide in full before planning its step. They describe every breaking change with before and after code:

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
