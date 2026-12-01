"""Repository checks for portable, synchronized dependency declarations."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name
from packaging.version import Version

ROOT = Path(__file__).resolve().parents[1]

EXPECTED_CONSTRAINTS = {
    "aws-cdk-lib": frozenset({(">=", "2.140"), ("<", "3")}),
    "boto3": frozenset({(">=", "1.34"), ("<", "2")}),
    "constructs": frozenset({(">=", "10"), ("<", "11")}),
    "coverage": frozenset({(">=", "7.6"), ("<", "8")}),
    "fastapi": frozenset({(">=", "0.115"), ("<", "1")}),
    "httpx": frozenset({(">=", "0.27"), ("<", "1")}),
    "httpx2": frozenset({(">=", "2.17"), ("<", "3")}),
    "hypothesis": frozenset({(">=", "6.100"), ("<", "7")}),
    "numpy": frozenset({(">=", "1.26"), ("<", "3")}),
    "pip-audit": frozenset({(">=", "2.7"), ("<", "3")}),
    "pytest": frozenset({(">=", "9.0.3"), ("<", "10")}),
    "pyyaml": frozenset({(">=", "6"), ("<", "7")}),
    "ruff": frozenset({(">=", "0.8"), ("<", "1")}),
    "scikit-learn": frozenset({(">=", "1.4"), ("<", "2")}),
    "starlette": frozenset({(">=", "1.3.1"), ("<", "2")}),
    "uvicorn": frozenset({(">=", "0.29"), ("<", "1")}),
}

EXPECTED_RUNTIME = {
    ("boto3", ()): EXPECTED_CONSTRAINTS["boto3"],
    ("fastapi", ()): EXPECTED_CONSTRAINTS["fastapi"],
    ("uvicorn", ("standard",)): EXPECTED_CONSTRAINTS["uvicorn"],
}

EXPECTED_DEV = {
    (name, ()): EXPECTED_CONSTRAINTS[name]
    for name in (
        "aws-cdk-lib",
        "constructs",
        "coverage",
        "httpx",
        "httpx2",
        "hypothesis",
        "numpy",
        "pip-audit",
        "pytest",
        "pyyaml",
        "ruff",
        "scikit-learn",
    )
}


def _key(requirement: Requirement) -> tuple[str, tuple[str, ...]]:
    return (
        canonicalize_name(requirement.name),
        tuple(sorted(canonicalize_name(extra) for extra in requirement.extras)),
    )


def _range(requirement: Requirement) -> frozenset[tuple[str, str]]:
    return frozenset((item.operator, item.version) for item in requirement.specifier)


def _parse_lines(path: Path) -> tuple[dict[tuple[str, tuple[str, ...]], Requirement], list[str]]:
    requirements: dict[tuple[str, tuple[str, ...]], Requirement] = {}
    directives: list[str] = []
    for line_number, raw_line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith(("-c ", "--constraint ", "-r ", "--requirement ")):
            directives.append(line)
            continue
        requirement = Requirement(line)
        key = _key(requirement)
        assert key not in requirements, f"duplicate dependency in {path.name}:{line_number}: {line}"
        requirements[key] = requirement
    return requirements, directives


def _parse_constraints() -> dict[str, Requirement]:
    parsed, directives = _parse_lines(ROOT / "constraints.txt")
    assert directives == []
    assert all(not extras for _name, extras in parsed)
    return {name: requirement for (name, _extras), requirement in parsed.items()}


def _parse_pyproject() -> tuple[
    dict[tuple[str, tuple[str, ...]], Requirement],
    dict[tuple[str, tuple[str, ...]], Requirement],
]:
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))

    def parse(values: list[str]) -> dict[tuple[str, tuple[str, ...]], Requirement]:
        parsed = [Requirement(value) for value in values]
        result = {_key(requirement): requirement for requirement in parsed}
        assert len(result) == len(parsed), "pyproject dependency entries must be unique"
        return result

    return (
        parse(data["project"]["dependencies"]),
        parse(data["project"]["optional-dependencies"]["dev"]),
    )


def _ranges(
    requirements: dict[tuple[str, tuple[str, ...]], Requirement],
) -> dict[tuple[str, tuple[str, ...]], frozenset[tuple[str, str]]]:
    return {key: _range(requirement) for key, requirement in requirements.items()}


def _assert_portable_bounded(requirement: Requirement, source: str) -> None:
    assert requirement.url is None, f"URL dependency is not portable in {source}: {requirement}"
    assert requirement.marker is None, f"platform marker is not allowed in {source}: {requirement}"
    specifiers = {(item.operator, item.version) for item in requirement.specifier}
    assert any(operator in {">", ">="} for operator, _version in specifiers), (
        f"missing lower bound in {source}: {requirement}"
    )
    assert any(operator in {"<", "<="} for operator, _version in specifiers), (
        f"missing upper bound in {source}: {requirement}"
    )
    assert all(operator not in {"==", "==="} for operator, _version in specifiers), (
        f"exact platform-sensitive pin in {source}: {requirement}"
    )


def test_constraints_are_complete_bounded_and_portable() -> None:
    constraints_text = (ROOT / "constraints.txt").read_text(encoding="utf-8")
    assert not re.search(r"(?i)--hash|https?://|\.whl\b", constraints_text)

    constraints = _parse_constraints()
    assert {name: _range(requirement) for name, requirement in constraints.items()} == (
        EXPECTED_CONSTRAINTS
    )
    for requirement in constraints.values():
        _assert_portable_bounded(requirement, "constraints.txt")


def test_runtime_dependency_surfaces_match_with_normalized_names_and_extras() -> None:
    requirements, directives = _parse_lines(ROOT / "requirements.txt")
    pyproject_runtime, _pyproject_dev = _parse_pyproject()

    assert directives == ["-c constraints.txt"]
    assert _ranges(requirements) == EXPECTED_RUNTIME
    assert _ranges(pyproject_runtime) == EXPECTED_RUNTIME


def test_development_dependency_surfaces_match_with_normalized_names_and_extras() -> None:
    requirements, directives = _parse_lines(ROOT / "requirements-dev.txt")
    _pyproject_runtime, pyproject_dev = _parse_pyproject()

    assert directives == ["-c constraints.txt", "-r requirements.txt"]
    assert _ranges(requirements) == EXPECTED_DEV
    assert _ranges(pyproject_dev) == EXPECTED_DEV


def test_every_direct_dependency_is_bounded_and_covered_by_constraints() -> None:
    constraints = _parse_constraints()
    runtime_requirements, _ = _parse_lines(ROOT / "requirements.txt")
    dev_requirements, _ = _parse_lines(ROOT / "requirements-dev.txt")
    pyproject_runtime, pyproject_dev = _parse_pyproject()

    for source, dependencies in (
        ("requirements.txt", runtime_requirements),
        ("requirements-dev.txt", dev_requirements),
        ("pyproject project dependencies", pyproject_runtime),
        ("pyproject dev extra", pyproject_dev),
    ):
        for (name, _extras), requirement in dependencies.items():
            _assert_portable_bounded(requirement, source)
            assert name in constraints, f"{name} is missing from constraints.txt"
            assert _range(requirement) == _range(constraints[name])


def test_fastapi_starlette_and_httpx_floors_are_testclient_compatible() -> None:
    constraints = _parse_constraints()
    assert _range(constraints["fastapi"]) == EXPECTED_CONSTRAINTS["fastapi"]
    assert _range(constraints["starlette"]) == EXPECTED_CONSTRAINTS["starlette"]
    assert _range(constraints["httpx"]) == EXPECTED_CONSTRAINTS["httpx"]

    lower_bounds = {
        name: max(
            Version(item.version)
            for item in requirement.specifier
            if item.operator in {">", ">="}
        )
        for name, requirement in constraints.items()
        if name in {"fastapi", "starlette", "httpx"}
    }
    assert lower_bounds["fastapi"] >= Version("0.115")
    assert lower_bounds["starlette"] >= Version("0.37.2")
    assert lower_bounds["httpx"] >= Version("0.27")

    runtime, _ = _parse_lines(ROOT / "requirements.txt")
    dev, _ = _parse_lines(ROOT / "requirements-dev.txt")
    assert all(name != "starlette" for name, _extras in runtime | dev)
