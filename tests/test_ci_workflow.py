"""Static checks for the fail-closed GitHub Actions quality topology."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW_PATH = ROOT / ".github" / "workflows" / "ci.yml"
EXPECTED_JOBS = {"offline-tests", "ruff", "dependency-audit", "docker-build"}


def _workflow() -> dict[str, Any]:
    document = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    assert isinstance(document.get("jobs"), dict)
    return document


def _run_steps(job: dict[str, Any]) -> dict[str, str]:
    return {
        step["name"]: step["run"]
        for step in job["steps"]
        if isinstance(step, dict) and "run" in step
    }


def _all_commands() -> dict[str, str]:
    commands: dict[str, str] = {}
    for job_name, job in _workflow()["jobs"].items():
        for step_name, command in _run_steps(job).items():
            commands[f"{job_name}:{step_name}"] = command
    return commands


def test_offline_matrix_covers_both_pythons_with_deterministic_ci() -> None:
    jobs = _workflow()["jobs"]
    assert set(jobs) == EXPECTED_JOBS

    offline = jobs["offline-tests"]
    assert offline["strategy"]["fail-fast"] is True
    assert offline["strategy"]["matrix"]["python-version"] == ["3.11", "3.12"]
    assert offline["env"] == {"CI": "true"}
    setup = next(step for step in offline["steps"] if step.get("uses") == "actions/setup-python@v5")
    assert setup["with"]["python-version"] == "${{ matrix.python-version }}"


def test_offline_matrix_installs_with_constraints_and_checks_dependencies() -> None:
    install = _run_steps(_workflow()["jobs"]["offline-tests"])[
        "Install constrained dependencies"
    ]
    assert "python -m pip install -c constraints.txt -r requirements-dev.txt" in install
    assert "python -m pip check" in install

    for name, command in _all_commands().items():
        if "pip install" in command:
            assert "-c constraints.txt" in command, name


def test_property_and_non_property_commands_combine_first_party_coverage() -> None:
    steps = _run_steps(_workflow()["jobs"]["offline-tests"])

    assert steps["Run property tests within 60 seconds"] == (
        "timeout 60s python -m coverage run --parallel-mode -m pytest -m property"
    )
    assert steps["Run non-property offline tests"] == (
        'python -m coverage run --parallel-mode -m pytest -m "not property"'
    )
    coverage = steps["Combine and enforce first-party coverage"]
    assert "python -m coverage combine" in coverage
    assert "python -m coverage report --fail-under=80" in coverage


def test_functional_test_steps_do_not_call_network_services_or_start_processes() -> None:
    steps = _run_steps(_workflow()["jobs"]["offline-tests"])
    functional_commands = "\n".join(
        steps[name]
        for name in (
            "Run property tests within 60 seconds",
            "Run non-property offline tests",
            "Combine and enforce first-party coverage",
        )
    ).casefold()

    for prohibited in (
        "pip_audit",
        "curl ",
        "wget ",
        "aws ",
        "render ",
        "docker ",
        "uvicorn",
        "http://",
        "https://",
    ):
        assert prohibited not in functional_commands
    assert "services" not in _workflow()["jobs"]["offline-tests"]


def test_ruff_and_dependency_audit_are_required_isolated_jobs() -> None:
    jobs = _workflow()["jobs"]
    ruff = jobs["ruff"]
    audit = jobs["dependency-audit"]

    assert "strategy" not in ruff
    assert "strategy" not in audit
    assert _run_steps(ruff)["Run Ruff in check mode"] == (
        "python -m ruff check api infra lambda_fn scripts shared tests"
    )
    assert _run_steps(audit)["Run strict dependency audit"] == (
        "python -m pip_audit --strict"
    )

    for job_name, job in jobs.items():
        commands = "\n".join(_run_steps(job).values())
        if job_name == "dependency-audit":
            assert "pytest" not in commands
        else:
            assert "pip_audit" not in commands


def test_workflow_has_one_non_matrix_build_only_docker_job() -> None:
    jobs = _workflow()["jobs"]
    docker_job = jobs["docker-build"]
    assert "strategy" not in docker_job

    commands = _all_commands()
    docker_builds = [
        (name, line)
        for name, command in commands.items()
        for line in command.splitlines()
        if re.match(r"^\s*docker\s+build(?:\s|$)", line)
    ]
    assert docker_builds == [
        (
            "docker-build:Build root Docker image",
            "docker build --file Dockerfile --tag realtime-pipeline-ci .",
        )
    ]

    all_commands = "\n".join(commands.values()).casefold()
    for prohibited in (
        "docker run",
        "docker compose",
        "docker-compose",
        "uvicorn",
        "pytest-watch",
        "watchmedo",
    ):
        assert prohibited not in all_commands


def test_required_quality_commands_cannot_continue_after_failure() -> None:
    workflow_text = WORKFLOW_PATH.read_text(encoding="utf-8").casefold()

    assert "continue-on-error" not in workflow_text
    assert "|| true" not in workflow_text
    assert "set +e" not in workflow_text
    assert all("if: always()" not in command for command in _all_commands().values())
