"""Repository checks for Ruff, coverage, and warning configuration."""

from __future__ import annotations

import tomllib
import warnings
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
PYPROJECT = ROOT / "pyproject.toml"
RUFF_SCOPE = ["api", "infra", "lambda_fn", "scripts", "shared", "tests"]
COVERAGE_SOURCE = ["api", "infra", "lambda_fn", "scripts", "shared"]
TESTCLIENT_WARNING = "The 'app' shortcut is now deprecated"


def _tool_config() -> dict[str, object]:
    document = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))
    return document["tool"]


def test_ruff_targets_python_311_and_the_complete_repository_scope() -> None:
    ruff = _tool_config()["ruff"]

    assert ruff["target-version"] == "py311"
    assert ruff["src"] == RUFF_SCOPE
    assert ruff["lint"]["select"] == ["E4", "E7", "E9", "F"]


def test_coverage_measures_first_party_lines_and_fails_below_eighty_percent() -> None:
    coverage = _tool_config()["coverage"]

    assert coverage["run"]["source"] == COVERAGE_SOURCE
    assert coverage["run"]["parallel"] is True
    assert coverage["report"]["fail_under"] == 80
    assert coverage["report"]["show_missing"] is True


def test_testclient_shortcut_deprecation_is_configured_as_an_error() -> None:
    pytest_config = _tool_config()["pytest"]["ini_options"]
    assert (
        "error:The 'app' shortcut is now deprecated.*:DeprecationWarning"
        in pytest_config["filterwarnings"]
    )

    with pytest.raises(DeprecationWarning, match="app.*deprecated"):
        warnings.warn(
            f"{TESTCLIENT_WARNING}. Use an explicit transport.",
            DeprecationWarning,
            stacklevel=1,
        )


def test_current_testclient_constructs_and_serves_without_deprecation() -> None:
    app = FastAPI()

    with TestClient(app) as client:
        response = client.get("/openapi.json")

    assert response.status_code == 200
