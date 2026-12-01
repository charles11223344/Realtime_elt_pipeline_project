"""Offline checks for portable container and Render deployment configuration."""

from __future__ import annotations

from copy import deepcopy
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Any

import pytest
import yaml

from scripts import start_api

ROOT = Path(__file__).resolve().parents[1]
DOCKERFILE = ROOT / "Dockerfile"
BLUEPRINT = ROOT / "render.yaml"


def _load_blueprint() -> dict[str, Any]:
    document = yaml.safe_load(BLUEPRINT.read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def _walk_strings(value: object):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for key, nested in value.items():
            yield from _walk_strings(key)
            yield from _walk_strings(nested)
    elif isinstance(value, list):
        for nested in value:
            yield from _walk_strings(nested)


@pytest.mark.parametrize(
    ("supplied", "expected"),
    [(None, 8000), ("1", 1), ("8000", 8000), ("65535", 65535)],
)
def test_parse_port_accepts_absence_and_decimal_bounds(
    supplied: str | None,
    expected: int,
) -> None:
    assert start_api.parse_port(supplied) == expected


@pytest.mark.parametrize(
    "supplied",
    ["", "0", "65536", "-1", "+8000", "8000.0", " 8000", "8000 ", "８０００"],
)
def test_parse_port_rejects_invalid_supplied_values(supplied: str) -> None:
    with pytest.raises(ValueError, match=r"^PORT must be a decimal integer from 1 through 65535$"):
        start_api.parse_port(supplied)


@pytest.mark.parametrize(("supplied", "expected"), [(None, 8000), ("43210", 43210)])
def test_launcher_invokes_uvicorn_with_portable_single_worker_configuration(
    monkeypatch: pytest.MonkeyPatch,
    supplied: str | None,
    expected: int,
) -> None:
    calls: list[tuple[tuple[object, ...], dict[str, object]]] = []
    if supplied is None:
        monkeypatch.delenv("PORT", raising=False)
    else:
        monkeypatch.setenv("PORT", supplied)
    monkeypatch.setattr(
        start_api.uvicorn,
        "run",
        lambda *args, **kwargs: calls.append((args, kwargs)),
    )

    start_api.main()

    assert calls == [
        (("api.app:app",), {"host": "0.0.0.0", "port": expected, "workers": 1})
    ]


def test_launcher_script_imports_the_app_when_run_by_path(tmp_path: Path) -> None:
    """Run the launcher like the container CMD, from outside the project root."""

    fake_site = tmp_path / "fake_site"
    (fake_site / "uvicorn").mkdir(parents=True)
    (fake_site / "uvicorn" / "__init__.py").write_text(
        "import importlib\n"
        "\n"
        "\n"
        "def run(app, **_kwargs):\n"
        "    module_name, _, attribute = app.partition(':')\n"
        "    getattr(importlib.import_module(module_name), attribute)\n"
        "    print('APP_IMPORTED')\n",
        encoding="utf-8",
    )
    environment = {**os.environ, "PORT": "8000", "PYTHONPATH": str(fake_site)}

    result = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "start_api.py")],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "APP_IMPORTED" in result.stdout


def test_launcher_rejects_invalid_environment_before_uvicorn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    called = False

    def unexpected_run(*_args, **_kwargs) -> None:
        nonlocal called
        called = True

    monkeypatch.setenv("PORT", "not-a-port")
    monkeypatch.setattr(start_api.uvicorn, "run", unexpected_run)

    with pytest.raises(SystemExit, match=r"^PORT must be a decimal integer from 1 through 65535$"):
        start_api.main()

    assert called is False


def test_dockerfile_uses_constraints_launcher_non_root_user_and_ready_healthcheck() -> None:
    text = DOCKERFILE.read_text(encoding="utf-8")
    compact = " ".join(text.split())

    assert "COPY constraints.txt requirements.txt ./" in text
    assert "python -m pip install --no-cache-dir -c constraints.txt -r requirements.txt" in compact
    assert "COPY scripts/start_api.py ./scripts/start_api.py" in text
    assert re.search(r"(?m)^USER\s+(?!root\b)\S+\s*$", text)
    assert 'CMD ["python", "scripts/start_api.py"]' in text

    healthcheck = compact.split("HEALTHCHECK", 1)[1].split("CMD [", 1)[0]
    assert "parse_port" in healthcheck
    assert "os.environ.get('PORT')" in healthcheck
    assert "/health/ready" in healthcheck
    assert "127.0.0.1:8000" not in healthcheck

    ignored = (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
    assert "scripts/*" in ignored
    assert "!scripts/start_api.py" in ignored


def test_render_blueprint_declares_one_free_docker_web_service() -> None:
    document = _load_blueprint()

    assert set(document) == {"services"}
    assert isinstance(document["services"], list)
    assert len(document["services"]) == 1
    service = document["services"][0]
    assert set(service) == {
        "type",
        "name",
        "runtime",
        "plan",
        "dockerfilePath",
        "healthCheckPath",
        "envVars",
    }
    assert service["type"] == "web"
    assert service["runtime"] == "docker"
    assert service["plan"] == "free"
    assert service["dockerfilePath"] == "./Dockerfile"
    assert service["healthCheckPath"] == "/health/ready"


def test_render_blueprint_uses_only_explicit_safe_demo_environment_values() -> None:
    service = _load_blueprint()["services"][0]
    assert service["envVars"] == [
        {"key": "LOCAL_MODE", "value": "true"},
        {"key": "LOCAL_SEED_DEMO", "value": "true"},
        {"key": "PUBLIC_DEMO", "value": "true"},
        {"key": "DEMO_SEED", "value": "7"},
    ]

    serialized_strings = list(_walk_strings(_load_blueprint()))
    joined = "\n".join(serialized_strings).casefold()
    assert "onrender.com" not in joined
    assert "http://" not in joined
    assert "https://" not in joined
    assert not any(re.search(r"[^\s@]+@[^\s@]+", value) for value in serialized_strings)
    for prohibited_key in (
        "account",
        "database",
        "disk",
        "email",
        "fromdatabase",
        "fromservice",
        "generatevalue",
        "secret",
        "url",
    ):
        assert prohibited_key not in {key.casefold() for key in service}
        assert prohibited_key not in {key.casefold() for key in _load_blueprint()}


def test_render_always_on_upgrade_changes_only_the_plan_setting() -> None:
    original = _load_blueprint()
    upgraded = deepcopy(original)
    upgraded["services"][0]["plan"] = "starter"

    original["services"][0].pop("plan")
    upgraded["services"][0].pop("plan")
    assert upgraded == original

    runtime_text = "\n".join(
        [
            DOCKERFILE.read_text(encoding="utf-8"),
            (ROOT / "scripts" / "start_api.py").read_text(encoding="utf-8"),
        ]
    ).casefold()
    assert "render" not in runtime_text
    assert "plan: free" not in runtime_text
