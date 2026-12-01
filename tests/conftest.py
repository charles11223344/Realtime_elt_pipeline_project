from __future__ import annotations

import math
import os
import socket
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

import pytest
from hypothesis import settings

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# boto3 clients are created at import time; no network calls happen in tests.
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")
os.environ.setdefault("AWS_EC2_METADATA_DISABLED", "true")
# Isolate jsii cache under temp dir for CI and sandboxed test runs.
os.environ.setdefault(
    "JSII_RUNTIME_PACKAGE_CACHE_ROOT",
    str(Path(tempfile.gettempdir()) / "realtime-elt-jsii-cache"),
)

LOCAL_HYPOTHESIS_PROFILE = "local"
CI_HYPOTHESIS_PROFILE = "ci"

settings.register_profile(
    LOCAL_HYPOTHESIS_PROFILE,
    settings(deadline=None),
)
settings.register_profile(
    CI_HYPOTHESIS_PROFILE,
    settings(
        database=None,
        deadline=None,
        derandomize=True,
        max_examples=100,
    ),
)
ACTIVE_HYPOTHESIS_PROFILE = (
    CI_HYPOTHESIS_PROFILE
    if os.environ.get("CI", "").casefold() == "true"
    else LOCAL_HYPOTHESIS_PROFILE
)
settings.load_profile(ACTIVE_HYPOTHESIS_PROFILE)


class OfflineNetworkAccessError(AssertionError):
    """Raised when a functional test attempts to open a network connection."""


class SleepNotAllowedError(AssertionError):
    """Raised when a fake-clock test attempts to wait on wall-clock time."""


@dataclass
class MutableClock:
    """Small injected clock for deterministic time-dependent tests."""

    current: float = 1_700_000_000.0

    def __post_init__(self) -> None:
        self.current = self._finite(self.current, "current")

    @staticmethod
    def _finite(value: float, name: str) -> float:
        try:
            result = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{name} must be a finite number") from exc
        if not math.isfinite(result):
            raise ValueError(f"{name} must be a finite number")
        return result

    def time(self) -> float:
        return self.current

    def __call__(self) -> float:
        return self.time()

    def set(self, value: float) -> float:
        self.current = self._finite(value, "clock value")
        return self.current

    def advance(self, seconds: float) -> float:
        delta = self._finite(seconds, "seconds")
        if delta < 0:
            raise ValueError("seconds must be non-negative")
        self.current += delta
        return self.current


# A concise alias for tests that prefer the design document's terminology.
FakeClock = MutableClock


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        "property: generated invariant test run by the offline property suite",
    )


@pytest.fixture(autouse=True)
def offline_network_guard(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Reject external socket access while preserving internal event-loop pipes."""

    original_socket_connect = socket.socket.connect
    socketpair_codes = {
        code
        for code in (
            getattr(socket.socketpair, "__code__", None),
            getattr(getattr(socket, "_fallback_socketpair", None), "__code__", None),
        )
        if code is not None
    }

    def reject_network(*_args: object, **_kwargs: object) -> None:
        raise OfflineNetworkAccessError(
            "Functional tests must not access AWS, Render, or any network service"
        )

    def reject_socket_connect(
        client: socket.socket, *args: object, **kwargs: object
    ) -> object:
        # Windows implements socketpair with one private loopback connection.
        # Permit only that stdlib call so TestClient can run without allowing
        # application code to contact a local or remote network service.
        if sys._getframe(1).f_code in socketpair_codes:
            return original_socket_connect(client, *args, **kwargs)
        return reject_network(client, *args, **kwargs)

    monkeypatch.setattr(socket, "create_connection", reject_network)
    monkeypatch.setattr(socket, "getaddrinfo", reject_network)
    monkeypatch.setattr(socket.socket, "connect", reject_socket_connect)
    monkeypatch.setattr(socket.socket, "connect_ex", reject_network)
    yield


@pytest.fixture
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Reject real sleeping in tests that use an injected process clock."""

    def reject_sleep(*_args: object, **_kwargs: object) -> None:
        raise SleepNotAllowedError("Time-dependent tests must advance an injected clock")

    monkeypatch.setattr(time, "sleep", reject_sleep)
    yield


@pytest.fixture
def fake_clock(no_sleep: None) -> MutableClock:
    """Return a deterministic clock and activate the no-sleep guard."""

    return MutableClock()


@pytest.fixture
def valid_model():
    """Return a small metadata-compatible serving model for API tests."""

    from shared.features import MODEL_FEATURES
    from shared.model import LogisticModel

    return LogisticModel.from_dict(
        {
            "feature_names": list(MODEL_FEATURES),
            "coefficients": [0.2, 0.3, 0.1, 0.4, 0.1, -0.5],
            "intercept": -0.25,
            "means": [5.0, 2.0, 7.0, 0.3, 1.4, 60.0],
            "scales": [3.0, 1.5, 4.0, 0.4, 1.0, 50.0],
            "metadata": {
                "schema_version": 1,
                "feature_lookback_minutes": 5,
                "label_horizon_seconds": 600,
                "synthetic_data": True,
                "training_seed": 7,
                "training_config": {
                    "users": 3000,
                    "duration_seconds": 7200,
                    "lookback_minutes": 5,
                    "label_horizon_seconds": 600,
                    "sample_every_seconds": 120,
                    "train_fraction": 0.8,
                    "class_weight": "balanced",
                    "calibrated": False,
                },
                "model_version": "sha256:api-test-model",
                "test_metrics": {
                    "train_samples": 100,
                    "test_samples": 25,
                    "test_auc": 0.75,
                },
            },
        }
    )