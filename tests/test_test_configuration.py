"""Focused checks for deterministic, offline pytest configuration."""

from __future__ import annotations

import os
import socket
import time
from pathlib import Path

import pytest
from hypothesis import settings

from conftest import (
    ACTIVE_HYPOTHESIS_PROFILE,
    CI_HYPOTHESIS_PROFILE,
    LOCAL_HYPOTHESIS_PROFILE,
    MutableClock,
    OfflineNetworkAccessError,
    SleepNotAllowedError,
)

ROOT = Path(__file__).resolve().parents[1]


def test_ci_hypothesis_profile_is_deterministic_and_database_free() -> None:
    profile = settings.get_profile(CI_HYPOTHESIS_PROFILE)
    assert profile.derandomize is True
    assert profile.max_examples >= 100
    assert profile.deadline is None
    assert profile.database is None

    expected_active = (
        CI_HYPOTHESIS_PROFILE
        if os.environ.get("CI", "").casefold() == "true"
        else LOCAL_HYPOTHESIS_PROFILE
    )
    assert ACTIVE_HYPOTHESIS_PROFILE == expected_active
    if expected_active == CI_HYPOTHESIS_PROFILE:
        assert settings.default.derandomize is True
        assert settings.default.max_examples >= 100
        assert settings.default.deadline is None
        assert settings.default.database is None


def test_property_marker_is_registered(pytestconfig: pytest.Config) -> None:
    marker_lines = pytestconfig.getini("markers")
    assert any(line.split(":", 1)[0].strip() == "property" for line in marker_lines)


def test_hypothesis_cache_is_ignored_without_ignoring_specs() -> None:
    ignored = {
        line.strip()
        for line in (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    }
    assert ".hypothesis/" in ignored
    assert ".kiro/" not in ignored
    assert ".kiro" not in ignored


def test_functional_network_access_is_rejected() -> None:
    with pytest.raises(OfflineNetworkAccessError, match="must not access"):
        socket.create_connection(("example.invalid", 443), timeout=0.01)

    with socket.socket() as client:
        with pytest.raises(OfflineNetworkAccessError, match="must not access"):
            client.connect(("127.0.0.1", 9))


def test_internal_socketpair_remains_available_for_test_event_loops() -> None:
    reader, writer = socket.socketpair()
    with reader, writer:
        writer.sendall(b"x")
        assert reader.recv(1) == b"x"


def test_fake_clock_advances_without_wall_clock_sleep(fake_clock: MutableClock) -> None:
    initial = fake_clock.time()
    assert fake_clock() == initial
    assert fake_clock.advance(2.5) == initial + 2.5
    assert fake_clock.set(42) == 42.0
    with pytest.raises(ValueError, match="non-negative"):
        fake_clock.advance(-1)
    with pytest.raises(SleepNotAllowedError, match="injected clock"):
        time.sleep(0)
