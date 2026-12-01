"""Hypothesis property for portable single-worker container startup."""

from __future__ import annotations

import os
from unittest.mock import patch

import pytest
from hypothesis import example, given, strategies as st

from scripts import start_api


@st.composite
def _valid_supplied_ports(draw: st.DrawFn) -> tuple[str, int]:
    port = draw(st.integers(min_value=1, max_value=65_535))
    leading_zeroes = draw(st.integers(min_value=0, max_value=4))
    supplied = "0" * leading_zeroes + str(port)
    return supplied, port


_INVALID_SUPPLIED_PORTS = st.one_of(
    st.just(""),
    st.integers(max_value=0).map(str),
    st.integers(min_value=65_536, max_value=10**12).map(str),
    st.tuples(
        st.text(alphabet="0123456789", max_size=8),
        st.sampled_from(("+", "-", " ", "\t", ".", "a", "９", "١")),
        st.text(alphabet="0123456789", max_size=8),
    ).map("".join),
)


@pytest.mark.property
@given(valid_case=_valid_supplied_ports(), invalid_port=_INVALID_SUPPLIED_PORTS)
@example(valid_case=("1", 1), invalid_port="0")
@example(valid_case=("65535", 65_535), invalid_port="65536")
def test_property_24_container_port_parsing_is_portable_and_single_worker(
    valid_case: tuple[str, int],
    invalid_port: str,
) -> None:
    """Feature: pipeline-hardening, Property 24: Container port parsing is portable and single-worker.

    **Validates: Requirements 10.2, 10.9, 19.7**
    """

    supplied_port, expected_port = valid_case
    with patch.dict(os.environ, {"PORT": supplied_port}, clear=False):
        with patch.object(start_api.uvicorn, "run") as run:
            start_api.main()

    run.assert_called_once_with(
        "api.app:app",
        host="0.0.0.0",
        port=expected_port,
        workers=1,
    )

    with patch.dict(os.environ, {"PORT": invalid_port}, clear=False):
        with patch.object(start_api.uvicorn, "run") as invalid_run:
            with pytest.raises(
                SystemExit,
                match=r"^PORT must be a decimal integer from 1 through 65535$",
            ):
                start_api.main()

    invalid_run.assert_not_called()
