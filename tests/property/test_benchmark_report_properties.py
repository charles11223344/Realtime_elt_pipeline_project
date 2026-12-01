"""Hypothesis properties for canonical benchmark report behavior."""

from __future__ import annotations

import math
from collections.abc import Mapping

import pytest
from hypothesis import given, strategies as st

from scripts.benchmark_report import (
    RESULT_BLOCK_CLOSE,
    RESULT_BLOCK_OPEN,
    RUN_METADATA_FIELDS,
    RUN_RESULT_FIELDS,
    STAGE_MEASUREMENT_FIELDS,
    STAGE_RESULT_FIELDS,
    extract_run_result,
    render_report,
    validate_run_result,
)

_FINITE_MEASUREMENT = st.one_of(
    st.integers(min_value=0, max_value=10**12),
    st.floats(
        min_value=0.0,
        max_value=10**12,
        allow_nan=False,
        allow_infinity=False,
    ),
)
_MARKDOWN_SENSITIVE_TEXT = (
    "|",
    "`",
    "#",
    "\\",
    "<tag>",
    "\r",
    "\n",
    "\r\n",
    "\u0085",
    "\u2028",
    "\u2029",
    "## injected heading",
    "```json benchmark-result",
)
_UNICODE_TEXT = st.text(
    alphabet=st.characters(blacklist_categories=("Cs",)),
    max_size=80,
)


def _metadata(target_rates: list[int], environment_note: str | None) -> dict[str, object]:
    return {
        "run_start_utc": "2025-01-02T03:04:05Z",
        "aws_region": "us-east-1",
        "open_shard_count": 1,
        "target_rates": list(target_rates),
        "stage_duration_seconds": 30,
        "simulated_user_count": 50,
        "worker_thread_count": 8,
        "api_probe_sample_count": 20,
        "environment_note": environment_note,
    }


def _stage(
    target_eps: int,
    measurement_values: list[int | float],
    *,
    sent: int = 3_000,
    failed: int = 2,
    throttled: int = 1,
) -> dict[str, object]:
    stage: dict[str, object] = {
        "target_eps": target_eps,
        "sent": sent,
        "accepted": sent - failed,
        "failed": failed,
        "throttled": throttled,
    }
    stage.update(
        dict(zip(STAGE_MEASUREMENT_FIELDS, measurement_values, strict=True))
    )
    return stage


def _single_stage_result(
    measurement_values: list[int | float],
    *,
    environment_note: str | None = "offline fixture",
) -> dict[str, object]:
    return {
        "metadata": _metadata([100], environment_note),
        "stages": [_stage(100, measurement_values)],
        "dlq_check": None,
    }


@st.composite
def _finite_run_results(draw: st.DrawFn) -> dict[str, object]:
    target_rates = draw(
        st.lists(
            st.integers(min_value=1, max_value=100_000),
            min_size=1,
            max_size=4,
            unique=True,
        )
    )
    stages: list[dict[str, object]] = []
    for target_eps in target_rates:
        sent = draw(st.integers(min_value=1, max_value=1_000_000))
        failed = draw(st.integers(min_value=0, max_value=sent))
        throttled = draw(st.integers(min_value=0, max_value=failed))
        measurements = draw(
            st.lists(
                _FINITE_MEASUREMENT,
                min_size=len(STAGE_MEASUREMENT_FIELDS),
                max_size=len(STAGE_MEASUREMENT_FIELDS),
            )
        )
        stages.append(
            _stage(
                target_eps,
                measurements,
                sent=sent,
                failed=failed,
                throttled=throttled,
            )
        )

    metadata = _metadata(
        target_rates,
        draw(
            st.one_of(
                st.none(),
                st.text(
                    alphabet="abcdefghijklmnopqrstuvwxyz0123456789 -_",
                    max_size=32,
                ),
            )
        ),
    )
    metadata.update(
        {
            "open_shard_count": draw(st.integers(min_value=1, max_value=16)),
            "stage_duration_seconds": draw(
                st.integers(min_value=1, max_value=3_600)
            ),
            "simulated_user_count": draw(
                st.integers(min_value=1, max_value=100_000)
            ),
            "worker_thread_count": draw(st.integers(min_value=1, max_value=256)),
            "api_probe_sample_count": draw(
                st.one_of(st.none(), st.integers(min_value=0, max_value=100_000))
            ),
        }
    )

    dlq_check = None
    if draw(st.booleans()):
        valid_events_sent = draw(st.integers(min_value=0, max_value=1_000_000))
        events_counted = draw(
            st.integers(min_value=0, max_value=valid_events_sent)
        )
        poison_pill_found = draw(st.booleans())
        dlq_check = {
            "valid_events_sent": valid_events_sent,
            "events_counted": events_counted,
            "poison_pill_found": poison_pill_found,
            "passed": draw(st.booleans()),
        }

    return {
        "metadata": metadata,
        "stages": stages,
        "dlq_check": dlq_check,
    }


@st.composite
def _structure_sensitive_notes(draw: st.DrawFn) -> str:
    prefix = draw(_UNICODE_TEXT)
    required_marker = draw(st.sampled_from(_MARKDOWN_SENSITIVE_TEXT))
    extra_markers = draw(
        st.lists(
            st.sampled_from(_MARKDOWN_SENSITIVE_TEXT),
            min_size=0,
            max_size=5,
        )
    )
    suffix = draw(_UNICODE_TEXT)
    return prefix + required_marker + "".join(extra_markers) + suffix


def _reverse_mapping(value: Mapping[str, object]) -> dict[str, object]:
    return {key: value[key] for key in reversed(tuple(value))}


def _with_reversed_mapping_order(result: Mapping[str, object]) -> dict[str, object]:
    metadata = _reverse_mapping(result["metadata"])
    stages = [_reverse_mapping(stage) for stage in result["stages"]]
    dlq_check = result["dlq_check"]
    rebuilt: dict[str, object] = {
        "metadata": metadata,
        "stages": stages,
        "dlq_check": (
            _reverse_mapping(dlq_check)
            if isinstance(dlq_check, Mapping)
            else None
        ),
    }
    return _reverse_mapping(rebuilt)


def _stage_rows(report: str, stage_count: int) -> list[dict[str, str]]:
    lines = report.splitlines()
    header = "| " + " | ".join(STAGE_RESULT_FIELDS) + " |"
    header_index = lines.index(header)
    rows: list[dict[str, str]] = []
    for line in lines[header_index + 2 : header_index + 2 + stage_count]:
        values = line[2:-2].split(" | ")
        rows.append(dict(zip(STAGE_RESULT_FIELDS, values, strict=True)))
    return rows


def _visible_metadata_fields(report: str) -> tuple[str, ...]:
    lines = report.splitlines()
    header_index = lines.index("| Field | Value |")
    rows = lines[
        header_index + 2 : header_index + 2 + len(RUN_METADATA_FIELDS)
    ]
    return tuple(row[2:-2].split(" | ", 1)[0] for row in rows)


@pytest.mark.property
@given(result=_finite_run_results())
def test_property_1_canonical_benchmark_report_round_trip(
    result: dict[str, object],
) -> None:
    """Feature: pipeline-hardening, Property 1: Canonical benchmark report round trip.

    **Validates: Requirements 5.2, 5.3, 5.4, 5.6, 5.10, 5.11, 10.2, 10.9**
    """

    canonical = validate_run_result(result)
    report = render_report(result)

    assert extract_run_result(report) == canonical
    assert render_report(_with_reversed_mapping_order(result)) == report
    assert tuple(canonical) == RUN_RESULT_FIELDS
    assert tuple(canonical["metadata"]) == RUN_METADATA_FIELDS
    assert _visible_metadata_fields(report) == RUN_METADATA_FIELDS

    rows = _stage_rows(report, len(canonical["stages"]))
    assert [row["target_eps"] for row in rows] == [
        str(stage["target_eps"]) for stage in canonical["stages"]
    ]
    for stage, row in zip(canonical["stages"], rows, strict=True):
        assert tuple(stage) == STAGE_RESULT_FIELDS
        for field in STAGE_MEASUREMENT_FIELDS:
            value = stage[field]
            assert isinstance(value, (int, float)) and not isinstance(value, bool)
            assert math.isfinite(value)
            assert row[field] == str(value)


@pytest.mark.property
@given(
    field=st.sampled_from(STAGE_MEASUREMENT_FIELDS),
    unavailable_kind=st.sampled_from(
        ("absent", "null", "nan", "positive_infinity", "negative_infinity")
    ),
    finite_values=st.lists(
        _FINITE_MEASUREMENT,
        min_size=len(STAGE_MEASUREMENT_FIELDS),
        max_size=len(STAGE_MEASUREMENT_FIELDS),
    ),
)
def test_property_2_non_finite_report_measurements_are_unavailable(
    field: str,
    unavailable_kind: str,
    finite_values: list[int | float],
) -> None:
    """Feature: pipeline-hardening, Property 2: Non-finite report measurements are unavailable.

    **Validates: Requirements 5.5, 5.10, 10.2, 10.9**
    """

    result = _single_stage_result(finite_values)
    stage = result["stages"][0]
    if unavailable_kind == "absent":
        stage.pop(field)
    else:
        stage[field] = {
            "null": None,
            "nan": float("nan"),
            "positive_infinity": float("inf"),
            "negative_infinity": float("-inf"),
        }[unavailable_kind]

    report = render_report(result)
    row = _stage_rows(report, 1)[0]
    extracted_stage = extract_run_result(report)["stages"][0]

    assert row[field] == "n/a"
    assert extracted_stage[field] is None
    assert "NaN" not in report
    assert "Infinity" not in report

    expected_measurements = dict(
        zip(STAGE_MEASUREMENT_FIELDS, finite_values, strict=True)
    )
    for unrelated_field, expected in expected_measurements.items():
        if unrelated_field == field:
            continue
        assert row[unrelated_field] == str(expected)
        assert extracted_stage[unrelated_field] == expected


@pytest.mark.property
@given(environment_note=_structure_sensitive_notes())
def test_property_3_environment_notes_cannot_alter_report_structure(
    environment_note: str,
) -> None:
    """Feature: pipeline-hardening, Property 3: Environment notes cannot alter report structure.

    **Validates: Requirements 5.12, 10.2, 10.9**
    """

    measurements = [
        index + 0.125 for index in range(len(STAGE_MEASUREMENT_FIELDS))
    ]
    report = render_report(
        _single_stage_result(
            measurements,
            environment_note=environment_note,
        )
    )
    lines = report.splitlines()

    assert [line for line in lines if line.startswith("#")] == [
        "# Benchmark Report",
        "## Run Metadata",
        "## Stage Results",
        "## Methodology",
        "## Embedded Run Result",
    ]
    assert sum(line.startswith("|") for line in lines) == 14
    assert [line for line in lines if line.startswith("```")] == [
        RESULT_BLOCK_OPEN,
        RESULT_BLOCK_CLOSE,
    ]
    assert (
        extract_run_result(report)["metadata"]["environment_note"]
        == environment_note
    )
