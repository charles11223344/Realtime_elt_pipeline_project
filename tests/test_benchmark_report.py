"""Unit tests for canonical, pure benchmark report rendering."""

import builtins
import copy
import json
import os
import time

import pytest

from scripts.benchmark_report import (
    DLQ_CHECK_FIELDS,
    RESULT_BLOCK_CLOSE,
    RESULT_BLOCK_OPEN,
    RUN_METADATA_FIELDS,
    RUN_RESULT_FIELDS,
    STAGE_RESULT_FIELDS,
    extract_run_result,
    render_report,
    validate_run_result,
)


def _valid_result():
    return {
        "metadata": {
            "run_start_utc": "2025-01-02T03:04:05Z",
            "aws_region": "us-east-1",
            "open_shard_count": 1,
            "target_rates": [100, 500],
            "stage_duration_seconds": 30,
            "simulated_user_count": 50,
            "worker_thread_count": 8,
            "api_probe_sample_count": 20,
            "environment_note": "offline fixture",
        },
        "stages": [
            {
                "target_eps": 100,
                "sent": 3000,
                "accepted": 2998,
                "failed": 2,
                "throttled": 1,
                "achieved_eps": 99.875,
                "put_records_p50_ms": 1.25,
                "put_records_p99_ms": 4.5,
                "client_mean_ms": 8.75,
                "client_p99_ms": 12.125,
                "server_mean_ms": 2.5,
                "server_p99_ms": 3.75,
                "feature_freshness_mean_ms": 250.5,
            }
        ],
        "dlq_check": {
            "valid_events_sent": 99,
            "events_counted": 99,
            "poison_pill_found": True,
            "passed": True,
        },
    }


def _stage_cells(report: str) -> dict[str, str]:
    lines = report.splitlines()
    header_index = lines.index("| " + " | ".join(STAGE_RESULT_FIELDS) + " |")
    values = lines[header_index + 2][2:-2].split(" | ")
    return dict(zip(STAGE_RESULT_FIELDS, values, strict=True))


def test_validation_rebuilds_exact_allowlisted_schemas_and_copies_lists():
    source = _valid_result()
    source["stages"][0].pop("client_mean_ms")
    validated = validate_run_result(source)

    assert tuple(validated) == RUN_RESULT_FIELDS
    assert tuple(validated["metadata"]) == RUN_METADATA_FIELDS
    assert tuple(validated["stages"][0]) == STAGE_RESULT_FIELDS
    assert tuple(validated["dlq_check"]) == DLQ_CHECK_FIELDS
    assert validated["stages"][0]["client_mean_ms"] is None
    assert "client_mean_ms" not in source["stages"][0]

    source["metadata"]["target_rates"].append(1200)
    assert validated["metadata"]["target_rates"] == [100, 500]


@pytest.mark.parametrize("location", ["run", "metadata", "stage", "dlq"])
def test_validation_rejects_unallowlisted_fields_at_every_schema_level(location):
    result = _valid_result()
    target = {
        "run": result,
        "metadata": result["metadata"],
        "stage": result["stages"][0],
        "dlq": result["dlq_check"],
    }[location]
    target["resource_arn"] = "must-not-enter-the-report"

    with pytest.raises(ValueError, match="unexpected fields: resource_arn"):
        validate_run_result(result)


@pytest.mark.parametrize(
    "mutation, expected_message",
    [
        (lambda result: result.pop("metadata"), "missing required fields: metadata"),
        (
            lambda result: result["metadata"].pop("aws_region"),
            "missing required fields: aws_region",
        ),
        (
            lambda result: result["stages"][0].pop("accepted"),
            "missing required fields: accepted",
        ),
        (
            lambda result: result["dlq_check"].pop("passed"),
            "missing required fields: passed",
        ),
    ],
)
def test_validation_rejects_missing_required_fields(mutation, expected_message):
    result = _valid_result()
    mutation(result)

    with pytest.raises(ValueError, match=expected_message):
        validate_run_result(result)


@pytest.mark.parametrize(
    "mutation, expected_message",
    [
        (
            lambda result: result["metadata"].update(open_shard_count=True),
            "metadata.open_shard_count must be an integer",
        ),
        (
            lambda result: result["metadata"].update(target_rates=(100, 500)),
            "metadata.target_rates must be an array",
        ),
        (
            lambda result: result["stages"][0].update(target_eps=True),
            "stages\\[0\\].target_eps must be an integer",
        ),
        (
            lambda result: result["stages"][0].update(client_mean_ms="8.5"),
            "stages\\[0\\].client_mean_ms must be a number or null",
        ),
        (
            lambda result: result["dlq_check"].update(poison_pill_found=1),
            "dlq_check.poison_pill_found must be a boolean",
        ),
    ],
)
def test_validation_rejects_values_outside_exact_field_types(
    mutation, expected_message
):
    result = _valid_result()
    mutation(result)

    with pytest.raises(ValueError, match=expected_message):
        validate_run_result(result)


def test_renderer_is_deterministic_input_only_and_non_mutating(monkeypatch):
    result = _valid_result()
    original = copy.deepcopy(result)
    expected = render_report(result)

    def unexpected_access(*_args, **_kwargs):
        raise AssertionError("renderer accessed process or filesystem state")

    with monkeypatch.context() as isolated:
        isolated.setattr(builtins, "open", unexpected_access)
        isolated.setattr(os, "getenv", unexpected_access)
        isolated.setattr(time, "time", unexpected_access)
        assert render_report(result) == expected

    assert result == original


def test_report_has_fixed_sections_complete_tables_and_methodology_boundaries():
    report = render_report(_valid_result())
    headings = [line for line in report.splitlines() if line.startswith("#")]

    assert headings == [
        "# Benchmark Report",
        "## Run Metadata",
        "## Stage Results",
        "## DLQ Check",
        "## Methodology",
        "## Embedded Run Result",
    ]

    metadata_section = report.split("## Run Metadata\n", 1)[1].split(
        "## Stage Results", 1
    )[0]
    for field in RUN_METADATA_FIELDS:
        assert f"| {field} |" in metadata_section

    assert "| " + " | ".join(STAGE_RESULT_FIELDS) + " |" in report
    methodology = report.split("## Methodology\n", 1)[1].split(
        "## Embedded Run Result", 1
    )[0]
    for field in STAGE_RESULT_FIELDS:
        assert f"`{field}`" in methodology
    assert "DynamoDB query, feature merge, and scoring inside the Prediction API" in methodology
    assert "Client latency adds the load-generator network path" in methodology
    assert "API probes run sequentially after each stage" in methodology
    assert "PutRecords latency is measured per call of at most 500 records" in methodology
    assert "overstate feature freshness by at most 999 milliseconds" in methodology

    assert report.count(RESULT_BLOCK_OPEN) == 1
    assert [line for line in report.splitlines() if line.startswith("```")] == [
        RESULT_BLOCK_OPEN,
        RESULT_BLOCK_CLOSE,
    ]


@pytest.mark.parametrize(
    "passed, poison_found, expected_outcome",
    [(True, True, "pass"), (False, False, "fail")],
)
def test_dlq_only_reports_render_discovery_and_pass_or_fail_outcome(
    passed, poison_found, expected_outcome
):
    result = _valid_result()
    result["stages"] = []
    result["dlq_check"]["passed"] = passed
    result["dlq_check"]["poison_pill_found"] = poison_found

    report = render_report(result)

    assert "_No ramp stages were recorded._" in report
    expected_row = (
        "| 99 | 99 | "
        + ("true" if poison_found else "false")
        + f" | {expected_outcome} |"
    )
    assert expected_row in report
    assert extract_run_result(report)["dlq_check"] == result["dlq_check"]


def test_absent_null_and_non_finite_measurements_render_unavailable_and_embed_null():
    result = _valid_result()
    result.pop("dlq_check")
    stage = result["stages"][0]
    stage.pop("achieved_eps")
    stage.update(
        put_records_p50_ms=None,
        put_records_p99_ms=float("nan"),
        client_mean_ms=float("inf"),
        client_p99_ms=float("-inf"),
        server_mean_ms=12.5,
        server_p99_ms=0,
        feature_freshness_mean_ms=1e-6,
    )

    report = render_report(result)
    cells = _stage_cells(report)

    for field in (
        "achieved_eps",
        "put_records_p50_ms",
        "put_records_p99_ms",
        "client_mean_ms",
        "client_p99_ms",
    ):
        assert cells[field] == "n/a"
    assert cells["server_mean_ms"] == "12.5"
    assert cells["server_p99_ms"] == "0"
    assert cells["feature_freshness_mean_ms"] == "1e-06"
    assert "NaN" not in report
    assert "Infinity" not in report

    extracted_stage = extract_run_result(report)["stages"][0]
    for field in (
        "achieved_eps",
        "put_records_p50_ms",
        "put_records_p99_ms",
        "client_mean_ms",
        "client_p99_ms",
    ):
        assert extracted_stage[field] is None
    assert extracted_stage["server_mean_ms"] == 12.5
    assert extracted_stage["feature_freshness_mean_ms"] == 1e-6


@pytest.mark.parametrize(
    "result",
    [
        {
            "metadata": _valid_result()["metadata"],
            "stages": [],
        },
        {
            "metadata": _valid_result()["metadata"],
            "stages": [],
            "dlq_check": None,
        },
    ],
)
def test_empty_run_result_is_rejected(result):
    with pytest.raises(ValueError, match="at least one stage or a DLQ check"):
        render_report(result)


def test_finite_and_null_result_round_trips_exactly():
    result = _valid_result()
    result["stages"][0]["client_mean_ms"] = None
    result["metadata"]["environment_note"] = None

    assert extract_run_result(render_report(result)) == validate_run_result(result)


def test_mapping_insertion_order_does_not_change_report():
    result = _valid_result()
    reordered = {
        "dlq_check": dict(reversed(list(result["dlq_check"].items()))),
        "stages": [dict(reversed(list(result["stages"][0].items())))],
        "metadata": dict(reversed(list(result["metadata"].items()))),
    }

    assert render_report(reordered) == render_report(result)


def test_extractor_accepts_crlf_report_line_endings():
    result = _valid_result()
    crlf_report = render_report(result).replace("\n", "\r\n")

    assert extract_run_result(crlf_report) == validate_run_result(result)


@pytest.mark.parametrize(
    "report",
    [
        "# Benchmark Report\n",
        f"{RESULT_BLOCK_OPEN}\n{{not-json\n{RESULT_BLOCK_CLOSE}\n",
        f"{RESULT_BLOCK_OPEN}\n{{}}\n",
    ],
)
def test_extractor_rejects_missing_or_malformed_result_blocks(report):
    with pytest.raises(ValueError):
        extract_run_result(report)


def test_extractor_rejects_ambiguous_and_noncanonical_result_blocks():
    result = _valid_result()
    report = render_report(result)
    block = report[report.index(RESULT_BLOCK_OPEN) :]

    with pytest.raises(ValueError, match="exactly one"):
        extract_run_result(report + "\n" + block)

    minified = json.dumps(validate_run_result(result), separators=(",", ":"))
    noncanonical = (
        "# Benchmark Report\n\n"
        f"{RESULT_BLOCK_OPEN}\n{minified}\n{RESULT_BLOCK_CLOSE}\n"
    )
    with pytest.raises(ValueError, match="not canonical"):
        extract_run_result(noncanonical)


def test_environment_note_cannot_change_headings_rows_or_fences():
    hostile_note = (
        "环境 😀 | `code` # heading\r\n"
        "## injected\n```json benchmark-result\n{}\n```"
        "\u0085next\u2028other\u2029last"
    )
    safe_result = _valid_result()
    hostile_result = _valid_result()
    safe_result["metadata"]["environment_note"] = "safe"
    hostile_result["metadata"]["environment_note"] = hostile_note

    safe_report = render_report(safe_result)
    hostile_report = render_report(hostile_result)

    def structure(report):
        lines = report.splitlines()
        return (
            [line for line in lines if line.startswith("#")],
            len([line for line in lines if line.startswith("|")]),
            [line for line in lines if line.startswith("```")],
        )

    assert structure(hostile_report) == structure(safe_report)
    assert extract_run_result(hostile_report)["metadata"]["environment_note"] == hostile_note

    visible_row = next(
        line
        for line in hostile_report.splitlines()
        if line.startswith("| environment_note |")
    )
    for escaped in (
        "&#124;",
        "&#96;",
        "&#35;",
        "&#13;",
        "&#10;",
        "&#133;",
        "&#8232;",
        "&#8233;",
    ):
        assert escaped in visible_row
    assert "injected" in visible_row
