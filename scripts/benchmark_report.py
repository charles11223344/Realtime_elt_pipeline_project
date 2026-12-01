"""Pure validation, rendering, and extraction for benchmark reports."""

from __future__ import annotations

from collections.abc import Mapping
import json
import math
import re
from typing import NotRequired, TypeAlias, TypedDict, cast


Number: TypeAlias = int | float


class RunMetadata(TypedDict):
    """Allowlisted metadata recorded once for a benchmark run."""

    run_start_utc: str
    aws_region: str
    open_shard_count: int
    target_rates: list[int]
    stage_duration_seconds: int
    simulated_user_count: int
    worker_thread_count: int
    api_probe_sample_count: int | None
    environment_note: str | None


class StageResult(TypedDict):
    """Allowlisted counters and measurements for one ramp stage."""

    target_eps: int
    sent: int
    accepted: int
    failed: int
    throttled: int
    achieved_eps: NotRequired[Number | None]
    put_records_p50_ms: NotRequired[Number | None]
    put_records_p99_ms: NotRequired[Number | None]
    client_mean_ms: NotRequired[Number | None]
    client_p99_ms: NotRequired[Number | None]
    server_mean_ms: NotRequired[Number | None]
    server_p99_ms: NotRequired[Number | None]
    feature_freshness_mean_ms: NotRequired[Number | None]


class DLQCheckResult(TypedDict):
    """Allowlisted outcome from one poison-pill verification."""

    valid_events_sent: int
    events_counted: int
    poison_pill_found: bool
    passed: bool


class RunResult(TypedDict):
    """Complete allowlisted input to the benchmark report renderer."""

    metadata: RunMetadata
    stages: list[StageResult]
    dlq_check: NotRequired[DLQCheckResult | None]


RUN_METADATA_FIELDS = (
    "run_start_utc",
    "aws_region",
    "open_shard_count",
    "target_rates",
    "stage_duration_seconds",
    "simulated_user_count",
    "worker_thread_count",
    "api_probe_sample_count",
    "environment_note",
)
STAGE_COUNT_FIELDS = (
    "target_eps",
    "sent",
    "accepted",
    "failed",
    "throttled",
)
STAGE_MEASUREMENT_FIELDS = (
    "achieved_eps",
    "put_records_p50_ms",
    "put_records_p99_ms",
    "client_mean_ms",
    "client_p99_ms",
    "server_mean_ms",
    "server_p99_ms",
    "feature_freshness_mean_ms",
)
STAGE_RESULT_FIELDS = STAGE_COUNT_FIELDS + STAGE_MEASUREMENT_FIELDS
DLQ_CHECK_FIELDS = (
    "valid_events_sent",
    "events_counted",
    "poison_pill_found",
    "passed",
)
RUN_RESULT_FIELDS = ("metadata", "stages", "dlq_check")

RESULT_BLOCK_OPEN = "```json benchmark-result"
RESULT_BLOCK_CLOSE = "```"

_METHODOLOGY_DEFINITIONS = (
    "- `target_eps` (events/second): configured event-send target for the stage.",
    "- `sent` (records): records submitted during the stage.",
    "- `accepted` (records): submitted records not reported as failed.",
    "- `failed` (records): records reported as failed by PutRecords.",
    "- `throttled` (records): failed records attributed to throughput throttling.",
    "- `achieved_eps` (events/second): accepted records divided by elapsed stage time.",
    "- `put_records_p50_ms` (milliseconds): median PutRecords call latency.",
    "- `put_records_p99_ms` (milliseconds): 99th-percentile PutRecords call latency.",
    "- `client_mean_ms` (milliseconds): mean client round-trip latency for API probes.",
    "- `client_p99_ms` (milliseconds): 99th-percentile client round-trip latency for API probes.",
    "- `server_mean_ms` (milliseconds): mean server inference latency reported by the Prediction API.",
    "- `server_p99_ms` (milliseconds): 99th-percentile server inference latency reported by the Prediction API.",
    "- `feature_freshness_mean_ms` (milliseconds): mean reported feature freshness for API probes.",
)
_METHODOLOGY_BOUNDARIES = (
    "- Server inference latency covers the DynamoDB query, feature merge, and scoring inside the Prediction API.",
    "- Client latency adds the load-generator network path to server inference work.",
    "- API probes run sequentially after each stage.",
    "- PutRecords latency is measured per call of at most 500 records.",
    "- Whole-second event timestamps can overstate feature freshness by at most 999 milliseconds.",
)


def _mapping(value: object, path: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{path} must be an object")
    for key in value:
        if not isinstance(key, str):
            raise ValueError(f"{path} field names must be strings")
    return cast(Mapping[str, object], value)


def _check_fields(
    value: object,
    *,
    path: str,
    required: tuple[str, ...],
    allowed: tuple[str, ...],
) -> Mapping[str, object]:
    result = _mapping(value, path)
    actual = set(result)
    missing = set(required) - actual
    unexpected = actual - set(allowed)
    if missing:
        names = ", ".join(sorted(missing))
        raise ValueError(f"{path} is missing required fields: {names}")
    if unexpected:
        names = ", ".join(sorted(unexpected))
        raise ValueError(f"{path} has unexpected fields: {names}")
    return result


def _string(value: object, path: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{path} must be a string")
    return value


def _integer(value: object, path: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{path} must be an integer")
    return value


def _boolean(value: object, path: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{path} must be a boolean")
    return value


def _measurement(value: object, path: str) -> Number | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{path} must be a number or null")
    return value


def _validate_metadata(value: object) -> RunMetadata:
    source = _check_fields(
        value,
        path="metadata",
        required=RUN_METADATA_FIELDS,
        allowed=RUN_METADATA_FIELDS,
    )
    target_rates = source["target_rates"]
    if not isinstance(target_rates, list):
        raise ValueError("metadata.target_rates must be an array")

    result: RunMetadata = {
        "run_start_utc": _string(source["run_start_utc"], "metadata.run_start_utc"),
        "aws_region": _string(source["aws_region"], "metadata.aws_region"),
        "open_shard_count": _integer(
            source["open_shard_count"], "metadata.open_shard_count"
        ),
        "target_rates": [
            _integer(rate, f"metadata.target_rates[{index}]")
            for index, rate in enumerate(target_rates)
        ],
        "stage_duration_seconds": _integer(
            source["stage_duration_seconds"], "metadata.stage_duration_seconds"
        ),
        "simulated_user_count": _integer(
            source["simulated_user_count"], "metadata.simulated_user_count"
        ),
        "worker_thread_count": _integer(
            source["worker_thread_count"], "metadata.worker_thread_count"
        ),
        "api_probe_sample_count": (
            None
            if source["api_probe_sample_count"] is None
            else _integer(
                source["api_probe_sample_count"],
                "metadata.api_probe_sample_count",
            )
        ),
        "environment_note": (
            None
            if source["environment_note"] is None
            else _string(source["environment_note"], "metadata.environment_note")
        ),
    }
    return result


def _validate_stage(value: object, index: int) -> StageResult:
    path = f"stages[{index}]"
    source = _check_fields(
        value,
        path=path,
        required=STAGE_COUNT_FIELDS,
        allowed=STAGE_RESULT_FIELDS,
    )
    result: dict[str, object] = {
        field: _integer(source[field], f"{path}.{field}")
        for field in STAGE_COUNT_FIELDS
    }
    for field in STAGE_MEASUREMENT_FIELDS:
        result[field] = (
            _measurement(source[field], f"{path}.{field}")
            if field in source
            else None
        )
    return cast(StageResult, result)


def _validate_dlq_check(value: object) -> DLQCheckResult:
    source = _check_fields(
        value,
        path="dlq_check",
        required=DLQ_CHECK_FIELDS,
        allowed=DLQ_CHECK_FIELDS,
    )
    return {
        "valid_events_sent": _integer(
            source["valid_events_sent"], "dlq_check.valid_events_sent"
        ),
        "events_counted": _integer(
            source["events_counted"], "dlq_check.events_counted"
        ),
        "poison_pill_found": _boolean(
            source["poison_pill_found"], "dlq_check.poison_pill_found"
        ),
        "passed": _boolean(source["passed"], "dlq_check.passed"),
    }


def validate_run_result(value: object) -> RunResult:
    """Validate and defensively rebuild a result in canonical field order.

    Measurement fields may be absent, null, finite, or non-finite. Missing
    measurements are normalized to null. Unknown fields and invalid field types
    are rejected at every schema level.
    """

    source = _check_fields(
        value,
        path="run result",
        required=("metadata", "stages"),
        allowed=RUN_RESULT_FIELDS,
    )
    stages = source["stages"]
    if not isinstance(stages, list):
        raise ValueError("stages must be an array")

    dlq_source = source.get("dlq_check")
    result: RunResult = {
        "metadata": _validate_metadata(source["metadata"]),
        "stages": [
            _validate_stage(stage, index) for index, stage in enumerate(stages)
        ],
        "dlq_check": (
            None if dlq_source is None else _validate_dlq_check(dlq_source)
        ),
    }
    if not result["stages"] and result["dlq_check"] is None:
        raise ValueError("run result must contain at least one stage or a DLQ check")
    return result


def _json_compatible(result: RunResult) -> RunResult:
    stages: list[StageResult] = []
    for stage in result["stages"]:
        normalized: dict[str, object] = {
            field: stage[field] for field in STAGE_COUNT_FIELDS
        }
        for field in STAGE_MEASUREMENT_FIELDS:
            value = stage[field]
            normalized[field] = (
                None
                if isinstance(value, float) and not math.isfinite(value)
                else value
            )
        stages.append(cast(StageResult, normalized))

    return {
        "metadata": {
            field: (
                list(result["metadata"][field])
                if field == "target_rates"
                else result["metadata"][field]
            )
            for field in RUN_METADATA_FIELDS
        },
        "stages": stages,
        "dlq_check": (
            None
            if result["dlq_check"] is None
            else {
                field: result["dlq_check"][field] for field in DLQ_CHECK_FIELDS
            }
        ),
    }


def _table_escape(value: str) -> str:
    replacements = {
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        "|": "&#124;",
        "`": "&#96;",
        "#": "&#35;",
        "\\": "&#92;",
    }
    escaped: list[str] = []
    for character in value:
        codepoint = ord(character)
        if character in replacements:
            escaped.append(replacements[character])
        elif codepoint < 32 or codepoint == 127 or character in "\u0085\u2028\u2029":
            escaped.append(f"&#{codepoint};")
        else:
            escaped.append(character)
    return "".join(escaped)


def _display(value: object) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, float) and not math.isfinite(value):
        return "n/a"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, list):
        return _table_escape(json.dumps(value, separators=(",", ":")))
    return _table_escape(str(value))


def _table_header(fields: tuple[str, ...]) -> list[str]:
    return [
        "| " + " | ".join(fields) + " |",
        "| " + " | ".join("---" for _ in fields) + " |",
    ]


def _render_metadata(metadata: RunMetadata) -> str:
    lines = ["## Run Metadata", "", "| Field | Value |", "| --- | --- |"]
    lines.extend(
        f"| {field} | {_display(metadata[field])} |"
        for field in RUN_METADATA_FIELDS
    )
    return "\n".join(lines)


def _render_stages(stages: list[StageResult]) -> str:
    lines = ["## Stage Results", "", *_table_header(STAGE_RESULT_FIELDS)]
    lines.extend(
        "| " + " | ".join(_display(stage[field]) for field in STAGE_RESULT_FIELDS) + " |"
        for stage in stages
    )
    if not stages:
        lines.extend(["", "_No ramp stages were recorded._"])
    return "\n".join(lines)


def _render_dlq_check(result: DLQCheckResult) -> str:
    values = (
        str(result["valid_events_sent"]),
        str(result["events_counted"]),
        "true" if result["poison_pill_found"] else "false",
        "pass" if result["passed"] else "fail",
    )
    lines = ["## DLQ Check", "", *_table_header(DLQ_CHECK_FIELDS)]
    lines.append("| " + " | ".join(values) + " |")
    return "\n".join(lines)


def _render_methodology() -> str:
    return "\n".join(
        [
            "## Methodology",
            "",
            *_METHODOLOGY_DEFINITIONS,
            "",
            *_METHODOLOGY_BOUNDARIES,
        ]
    )


def _serialize_result(result: RunResult) -> str:
    return json.dumps(
        result,
        ensure_ascii=True,
        allow_nan=False,
        indent=2,
        separators=(",", ": "),
    )


def render_report(value: object) -> str:
    """Render a deterministic Markdown report using only ``value``."""

    result = validate_run_result(value)
    embedded_result = _json_compatible(result)
    sections = [
        "# Benchmark Report",
        _render_metadata(result["metadata"]),
        _render_stages(result["stages"]),
    ]
    if result["dlq_check"] is not None:
        sections.append(_render_dlq_check(result["dlq_check"]))
    sections.extend(
        [
            _render_methodology(),
            "\n".join(
                [
                    "## Embedded Run Result",
                    "",
                    RESULT_BLOCK_OPEN,
                    _serialize_result(embedded_result),
                    RESULT_BLOCK_CLOSE,
                ]
            ),
        ]
    )
    return "\n\n".join(sections) + "\n"


_RESULT_BLOCK_PATTERN = re.compile(
    rf"(?ms)^{re.escape(RESULT_BLOCK_OPEN)}\n(?P<payload>.*?)\n"
    rf"{re.escape(RESULT_BLOCK_CLOSE)}(?=\n|\Z)"
)
_RESULT_BLOCK_OPEN_PATTERN = re.compile(
    rf"(?m)^{re.escape(RESULT_BLOCK_OPEN)}$"
)


def _reject_json_constant(token: str) -> object:
    raise ValueError(f"non-standard JSON constant {token}")


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON field {key}")
        result[key] = value
    return result


def extract_run_result(report: str) -> RunResult:
    """Extract and validate the one canonical embedded result block."""

    if not isinstance(report, str):
        raise ValueError("report must be text")
    normalized = report.replace("\r\n", "\n")
    if len(_RESULT_BLOCK_OPEN_PATTERN.findall(normalized)) != 1:
        raise ValueError("report must contain exactly one benchmark result block")
    matches = list(_RESULT_BLOCK_PATTERN.finditer(normalized))
    if len(matches) != 1:
        raise ValueError("report contains a malformed benchmark result block")

    payload = matches[0].group("payload")
    try:
        decoded = json.loads(
            payload,
            object_pairs_hook=_unique_json_object,
            parse_constant=_reject_json_constant,
        )
    except (json.JSONDecodeError, ValueError) as exc:
        raise ValueError("benchmark result block must contain valid JSON") from exc

    result = validate_run_result(decoded)
    canonical_payload = _serialize_result(_json_compatible(result))
    if payload != canonical_payload:
        raise ValueError("benchmark result block is not canonical")
    return result
