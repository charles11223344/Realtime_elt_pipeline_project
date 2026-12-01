"""Kinesis throughput benchmark, API probes, and DLQ verification.

Ramp mode remains the default. ``--verify-dlq`` alone preserves the legacy
DLQ-only mode; combine it with ``--run-ramp`` to verify the DLQ before running
ramp stages. Supplying ``--report`` writes one canonical benchmark report only
after every requested operation succeeds.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import random
import statistics
import tempfile
import time
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import TextIO, cast

import boto3
from boto3.dynamodb.conditions import Key
from botocore.config import Config

if __package__:
    from .benchmark_report import (
        DLQCheckResult,
        RunMetadata,
        RunResult,
        StageResult,
        render_report,
        validate_run_result,
    )
else:  # pragma: no cover - exercised by direct ``python scripts/load_test.py`` use
    from benchmark_report import (  # type: ignore[no-redef]
        DLQCheckResult,
        RunMetadata,
        RunResult,
        StageResult,
        render_report,
        validate_run_result,
    )


MAX_RECORDS_PER_CALL = 500
DLQ_VALID_EVENT_COUNT = 99
DEFAULT_RATES = (100, 500, 1200)


@dataclass(frozen=True)
class LoadTestConfig:
    """Validated command-line settings and selected execution modes."""

    stream: str
    rates: tuple[int, ...]
    duration: int
    users: int
    workers: int
    api_url: str | None
    api_samples: int
    verify_dlq: bool
    run_ramp: bool
    table: str | None
    dlq_url: str | None
    wait_sec: int
    report: Path | None
    environment_note: str | None


class DLQVerificationFailed(RuntimeError):
    """Raised when a completed DLQ check does not pass."""


def _positive_integer(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return parsed


def _non_negative_integer(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if parsed < 0:
        raise argparse.ArgumentTypeError("must be non-negative")
    return parsed


def _positive_rates(value: str) -> tuple[int, ...]:
    parts = value.split(",")
    if not parts or any(not part.strip() for part in parts):
        raise argparse.ArgumentTypeError(
            "rates must be a comma-separated list of positive integers"
        )

    rates: list[int] = []
    for part in parts:
        try:
            rate = int(part)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(
                "rates must be a comma-separated list of positive integers"
            ) from exc
        if rate < 1:
            raise argparse.ArgumentTypeError("every rate must be positive")
        rates.append(rate)
    return tuple(rates)


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI parser without constructing any AWS client."""

    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--stream", required=True)
    parser.add_argument(
        "--rates",
        type=_positive_rates,
        default=DEFAULT_RATES,
        help="Comma-separated positive events/sec stages",
    )
    parser.add_argument(
        "--duration",
        type=_positive_integer,
        default=30,
        help="Seconds per stage (at least 1)",
    )
    parser.add_argument("--users", type=_positive_integer, default=500)
    parser.add_argument("--workers", type=_positive_integer, default=16)
    parser.add_argument("--api-url")
    parser.add_argument("--api-samples", type=_positive_integer, default=200)
    parser.add_argument(
        "--verify-dlq",
        action="store_true",
        help="Run DLQ verification; by itself this remains DLQ-only mode",
    )
    parser.add_argument(
        "--run-ramp",
        action="store_true",
        help="Run ramp stages after --verify-dlq (or explicitly select ramp mode)",
    )
    parser.add_argument("--table")
    parser.add_argument("--dlq-url")
    parser.add_argument("--wait-sec", type=_non_negative_integer, default=60)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--environment-note")
    return parser


def parse_cli_args(argv: Sequence[str] | None = None) -> LoadTestConfig:
    """Parse and validate all CLI inputs before an AWS client can be created."""

    parser = build_parser()
    args = parser.parse_args(argv)
    if args.verify_dlq and not (args.table and args.dlq_url):
        parser.error("--verify-dlq requires --table and --dlq-url")

    return LoadTestConfig(
        stream=args.stream,
        rates=tuple(args.rates),
        duration=args.duration,
        users=args.users,
        workers=args.workers,
        api_url=args.api_url,
        api_samples=args.api_samples,
        verify_dlq=args.verify_dlq,
        run_ramp=args.run_ramp or not args.verify_dlq,
        table=args.table,
        dlq_url=args.dlq_url,
        wait_sec=args.wait_sec,
        report=args.report,
        environment_note=args.environment_note,
    )


def create_kinesis_client(workers: int):
    """Construct the send-capable client after CLI validation succeeds."""

    return boto3.client(
        "kinesis",
        config=Config(
            max_pool_connections=workers * 2,
            retries={"max_attempts": 1, "mode": "standard"},
        ),
    )


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return float("nan")
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, round(pct / 100 * (len(ordered) - 1))))
    return ordered[idx]


def make_event(user_id: str, now: int) -> dict[str, object]:
    etype = random.choices(["view", "click", "purchase"], weights=[70, 27, 3])[0]
    return {"user_id": user_id, "event_type": etype, "timestamp": now}


def put_chunk(
    kinesis,
    stream: str,
    records: list[dict[str, object]],
    *,
    monotonic: Callable[[], float] | None = None,
) -> dict[str, float | int]:
    monotonic = monotonic or time.perf_counter
    started = monotonic()
    try:
        response = kinesis.put_records(StreamName=stream, Records=records)
    except kinesis.exceptions.ProvisionedThroughputExceededException:
        return {
            "latency_ms": (monotonic() - started) * 1000,
            "failed": len(records),
            "throttled": len(records),
        }
    latency_ms = (monotonic() - started) * 1000
    throttled = sum(
        1
        for record in response["Records"]
        if record.get("ErrorCode") == "ProvisionedThroughputExceededException"
    )
    return {
        "latency_ms": latency_ms,
        "failed": response.get("FailedRecordCount", 0),
        "throttled": throttled,
    }


def _epoch_seconds(wall_time: Callable[[], float]) -> int:
    value = int(wall_time())
    if value < 1:
        raise ValueError("event time must be a positive epoch second")
    return value


def run_stage(
    kinesis,
    stream: str,
    rate: int,
    duration: int,
    users: int,
    workers: int,
    *,
    wall_time: Callable[[], float] | None = None,
    monotonic: Callable[[], float] | None = None,
    sleeper: Callable[[float], None] | None = None,
) -> dict[str, int | float]:
    """Run one stage with bounded PutRecords batches and epoch-second events."""

    if rate < 1 or duration < 1 or users < 1 or workers < 1:
        raise ValueError("rate, duration, users, and workers must be positive")

    wall_time = wall_time or time.time
    monotonic = monotonic or time.perf_counter
    sleeper = sleeper or time.sleep
    results: list[dict[str, float | int]] = []
    user_ids = [f"load-{index}" for index in range(users)]
    stage_start = monotonic()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for second in range(duration):
            tick = stage_start + second
            now = _epoch_seconds(wall_time)
            records: list[dict[str, object]] = []
            for _ in range(rate):
                user_id = random.choice(user_ids)
                records.append(
                    {
                        "Data": json.dumps(make_event(user_id, now)).encode(),
                        "PartitionKey": user_id,
                    }
                )
            chunks = [
                records[index : index + MAX_RECORDS_PER_CALL]
                for index in range(0, len(records), MAX_RECORDS_PER_CALL)
            ]
            futures = [
                pool.submit(
                    put_chunk,
                    kinesis,
                    stream,
                    chunk,
                    monotonic=monotonic,
                )
                for chunk in chunks
            ]
            results.extend(future.result() for future in futures)
            sleep_for = tick + 1 - monotonic()
            if sleep_for > 0:
                sleeper(sleep_for)

    elapsed = monotonic() - stage_start
    if elapsed <= 0:
        raise RuntimeError("stage timer did not advance")
    sent = rate * duration
    failed = sum(int(result["failed"]) for result in results)
    latencies = [float(result["latency_ms"]) for result in results]
    return {
        "target_eps": rate,
        "sent": sent,
        "accepted": sent - failed,
        "failed": failed,
        "throttled": sum(int(result["throttled"]) for result in results),
        "achieved_eps": round((sent - failed) / elapsed, 1),
        "put_records_p50_ms": round(percentile(latencies, 50), 1),
        "put_records_p99_ms": round(percentile(latencies, 99), 1),
    }


def probe_api(api_url: str, user_id: str, samples: int) -> dict[str, float | None]:
    latencies: list[float] = []
    server_latencies: list[float] = []
    freshness: list[float] = []
    for _ in range(samples):
        started = time.perf_counter()
        with urllib.request.urlopen(
            f"{api_url.rstrip('/')}/predict/{user_id}", timeout=10
        ) as response:
            body = json.loads(response.read())
        latencies.append((time.perf_counter() - started) * 1000)
        server_latencies.append(body["inference_latency_ms"])
        if body.get("feature_freshness_ms") is not None:
            freshness.append(body["feature_freshness_ms"])
    return {
        "client_mean_ms": round(statistics.mean(latencies), 1),
        "client_p99_ms": round(percentile(latencies, 99), 1),
        "server_mean_ms": round(statistics.mean(server_latencies), 2),
        "server_p99_ms": round(percentile(server_latencies, 99), 2),
        "feature_freshness_mean_ms": (
            round(statistics.mean(freshness), 1) if freshness else None
        ),
    }


def verify_dlq(
    kinesis,
    stream: str,
    table_name: str,
    dlq_url: str,
    wait_sec: int,
    *,
    wall_time: Callable[[], float] | None = None,
    sleeper: Callable[[float], None] | None = None,
    dynamodb_resource_factory: Callable[[], object] | None = None,
    sqs_client_factory: Callable[[], object] | None = None,
) -> dict[str, object]:
    """Send 99 valid events and one poison record, then verify downstream state."""

    wall_time = wall_time or time.time
    sleeper = sleeper or time.sleep
    dynamodb_resource_factory = dynamodb_resource_factory or (
        lambda: boto3.resource("dynamodb")
    )
    sqs_client_factory = sqs_client_factory or (lambda: boto3.client("sqs"))

    user_id = f"dlq-test-{uuid.uuid4().hex[:8]}"
    now = _epoch_seconds(wall_time)
    marker = f"POISON-{uuid.uuid4().hex[:8]}"
    records: list[dict[str, object]] = [
        {
            "Data": json.dumps(
                {"user_id": user_id, "event_type": "view", "timestamp": now}
            ).encode(),
            "PartitionKey": user_id,
        }
        for _ in range(DLQ_VALID_EVENT_COUNT)
    ]
    records.insert(
        50,
        {
            "Data": f'{{"user_id": "{user_id}", "{marker}"'.encode(),
            "PartitionKey": user_id,
        },
    )
    response = kinesis.put_records(StreamName=stream, Records=records)
    if response.get("FailedRecordCount"):
        raise SystemExit(
            f"put_records rejected {response['FailedRecordCount']} records; retry later"
        )

    table = dynamodb_resource_factory().Table(table_name)
    sqs = sqs_client_factory()
    deadline = wall_time() + wait_sec
    total = 0
    found_marker = False
    while wall_time() < deadline and not (
        total == DLQ_VALID_EVENT_COUNT and found_marker
    ):
        items = table.query(
            KeyConditionExpression=Key("user_id").eq(user_id),
            ConsistentRead=True,
        )["Items"]
        total = sum(int(item.get("total_events", 0)) for item in items)
        messages = sqs.receive_message(
            QueueUrl=dlq_url, MaxNumberOfMessages=10, WaitTimeSeconds=2
        ).get("Messages", [])
        for message in messages:
            if marker in message["Body"]:
                found_marker = True
                sqs.delete_message(
                    QueueUrl=dlq_url, ReceiptHandle=message["ReceiptHandle"]
                )
        sleeper(1)
    return {
        "user_id": user_id,
        "dynamodb_total_events": total,
        "poison_in_dlq": found_marker,
        "passed": total == DLQ_VALID_EVENT_COUNT and found_marker,
    }


def _format_utc_z(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("run start time must be timezone-aware")
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _current_utc() -> datetime:
    return datetime.now(timezone.utc)


def _sdk_region(kinesis) -> str:
    region = getattr(getattr(kinesis, "meta", None), "region_name", None)
    if not isinstance(region, str) or not region:
        raise ValueError("Kinesis client region is unavailable")
    return region


def _open_shard_count(kinesis, stream: str) -> int:
    response = kinesis.describe_stream_summary(StreamName=stream)
    count = response["StreamDescriptionSummary"]["OpenShardCount"]
    if isinstance(count, bool) or not isinstance(count, int) or count < 0:
        raise ValueError("Kinesis open shard count is invalid")
    return count


def collect_run_metadata(
    config: LoadTestConfig,
    kinesis,
    *,
    run_start_utc: str,
) -> RunMetadata:
    """Collect the exact allowlisted metadata for a report-producing run."""

    return {
        "run_start_utc": run_start_utc,
        "aws_region": _sdk_region(kinesis),
        "open_shard_count": _open_shard_count(kinesis, config.stream),
        "target_rates": list(config.rates) if config.run_ramp else [],
        "stage_duration_seconds": config.duration,
        "simulated_user_count": config.users,
        "worker_thread_count": config.workers,
        "api_probe_sample_count": (
            config.api_samples if config.run_ramp and config.api_url else None
        ),
        "environment_note": config.environment_note,
    }


def _report_stage(
    stage: Mapping[str, object], api_result: Mapping[str, object] | None
) -> StageResult:
    return cast(
        StageResult,
        {
            "target_eps": stage["target_eps"],
            "sent": stage["sent"],
            "accepted": stage["accepted"],
            "failed": stage["failed"],
            "throttled": stage["throttled"],
            "achieved_eps": stage.get("achieved_eps"),
            "put_records_p50_ms": stage.get("put_records_p50_ms"),
            "put_records_p99_ms": stage.get("put_records_p99_ms"),
            "client_mean_ms": (
                api_result.get("client_mean_ms") if api_result else None
            ),
            "client_p99_ms": (
                api_result.get("client_p99_ms") if api_result else None
            ),
            "server_mean_ms": (
                api_result.get("server_mean_ms") if api_result else None
            ),
            "server_p99_ms": (
                api_result.get("server_p99_ms") if api_result else None
            ),
            "feature_freshness_mean_ms": (
                api_result.get("feature_freshness_mean_ms")
                if api_result
                else None
            ),
        },
    )


def _report_dlq(result: Mapping[str, object]) -> DLQCheckResult:
    return cast(
        DLQCheckResult,
        {
            "valid_events_sent": DLQ_VALID_EVENT_COUNT,
            "events_counted": result["dynamodb_total_events"],
            "poison_pill_found": result["poison_in_dlq"],
            "passed": result["passed"],
        },
    )


def _write_and_sync(stream: TextIO, content: str) -> None:
    stream.write(content)
    stream.flush()
    os.fsync(stream.fileno())


def atomic_replace_report(destination: str | Path, content: str) -> None:
    """Flush a temporary sibling, then atomically replace ``destination``."""

    destination = Path(destination)
    file_descriptor: int | None = None
    temporary_path: Path | None = None
    try:
        file_descriptor, temporary_name = tempfile.mkstemp(
            dir=destination.parent,
            prefix=f".{destination.name}.",
            suffix=".tmp",
        )
        temporary_path = Path(temporary_name)
        stream = os.fdopen(
            file_descriptor,
            "w",
            encoding="utf-8",
            newline="\n",
        )
        file_descriptor = None
        with stream:
            _write_and_sync(stream, content)
        os.replace(temporary_path, destination)
    finally:
        if file_descriptor is not None:
            try:
                os.close(file_descriptor)
            except OSError:
                pass
        if temporary_path is not None:
            try:
                temporary_path.unlink()
            except FileNotFoundError:
                pass


def execute_load_test(
    config: LoadTestConfig,
    kinesis,
    *,
    stage_runner: Callable[..., dict[str, object]] | None = None,
    api_prober: Callable[[str, str, int], dict[str, object]] | None = None,
    dlq_verifier: Callable[..., dict[str, object]] | None = None,
    reporter: Callable[[object], str] | None = None,
    report_writer: Callable[[str | Path, str], None] | None = None,
    utc_now: Callable[[], datetime] | None = None,
) -> RunResult | None:
    """Execute selected work in order and optionally commit one final report."""

    stage_runner = stage_runner or run_stage
    api_prober = api_prober or probe_api
    dlq_verifier = dlq_verifier or verify_dlq
    reporter = reporter or render_report
    report_writer = report_writer or atomic_replace_report
    utc_now = utc_now or _current_utc

    metadata: RunMetadata | None = None
    if config.report is not None:
        metadata = collect_run_metadata(
            config,
            kinesis,
            run_start_utc=_format_utc_z(utc_now()),
        )

    dlq_result: DLQCheckResult | None = None
    if config.verify_dlq:
        assert config.table is not None and config.dlq_url is not None
        legacy_dlq = dlq_verifier(
            kinesis,
            config.stream,
            config.table,
            config.dlq_url,
            config.wait_sec,
        )
        print(json.dumps(legacy_dlq, indent=2))
        if config.report is not None:
            dlq_result = _report_dlq(legacy_dlq)
        if legacy_dlq.get("passed") is not True:
            raise DLQVerificationFailed("DLQ verification did not pass")

    stages: list[StageResult] = []
    if config.run_ramp:
        for rate in config.rates:
            stage = dict(
                stage_runner(
                    kinesis,
                    config.stream,
                    rate,
                    config.duration,
                    config.users,
                    config.workers,
                )
            )
            api_result: dict[str, object] | None = None
            legacy_stage = dict(stage)
            if config.api_url:
                api_result = api_prober(
                    config.api_url,
                    "load-0",
                    config.api_samples,
                )
                legacy_stage["api"] = api_result
            print(json.dumps(legacy_stage), flush=True)
            if config.report is not None:
                stages.append(_report_stage(stage, api_result))

    if config.report is None:
        return None

    assert metadata is not None
    result = validate_run_result(
        {
            "metadata": metadata,
            "stages": stages,
            "dlq_check": dlq_result,
        }
    )
    report_content = reporter(result)
    report_writer(config.report, report_content)
    return result


def main(argv: Sequence[str] | None = None) -> RunResult | None:
    config = parse_cli_args(argv)
    kinesis = create_kinesis_client(config.workers)
    return execute_load_test(config, kinesis)


if __name__ == "__main__":
    main()
