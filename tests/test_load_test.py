"""Focused offline tests for load-test orchestration and atomic reports."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace
import threading

import pytest

from scripts import load_test
from scripts.benchmark_report import (
    DLQ_CHECK_FIELDS,
    RUN_METADATA_FIELDS,
    RUN_RESULT_FIELDS,
    STAGE_RESULT_FIELDS,
    extract_run_result,
)


class ThroughputExceeded(Exception):
    pass


class FakeKinesis:
    def __init__(self, *, region: str = "us-west-2", open_shards: int = 1):
        self.meta = SimpleNamespace(region_name=region)
        self.exceptions = SimpleNamespace(
            ProvisionedThroughputExceededException=ThroughputExceeded
        )
        self.open_shards = open_shards
        self.describe_calls: list[str] = []
        self.put_calls: list[tuple[str, list[dict[str, object]]]] = []
        self.order: list[str] | None = None

    def describe_stream_summary(self, *, StreamName: str):
        self.describe_calls.append(StreamName)
        if self.order is not None:
            self.order.append("describe")
        return {
            "StreamDescriptionSummary": {"OpenShardCount": self.open_shards}
        }

    def put_records(self, *, StreamName: str, Records: list[dict[str, object]]):
        self.put_calls.append((StreamName, Records))
        return {
            "FailedRecordCount": 0,
            "Records": [{} for _ in Records],
        }


class AdvancingMonotonic:
    def __init__(self, step: float = 0.01):
        self.value = 0.0
        self.step = step
        self.lock = threading.Lock()

    def __call__(self) -> float:
        with self.lock:
            self.value += self.step
            return self.value


def stage_result(rate: int) -> dict[str, object]:
    return {
        "target_eps": rate,
        "sent": rate * 2,
        "accepted": rate * 2 - 1,
        "failed": 1,
        "throttled": 1,
        "achieved_eps": rate - 0.5,
        "put_records_p50_ms": 1.25,
        "put_records_p99_ms": 2.5,
    }


def api_result() -> dict[str, object]:
    return {
        "client_mean_ms": 3.5,
        "client_p99_ms": 4.5,
        "server_mean_ms": 1.5,
        "server_p99_ms": 2.0,
        "feature_freshness_mean_ms": 250.0,
    }


def dlq_result(*, passed: bool = True) -> dict[str, object]:
    return {
        "user_id": "dlq-test-fixture",
        "dynamodb_total_events": 99,
        "poison_in_dlq": passed,
        "passed": passed,
    }


def config(
    tmp_path: Path,
    *,
    rates: tuple[int, ...] = (100,),
    verify_dlq: bool = False,
    run_ramp: bool = True,
    api_url: str | None = None,
    report: bool = False,
    environment_note: str | None = None,
) -> load_test.LoadTestConfig:
    return load_test.LoadTestConfig(
        stream="fixture-stream",
        rates=rates,
        duration=2,
        users=12,
        workers=3,
        api_url=api_url,
        api_samples=7,
        verify_dlq=verify_dlq,
        run_ramp=run_ramp,
        table="fixture-table" if verify_dlq else None,
        dlq_url="https://example.invalid/dlq" if verify_dlq else None,
        wait_sec=0,
        report=tmp_path / "benchmark.md" if report else None,
        environment_note=environment_note,
    )


@pytest.mark.parametrize(
    "invalid_args",
    [
        ("--rates", "0"),
        ("--rates", "-1"),
        ("--rates", "1,0"),
        ("--rates", "1,,2"),
        ("--rates", "not-a-rate"),
        ("--duration", "0"),
        ("--duration", "-1"),
    ],
)
def test_invalid_rates_and_duration_fail_before_client_construction(
    monkeypatch, invalid_args
):
    constructed = False

    def unexpected_client(_workers):
        nonlocal constructed
        constructed = True
        raise AssertionError("client must not be constructed")

    monkeypatch.setattr(load_test, "create_kinesis_client", unexpected_client)

    with pytest.raises(SystemExit) as raised:
        load_test.main(["--stream", "fixture", *invalid_args])

    assert raised.value.code == 2
    assert constructed is False


@pytest.mark.parametrize(
    ("argv", "expected_modes"),
    [
        (["--stream", "s"], (False, True)),
        (
            [
                "--stream",
                "s",
                "--verify-dlq",
                "--table",
                "t",
                "--dlq-url",
                "q",
            ],
            (True, False),
        ),
        (
            [
                "--stream",
                "s",
                "--verify-dlq",
                "--run-ramp",
                "--table",
                "t",
                "--dlq-url",
                "q",
            ],
            (True, True),
        ),
    ],
)
def test_parser_selects_ramp_dlq_and_combined_modes(argv, expected_modes):
    parsed = load_test.parse_cli_args(argv)

    assert (parsed.verify_dlq, parsed.run_ramp) == expected_modes


def test_ramp_only_preserves_legacy_no_report_json(capsys, tmp_path):
    settings = config(tmp_path, rates=(10, 20))
    kinesis = FakeKinesis()

    load_test.execute_load_test(
        settings,
        kinesis,
        stage_runner=lambda _client, _stream, rate, *_args: stage_result(rate),
        dlq_verifier=lambda *_args: pytest.fail("DLQ verifier was called"),
    )

    assert capsys.readouterr().out == "".join(
        json.dumps(stage_result(rate)) + "\n" for rate in settings.rates
    )
    assert kinesis.describe_calls == []


def test_api_probe_stays_nested_in_legacy_no_report_stage(capsys, tmp_path):
    settings = config(tmp_path, rates=(10,), api_url="https://api.invalid")
    expected = dict(stage_result(10))
    expected["api"] = api_result()

    load_test.execute_load_test(
        settings,
        FakeKinesis(),
        stage_runner=lambda *_args: stage_result(10),
        api_prober=lambda *_args: api_result(),
    )

    assert capsys.readouterr().out == json.dumps(expected) + "\n"


def test_dlq_only_preserves_legacy_pretty_json_and_skips_ramps(capsys, tmp_path):
    settings = config(tmp_path, verify_dlq=True, run_ramp=False)
    expected = dlq_result()
    kinesis = FakeKinesis()

    load_test.execute_load_test(
        settings,
        kinesis,
        stage_runner=lambda *_args: pytest.fail("ramp stage was called"),
        dlq_verifier=lambda *_args: expected,
    )

    assert capsys.readouterr().out == json.dumps(expected, indent=2) + "\n"
    assert kinesis.describe_calls == []


def test_stage_batches_never_exceed_500_and_use_positive_epoch_seconds():
    kinesis = FakeKinesis()
    monotonic = AdvancingMonotonic()

    load_test.run_stage(
        kinesis,
        "fixture-stream",
        rate=1001,
        duration=1,
        users=3,
        workers=1,
        wall_time=lambda: 1_700_000_000.875,
        monotonic=monotonic,
        sleeper=lambda _seconds: None,
    )

    assert [len(records) for _stream, records in kinesis.put_calls] == [500, 500, 1]
    payloads = [
        json.loads(record["Data"])
        for _stream, records in kinesis.put_calls
        for record in records
    ]
    assert len(payloads) == 1001
    assert {payload["timestamp"] for payload in payloads} == {1_700_000_000}
    assert all(
        isinstance(payload["timestamp"], int) and payload["timestamp"] > 0
        for payload in payloads
    )


def test_dlq_valid_records_use_positive_epoch_seconds():
    kinesis = FakeKinesis()

    class UnusedTableResource:
        def Table(self, _name):
            return object()

    result = load_test.verify_dlq(
        kinesis,
        "fixture-stream",
        "fixture-table",
        "fixture-dlq",
        wait_sec=0,
        wall_time=lambda: 1_700_000_000.875,
        sleeper=lambda _seconds: pytest.fail("sleep was called"),
        dynamodb_resource_factory=UnusedTableResource,
        sqs_client_factory=object,
    )

    records = kinesis.put_calls[0][1]
    valid_payloads = [
        json.loads(record["Data"])
        for index, record in enumerate(records)
        if index != 50
    ]
    assert len(records) == 100
    assert len(valid_payloads) == 99
    assert {payload["timestamp"] for payload in valid_payloads} == {
        1_700_000_000
    }
    assert all(isinstance(payload["timestamp"], int) for payload in valid_payloads)
    assert result["passed"] is False


def test_combined_report_collects_allowlisted_metadata_and_runs_dlq_first(
    capsys, tmp_path
):
    settings = config(
        tmp_path,
        rates=(20, 10),
        verify_dlq=True,
        run_ramp=True,
        api_url="https://api.invalid",
        report=True,
        environment_note="operator note",
    )
    kinesis = FakeKinesis(region="eu-west-1", open_shards=1)
    order: list[str] = []
    kinesis.order = order
    rendered: list[object] = []
    written: list[tuple[Path, str]] = []

    def verify(*_args):
        order.append("dlq")
        return dlq_result()

    def stage(_client, _stream, rate, *_args):
        order.append(f"stage:{rate}")
        return stage_result(rate)

    def probe(*_args):
        order.append("probe")
        return api_result()

    def render(value):
        order.append("render")
        rendered.append(value)
        return "canonical report\n"

    def write(path, content):
        order.append("write")
        written.append((Path(path), content))

    result = load_test.execute_load_test(
        settings,
        kinesis,
        stage_runner=stage,
        api_prober=probe,
        dlq_verifier=verify,
        reporter=render,
        report_writer=write,
        utc_now=lambda: datetime(
            2025, 1, 2, 8, 4, 5, 123456, tzinfo=timezone(timedelta(hours=5))
        ),
    )
    capsys.readouterr()

    assert order == [
        "describe",
        "dlq",
        "stage:20",
        "probe",
        "stage:10",
        "probe",
        "render",
        "write",
    ]
    assert result is not None
    assert tuple(result) == RUN_RESULT_FIELDS
    assert tuple(result["metadata"]) == RUN_METADATA_FIELDS
    assert result["metadata"] == {
        "run_start_utc": "2025-01-02T03:04:05.123456Z",
        "aws_region": "eu-west-1",
        "open_shard_count": 1,
        "target_rates": [20, 10],
        "stage_duration_seconds": 2,
        "simulated_user_count": 12,
        "worker_thread_count": 3,
        "api_probe_sample_count": 7,
        "environment_note": "operator note",
    }
    assert [stage["target_eps"] for stage in result["stages"]] == [20, 10]
    assert all(tuple(stage) == STAGE_RESULT_FIELDS for stage in result["stages"])
    assert result["stages"][0]["client_mean_ms"] == 3.5
    assert result["dlq_check"] is not None
    assert tuple(result["dlq_check"]) == DLQ_CHECK_FIELDS
    assert result["dlq_check"] == {
        "valid_events_sent": 99,
        "events_counted": 99,
        "poison_pill_found": True,
        "passed": True,
    }
    assert rendered == [result]
    assert written == [(settings.report, "canonical report\n")]


def test_report_without_api_uses_null_sample_count_and_measurements(
    capsys, tmp_path
):
    settings = config(tmp_path, rates=(25,), report=True)
    captured: list[object] = []

    result = load_test.execute_load_test(
        settings,
        FakeKinesis(),
        stage_runner=lambda *_args: stage_result(25),
        api_prober=lambda *_args: pytest.fail("API probe was called"),
        reporter=lambda value: captured.append(value) or "report\n",
        report_writer=lambda _path, _content: None,
        utc_now=lambda: datetime(2025, 1, 2, tzinfo=timezone.utc),
    )
    capsys.readouterr()

    assert result is not None
    assert result["metadata"]["api_probe_sample_count"] is None
    assert result["metadata"]["environment_note"] is None
    assert result["stages"][0]["client_mean_ms"] is None
    assert result["stages"][0]["client_p99_ms"] is None
    assert result["stages"][0]["server_mean_ms"] is None
    assert result["stages"][0]["server_p99_ms"] is None
    assert result["stages"][0]["feature_freshness_mean_ms"] is None
    assert captured == [result]


def test_dlq_only_report_records_empty_ramps_and_optional_dlq(capsys, tmp_path):
    settings = config(
        tmp_path,
        verify_dlq=True,
        run_ramp=False,
        report=True,
    )

    result = load_test.execute_load_test(
        settings,
        FakeKinesis(),
        stage_runner=lambda *_args: pytest.fail("ramp stage was called"),
        dlq_verifier=lambda *_args: dlq_result(),
        report_writer=lambda _path, _content: None,
        utc_now=lambda: datetime(2025, 1, 2, tzinfo=timezone.utc),
    )
    capsys.readouterr()

    assert result is not None
    assert result["metadata"]["target_rates"] == []
    assert result["metadata"]["api_probe_sample_count"] is None
    assert result["stages"] == []
    assert result["dlq_check"] is not None


def test_successful_report_flushes_and_atomically_replaces_destination(
    capsys, tmp_path
):
    settings = config(tmp_path, rates=(15,), report=True)
    assert settings.report is not None
    settings.report.write_text("old report\n", encoding="utf-8")

    result = load_test.execute_load_test(
        settings,
        FakeKinesis(region="us-east-2", open_shards=1),
        stage_runner=lambda *_args: stage_result(15),
        utc_now=lambda: datetime(2025, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
    )
    capsys.readouterr()

    report_text = settings.report.read_text(encoding="utf-8")
    assert result is not None
    assert report_text.startswith("# Benchmark Report\n")
    assert extract_run_result(report_text) == result
    assert list(tmp_path.glob(f".{settings.report.name}.*.tmp")) == []


@pytest.mark.parametrize("failure_phase", ["metadata", "dlq", "stage", "probe", "render"])
def test_prewrite_failures_preserve_existing_report_and_skip_writer(
    failure_phase, capsys, tmp_path
):
    settings = config(
        tmp_path,
        verify_dlq=True,
        run_ramp=True,
        api_url="https://api.invalid",
        report=True,
    )
    assert settings.report is not None
    settings.report.write_text("original report\n", encoding="utf-8")
    kinesis = FakeKinesis()
    writer_called = False

    if failure_phase == "metadata":
        def fail_metadata(*_args, **_kwargs):
            raise RuntimeError("metadata failed")

        kinesis.describe_stream_summary = fail_metadata

    def verify(*_args):
        if failure_phase == "dlq":
            raise RuntimeError("DLQ failed")
        return dlq_result()

    def stage(*_args):
        if failure_phase == "stage":
            raise RuntimeError("stage failed")
        return stage_result(100)

    def probe(*_args):
        if failure_phase == "probe":
            raise RuntimeError("probe failed")
        return api_result()

    def render(_value):
        if failure_phase == "render":
            raise RuntimeError("render failed")
        return "replacement\n"

    def unexpected_writer(_path, _content):
        nonlocal writer_called
        writer_called = True

    with pytest.raises(RuntimeError, match="failed"):
        load_test.execute_load_test(
            settings,
            kinesis,
            stage_runner=stage,
            api_prober=probe,
            dlq_verifier=verify,
            reporter=render,
            report_writer=unexpected_writer,
            utc_now=lambda: datetime(2025, 1, 2, tzinfo=timezone.utc),
        )
    capsys.readouterr()

    assert writer_called is False
    assert settings.report.read_text(encoding="utf-8") == "original report\n"
    assert list(tmp_path.glob(f".{settings.report.name}.*.tmp")) == []


def test_failed_dlq_check_stops_before_ramps_and_report(capsys, tmp_path):
    settings = config(
        tmp_path,
        verify_dlq=True,
        run_ramp=True,
        report=True,
    )
    assert settings.report is not None
    settings.report.write_text("original report\n", encoding="utf-8")

    with pytest.raises(load_test.DLQVerificationFailed):
        load_test.execute_load_test(
            settings,
            FakeKinesis(),
            stage_runner=lambda *_args: pytest.fail("ramp stage was called"),
            dlq_verifier=lambda *_args: dlq_result(passed=False),
            reporter=lambda _value: pytest.fail("renderer was called"),
            report_writer=lambda _path, _content: pytest.fail("writer was called"),
            utc_now=lambda: datetime(2025, 1, 2, tzinfo=timezone.utc),
        )
    capsys.readouterr()

    assert settings.report.read_text(encoding="utf-8") == "original report\n"


@pytest.mark.parametrize("failure_phase", ["mkstemp", "fdopen", "write_sync", "replace"])
def test_atomic_writer_cleans_temporary_files_and_preserves_destination(
    failure_phase, monkeypatch, tmp_path
):
    destination = tmp_path / "benchmark.md"
    destination.write_text("original report\n", encoding="utf-8")

    if failure_phase == "mkstemp":
        monkeypatch.setattr(
            load_test.tempfile,
            "mkstemp",
            lambda **_kwargs: (_ for _ in ()).throw(OSError("mkstemp failed")),
        )
    elif failure_phase == "fdopen":
        monkeypatch.setattr(
            load_test.os,
            "fdopen",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(
                OSError("fdopen failed")
            ),
        )
    elif failure_phase == "write_sync":
        monkeypatch.setattr(
            load_test,
            "_write_and_sync",
            lambda *_args: (_ for _ in ()).throw(OSError("write failed")),
        )
    else:
        monkeypatch.setattr(
            load_test.os,
            "replace",
            lambda *_args: (_ for _ in ()).throw(OSError("replace failed")),
        )

    with pytest.raises(OSError, match="failed"):
        load_test.atomic_replace_report(destination, "new report\n")

    assert destination.read_text(encoding="utf-8") == "original report\n"
    assert list(tmp_path.glob(f".{destination.name}.*.tmp")) == []


def test_main_propagates_nonzero_execution_exit(monkeypatch):
    monkeypatch.setattr(load_test, "create_kinesis_client", lambda _workers: object())

    def fail_execution(*_args, **_kwargs):
        raise SystemExit(7)

    monkeypatch.setattr(load_test, "execute_load_test", fail_execution)

    with pytest.raises(SystemExit) as raised:
        load_test.main(["--stream", "fixture"])

    assert raised.value.code == 7
