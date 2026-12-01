"""Offline integrity checks for public documentation and benchmark evidence."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import html
import math
from pathlib import Path
import re
import subprocess
import sys
from typing import Iterable, Mapping

import pytest

from scripts.benchmark_report import (
    STAGE_MEASUREMENT_FIELDS,
    extract_run_result,
    render_report,
)

ROOT = Path(__file__).resolve().parents[1]
README = ROOT / "README.md"
NOTES = ROOT / "notes"
DASHBOARD = ROOT / "api" / "dashboard.html"
RESULTS = ROOT / "RESULTS.md"
SPEC_DIR = ROOT / ".kiro" / "specs" / "pipeline-hardening"
PUBLIC_SPEC_SET = (
    SPEC_DIR / ".config.kiro",
    SPEC_DIR / "requirements.md",
    SPEC_DIR / "design.md",
    SPEC_DIR / "tasks.md",
)

LATENCY_CLAIM_PATTERN = re.compile(
    r"(?<![\w.])(?P<value>\d+(?:\.\d+)?)(?: ?)(?:milliseconds|ms|毫秒)(?![\w])",
    re.IGNORECASE,
)
RESULTS_LINK_PATTERN = re.compile(
    r"\[[^\]\n]*\]\((?:\./)?RESULTS\.md(?:#[^)\s]*)?(?:\s+['\"][^)]*['\"])?\)",
    re.IGNORECASE,
)
ACCOUNT_RENDER_URL_PATTERN = re.compile(
    r"https?://[^\s)\]>]*\.onrender\.com(?:[/?#][^\s)\]>]*)?",
    re.IGNORECASE,
)
DOCUMENTED_TEST_COUNT_PATTERN = re.compile(
    r"The offline suite currently collects \*\*(?P<count>[1-9]\d*) tests\*\* "
    r"with `pytest --collect-only -q`, covering (?P<categories>[^\n]+)\."
)
COLLECTED_TEST_COUNT_PATTERN = re.compile(
    r"(?m)^(?P<count>[1-9]\d*) tests? collected(?: in [^\r\n]+)?$"
)


@dataclass(frozen=True)
class LatencyClaim:
    """One numeric public latency statement with source diagnostics."""

    path: Path
    line_number: int
    rendered_value: str
    value: Decimal
    line: str


def _public_markdown_paths(root: Path = ROOT) -> list[Path]:
    paths = [root / "README.md"]
    notes = root / "notes"
    if notes.is_dir():
        paths.extend(sorted(notes.rglob("*.md")))
    return [path for path in paths if path.is_file()]


def _path_label(path: Path, root: Path) -> str:
    try:
        return path.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def _read_exact_utf8(path: Path) -> str:
    return path.read_bytes().decode("utf-8")


def _normalize_crlf(text: str) -> str:
    return text.replace("\r\n", "\n")


def _latency_claims(paths: Iterable[Path]) -> list[LatencyClaim]:
    claims: list[LatencyClaim] = []
    for path in paths:
        for line_number, line in enumerate(
            path.read_text(encoding="utf-8").splitlines(),
            start=1,
        ):
            for match in LATENCY_CLAIM_PATTERN.finditer(line):
                rendered_value = match.group("value")
                claims.append(
                    LatencyClaim(
                        path=path,
                        line_number=line_number,
                        rendered_value=rendered_value,
                        value=Decimal(rendered_value),
                        line=line,
                    )
                )
    return claims


def _finite_millisecond_measurements(
    result: Mapping[str, object],
) -> set[Decimal]:
    measurements: set[Decimal] = set()
    stages = result["stages"]
    assert isinstance(stages, list)
    for stage in stages:
        assert isinstance(stage, Mapping)
        for field in STAGE_MEASUREMENT_FIELDS:
            if not field.endswith("_ms"):
                continue
            value = stage.get(field)
            if (
                value is None
                or isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
            ):
                continue
            measurements.add(Decimal(str(value)))
    return measurements


def assert_documentation_evidence(
    document_paths: Iterable[Path],
    results_path: Path,
    *,
    root: Path,
) -> None:
    """Enforce canonical evidence and exact same-line measured claims."""

    measurements: set[Decimal] | None = None
    if results_path.is_file():
        report = _normalize_crlf(_read_exact_utf8(results_path))
        try:
            result = extract_run_result(report)
        except ValueError as exc:
            raise AssertionError(
                f"{_path_label(results_path, root)}: invalid benchmark evidence: {exc}"
            ) from exc
        if render_report(result) != report:
            raise AssertionError(
                f"{_path_label(results_path, root)}: report is not canonical after CRLF normalization"
            )
        measurements = _finite_millisecond_measurements(result)

    violations: list[str] = []
    for claim in _latency_claims(document_paths):
        source = f"{_path_label(claim.path, root)}:{claim.line_number}"
        if measurements is None:
            violations.append(
                f"{source}: latency value {claim.rendered_value} has no canonical RESULTS.md evidence"
            )
            continue
        if RESULTS_LINK_PATTERN.search(claim.line) is None:
            violations.append(
                f"{source}: latency value {claim.rendered_value} must link to RESULTS.md on the same line"
            )
            continue
        if claim.value not in measurements:
            violations.append(
                f"{source}: latency value {claim.rendered_value} is not a finite embedded millisecond measurement"
            )

    if violations:
        raise AssertionError("\n".join(violations))


def _sample_result(server_mean_ms: float = 12.5) -> dict[str, object]:
    return {
        "metadata": {
            "run_start_utc": "2025-01-02T03:04:05Z",
            "aws_region": "us-east-1",
            "open_shard_count": 1,
            "target_rates": [100],
            "stage_duration_seconds": 30,
            "simulated_user_count": 10,
            "worker_thread_count": 2,
            "api_probe_sample_count": 5,
            "environment_note": "fixture",
        },
        "stages": [
            {
                "target_eps": 100,
                "sent": 100,
                "accepted": 100,
                "failed": 0,
                "throttled": 0,
                "achieved_eps": 99.5,
                "put_records_p50_ms": 4.25,
                "put_records_p99_ms": 8.75,
                "client_mean_ms": 15.0,
                "client_p99_ms": 20.0,
                "server_mean_ms": server_mean_ms,
                "server_p99_ms": 14.75,
                "feature_freshness_mean_ms": 321,
            }
        ],
        "dlq_check": None,
    }


def _write_fixture_readme(root: Path, line: str) -> Path:
    path = root / "README.md"
    path.write_text(f"# Fixture\n{line}\n", encoding="utf-8")
    return path


def _assert_contains_in_order(text: str, phrases: Iterable[str]) -> None:
    cursor = -1
    folded = text.casefold()
    for phrase in phrases:
        position = folded.find(phrase.casefold(), cursor + 1)
        assert position >= 0, f"missing ordered documentation phrase: {phrase}"
        assert position > cursor, f"documentation phrase is out of order: {phrase}"
        cursor = position


def _all_public_sources() -> list[Path]:
    return [*_public_markdown_paths(), DASHBOARD]


def test_missing_report_rejects_every_latency_claim_with_source_diagnostics(
    tmp_path: Path,
) -> None:
    readme = _write_fixture_readme(
        tmp_path,
        "Measured server latency was 12.5ms.",
    )

    with pytest.raises(AssertionError) as raised:
        assert_documentation_evidence(
            [readme],
            tmp_path / "RESULTS.md",
            root=tmp_path,
        )

    message = str(raised.value)
    assert "README.md:2" in message
    assert "12.5" in message
    assert "no canonical RESULTS.md evidence" in message


def test_report_requires_same_line_link_for_each_claim(tmp_path: Path) -> None:
    readme = _write_fixture_readme(
        tmp_path,
        "Measured server latency was 12.5 ms. [Evidence](RESULTS.md) is on the next line.",
    )
    # Put the link on a different line to prove paragraph-level links do not count.
    readme.write_text(
        "# Fixture\nMeasured server latency was 12.5 ms.\n[Evidence](RESULTS.md)\n",
        encoding="utf-8",
    )
    (tmp_path / "RESULTS.md").write_text(
        render_report(_sample_result()),
        encoding="utf-8",
    )

    with pytest.raises(AssertionError, match="must link to RESULTS.md on the same line"):
        assert_documentation_evidence(
            [readme],
            tmp_path / "RESULTS.md",
            root=tmp_path,
        )


def test_linked_claim_must_equal_a_finite_embedded_measurement(
    tmp_path: Path,
) -> None:
    readme = _write_fixture_readme(
        tmp_path,
        "Server latency was 11ms ([evidence](RESULTS.md)).",
    )
    (tmp_path / "RESULTS.md").write_text(
        render_report(_sample_result()),
        encoding="utf-8",
    )

    with pytest.raises(AssertionError) as raised:
        assert_documentation_evidence(
            [readme],
            tmp_path / "RESULTS.md",
            root=tmp_path,
        )

    assert "README.md:2" in str(raised.value)
    assert "latency value 11" in str(raised.value)
    assert "finite embedded millisecond measurement" in str(raised.value)


def test_canonical_crlf_report_allows_exact_same_line_linked_claim(
    tmp_path: Path,
) -> None:
    readme = _write_fixture_readme(
        tmp_path,
        "Server latency was 12.5 milliseconds ([evidence](RESULTS.md)).",
    )
    report = render_report(_sample_result()).replace("\n", "\r\n")
    (tmp_path / "RESULTS.md").write_bytes(report.encode("utf-8"))

    assert_documentation_evidence(
        [readme],
        tmp_path / "RESULTS.md",
        root=tmp_path,
    )


def test_edited_report_is_rejected_even_when_embedded_result_is_valid(
    tmp_path: Path,
) -> None:
    readme = _write_fixture_readme(tmp_path, "No measured claim here.")
    report = render_report(_sample_result()) + "<!-- hand edit -->\n"
    (tmp_path / "RESULTS.md").write_text(report, encoding="utf-8")

    with pytest.raises(AssertionError, match="not canonical"):
        assert_documentation_evidence(
            [readme],
            tmp_path / "RESULTS.md",
            root=tmp_path,
        )


def test_live_public_markdown_has_canonical_measured_evidence_or_no_claims() -> None:
    assert_documentation_evidence(
        _public_markdown_paths(),
        RESULTS,
        root=ROOT,
    )


def test_readme_test_count_matches_live_pytest_collection() -> None:
    readme = README.read_text(encoding="utf-8")
    documented = DOCUMENTED_TEST_COUNT_PATTERN.search(readme)
    assert documented is not None, "README is missing the exact collected-test count"
    assert "property-based" in documented.group("categories").casefold()

    collection = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert collection.returncode == 0, collection.stdout + collection.stderr

    collected = COLLECTED_TEST_COUNT_PATTERN.findall(collection.stdout)
    assert collected == [documented.group("count")], (
        "README test count does not match `pytest --collect-only -q`: "
        f"documented={documented.group('count')}, collected={collected}"
    )


def test_public_sources_use_required_terms_without_product_overclaims() -> None:
    forbidden = {
        "ELT product wording": re.compile(r"\bELT\b", re.IGNORECASE),
        "production-grade wording": re.compile(
            r"\bproduction[- ]grade\b|生产级",
            re.IGNORECASE,
        ),
        "full feature-store wording": re.compile(
            r"\bfull[- ]feature store\b",
            re.IGNORECASE,
        ),
        "legacy score field": re.compile(r"purchase_probability", re.IGNORECASE),
        "purchase-probability label": re.compile(
            r"\bpurchase probability\b|购买概率|转化概率|概率曲线",
            re.IGNORECASE,
        ),
    }

    for path in _all_public_sources():
        text = html.unescape(path.read_text(encoding="utf-8")).replace(
            "Realtime_elt_pipeline_project",
            "repository-name",
        )
        assert "Real-Time Feature Engineering & Online Inference Pipeline" in text
        assert (
            "lightweight DynamoDB-backed online feature store".casefold()
            in text.casefold()
        )
        for description, pattern in forbidden.items():
            match = pattern.search(text)
            assert match is None, (
                f"{_path_label(path, ROOT)} contains forbidden {description}: "
                f"{match.group(0) if match else ''}"
            )


def test_readme_states_score_window_ttl_and_runtime_limitations() -> None:
    text = README.read_text(encoding="utf-8")
    required = (
        "minute-bucketed approximate 5-minute window",
        "59-second maximum overcount",
        "DynamoDB TTL is asynchronous cleanup, not a query-correctness boundary",
        "relative first-purchase propensity over the next ten minutes on synthetic data",
        "uncalibrated relative score, not an estimated real-world probability",
        "ephemeral Local Mode demo",
        "fake data",
        "separately hosted AWS-mode FastAPI",
        "accepted current-minute future-skew event",
        "minute-bucket approximation",
    )
    for phrase in required:
        assert phrase.casefold() in text.casefold(), f"README is missing: {phrase}"


def test_notes_repeat_relevant_safety_and_limitation_corrections() -> None:
    note_paths = sorted(NOTES.rglob("*.md")) if NOTES.is_dir() else []
    for path in note_paths:
        text = path.read_text(encoding="utf-8")
        folded = text.casefold()
        for phrase in (
            "minute-bucketed approximate 5-minute window",
            "59-second maximum overcount",
            "payload_preview",
            "payload_digest",
            "at-least-once",
            "129",
            "shard-aware watermarks",
            "producer event ids",
            "not an estimated real-world probability",
            "teardown_function",
            "template_policy_statement",
            "awslambdabasicexecutionrole",
            "alarm_topic",
            "alarm_email",
        ):
            assert phrase in folded, f"{_path_label(path, ROOT)} is missing: {phrase}"
        assert "14 days" in folded or "14 天" in text
        for category in (
            "bad base64",
            "invalid utf-8",
            "malformed json",
            "parser over-nesting",
            "schema rejection",
            "timestamps above `max_timestamp`",
            "timestamps beyond the allowed future skew",
        ):
            assert category in folded, (
                f"{_path_label(path, ROOT)} is missing poison category: {category}"
            )
        assert "ttl" in folded
        assert "asynchronous cleanup" in folded or "异步清理" in text
        assert "ephemeral" in folded and "fake data" in folded
        assert "aws-mode api" in folded


def test_readme_documents_complete_security_and_dlq_boundaries() -> None:
    text = README.read_text(encoding="utf-8")
    folded = text.casefold()
    for phrase in (
        "template_policy_statement",
        "awslambdabasicexecutionrole",
        "cloudwatch logs actions on wildcard resources",
        "teardown_function",
        "object versions and delete markers",
        "alarm_topic",
        "alarm_email",
        "denies non-tls publish",
        "email subscription must be confirmed",
        "payload_preview",
        "payload_digest",
        "at-least-once",
        "inspection-time deduplication key",
        "14 days",
    ):
        assert phrase in folded, f"README is missing: {phrase}"
    for category in (
        "bad base64",
        "invalid utf-8",
        "malformed json",
        "parser over-nesting",
        "schema rejection",
        "timestamps above `max_timestamp`",
        "timestamps beyond the allowed future skew",
    ):
        assert category in folded, f"README is missing poison category: {category}"


def test_readme_documents_single_shard_and_129_width_migration_boundary() -> None:
    text = README.read_text(encoding="utf-8").casefold()
    for phrase in (
        "kinesis sequence numbers are shard-scoped",
        "changing `shard_count` alone does not preserve",
        "shard-aware watermarks",
        "producer event ids",
        "129-digit",
        "delete and recreate the existing feature table",
        "no mixed-width migration",
        "no in-place watermark conversion",
    ):
        assert phrase in text, f"README is missing: {phrase}"


def test_dashboard_uses_fixed_score_and_bounded_dlq_display_contract() -> None:
    text = DASHBOARD.read_text(encoding="utf-8")
    folded = text.casefold()

    assert "conversion_score" in text
    assert "lookback_minutes=5" in text
    assert 'id="lookback"' not in text
    assert "minute-bucketed approximate 5-minute window" in text
    assert "59-second maximum oldest-minute overcount" in text
    assert "render free sleep" in folded
    assert "ephemeral fake-data demo" in folded
    assert "payload_preview" in text
    assert "payload_digest" in text
    assert "payload_truncated" in text
    assert "raw_payload" not in text
    assert "purchase_probability" not in text
    assert "probability" not in folded
    assert "innerHTML" not in text
    assert "textContent" in text


def test_public_docs_have_no_active_vercel_target_or_unaccepted_render_url() -> None:
    for path in _all_public_sources():
        text = path.read_text(encoding="utf-8")
        assert "vercel" not in text.casefold(), _path_label(path, ROOT)
        assert ACCOUNT_RENDER_URL_PATTERN.search(text) is None, _path_label(path, ROOT)


def test_chinese_readme_guide_link_resolves_to_actual_note() -> None:
    # notes/ is locally excluded, so a clean checkout has no notes to check.
    if not NOTES.is_dir():
        return
    chinese_readme = NOTES / "README_CN.md"
    text = chinese_readme.read_text(encoding="utf-8")
    matches = re.findall(r"\[[^\]\n]+\]\((GUIDE_ELI13_EN_CN\.md)\)", text)

    assert matches == ["GUIDE_ELI13_EN_CN.md"]
    assert (chinese_readme.parent / matches[0]).resolve() == (
        NOTES / "GUIDE_ELI13_EN_CN.md"
    ).resolve()
    assert (chinese_readme.parent / matches[0]).is_file()


def test_public_spec_set_exists_is_trackable_and_is_tracked() -> None:
    assert (ROOT / ".git").is_dir(), "repository metadata is required for tracking check"
    for path in PUBLIC_SPEC_SET:
        assert path.is_file(), f"missing public spec file: {_path_label(path, ROOT)}"
        relative = path.relative_to(ROOT).as_posix()
        ignored = subprocess.run(
            ["git", "check-ignore", "--quiet", "--", relative],
            cwd=ROOT,
            check=False,
        )
        assert ignored.returncode == 1, f"public spec is ignored: {relative}"
        tracked = subprocess.run(
            ["git", "ls-files", "--error-unmatch", "--", relative],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        assert tracked.returncode == 0, f"public spec is not tracked: {relative}"


def test_readme_has_constrained_install_and_ordered_authorized_aws_runbook() -> None:
    text = README.read_text(encoding="utf-8")
    assert "python -m pip install -c constraints.txt -r requirements-dev.txt" in text
    assert "python -m pip install -c constraints.txt -r requirements.txt" in text
    assert "python -m pip check" in text

    _assert_contains_in_order(
        text,
        (
            "Prerequisites are the AWS CLI",
            "cdk deploy -c alarm_email=<notification-email-you-control>",
            "Confirm the SNS email subscription",
            "Record the stack outputs",
            "aws s3 cp models/model.json",
            "On an authorized host in the DynamoDB region",
            "aws cloudwatch set-alarm-state",
            "--verify-dlq --run-ramp",
            "Review the generated canonical report",
            "Only `scripts/load_test.py` may create or replace `RESULTS.md`",
            "Stop the separately hosted API process",
            "Run `cdk destroy`",
            "confirm in CloudFormation",
            "List CloudWatch Logs groups",
            "Review final billing",
        ),
    )
    for resource in (
        "Kinesis shard",
        "DynamoDB",
        "Lambda",
        "SQS",
        "versioned S3 objects",
        "CloudWatch",
        "SNS",
        "separately hosted API",
    ):
        assert resource.casefold() in text.casefold()


def test_readme_has_ordered_manual_render_acceptance_and_publication_boundary() -> None:
    text = README.read_text(encoding="utf-8")
    _assert_contains_in_order(
        text,
        (
            "Connect the authorized GitHub repository to Render",
            "Confirm it declares one Docker web service on the Free plan",
            "Deploy and wait through a real cold start",
            "Verify `GET /` returns a 307 redirect",
            "Confirm the page explains that Render Free sleep",
            "Record the generated Render URL only after every acceptance item passes",
            "update the GitHub Homepage and Devpost Try It Out links",
        ),
    )
    assert "explicit user authorization" in text
    assert "fake data only" in text
    assert "An Always-On upgrade changes only the Blueprint plan" in text
