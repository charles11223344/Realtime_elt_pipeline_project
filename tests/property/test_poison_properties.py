"""Hypothesis properties for stream-ingress poison isolation and DLQ safety."""

from __future__ import annotations

import base64
import hashlib
import json
from dataclasses import dataclass
from typing import Any

import pytest
from hypothesis import example, given, strategies as st

from lambda_fn import lambda_function as lf
from tests.property_helpers import (
    FailureSchedule,
    StrictDynamoTable,
    StrictSQSQueue,
    build_kinesis_event,
    build_kinesis_record,
    build_raw_kinesis_record,
    is_sqs_allowed_character,
    validate_sqs_body,
)

_PROCESSING_TIME = 1_700_000_040
_DLQ_URL = "https://sqs.test/property-dlq"
_EVENT_TYPES = ("view", "click", "purchase")
_POISON_KINDS = ("invalid_base64", "invalid_utf8", "invalid_json", "invalid_event")
_SANITIZED_REASONS = (
    "invalid_base64",
    "invalid_utf8",
    "invalid_json",
    "json_nesting_too_deep",
    "invalid_event",
    "timestamp_exceeds_maximum",
    "timestamp_must_use_epoch_seconds",
    "timestamp_too_far_in_future",
)
_PREVIEW_CODEPOINT_LIMIT = 4_096
_PREVIEW_UTF8_LIMIT = 16_384
_DLQ_BODY_BYTE_LIMIT = 262_144


@dataclass
class _CountingClock:
    current: float = float(_PROCESSING_TIME)
    calls: int = 0

    def time(self) -> float:
        self.calls += 1
        return self.current

    def advance(self, seconds: int) -> None:
        self.current += seconds


def _event(
    *,
    user_id: str = "u0",
    event_type: str = "view",
    timestamp: int = _PROCESSING_TIME,
) -> dict[str, Any]:
    return {
        "user_id": user_id,
        "event_type": event_type,
        "timestamp": timestamp,
    }


def _run_batch(
    records: list[dict[str, Any]],
    *,
    table: StrictDynamoTable,
    queue: StrictSQSQueue,
    clock: _CountingClock,
) -> dict[str, list[dict[str, str]]]:
    return lf.process_batch(
        build_kinesis_event(records),
        table=table,
        sqs=queue,
        dlq_url=_DLQ_URL,
        clock=clock,
    )


def _parsed_messages(queue: StrictSQSQueue) -> list[dict[str, Any]]:
    return [json.loads(body) for body in queue.messages]


def _total_events(table: StrictDynamoTable) -> int:
    return sum(int(item["total_events"]) for item in table.snapshot().values())


@st.composite
def _processing_time_cases(draw: st.DrawFn) -> tuple[int, int]:
    processing_time = draw(st.integers(min_value=1, max_value=2_000_000_000))
    accepted_timestamp = draw(
        st.integers(min_value=1, max_value=processing_time + 300)
    )
    return processing_time, accepted_timestamp


@pytest.mark.property
@given(case=_processing_time_cases())
def test_property_13_stream_ingress_enforces_processing_time_boundary(
    case: tuple[int, int],
) -> None:
    """Feature: pipeline-hardening, Property 13: Stream ingress enforces the processing-time boundary.

    **Validates: Requirements 10.2, 10.9, 10.12, 14.1, 14.2, 14.3, 14.10**
    """

    processing_time, accepted_timestamp = case
    clock = _CountingClock(float(processing_time))
    table = StrictDynamoTable()
    queue = StrictSQSQueue()
    records = [
        build_kinesis_record(
            1,
            _event(timestamp=accepted_timestamp),
            partition_key="u0",
        ),
        build_kinesis_record(
            2,
            _event(timestamp=processing_time + 300),
            partition_key="u0",
        ),
        build_kinesis_record(
            3,
            _event(timestamp=processing_time + 301),
            partition_key="u0",
        ),
        build_kinesis_record(
            4,
            _event(timestamp=processing_time * 1_000),
            partition_key="u0",
        ),
    ]

    response = _run_batch(records, table=table, queue=queue, clock=clock)
    messages = _parsed_messages(queue)

    assert response == {"batchItemFailures": []}
    assert clock.calls == 1
    assert _total_events(table) == 2
    assert [message["sequence_number"] for message in messages] == ["3", "4"]
    assert [message["reason"] for message in messages] == [
        "timestamp_too_far_in_future",
        "timestamp_must_use_epoch_seconds",
    ]
    assert {
        message["received_at_epoch_ms"]
        for message in messages
    } == {processing_time * 1_000}
    assert {
        item["updated_at_ms"]
        for item in table.snapshot().values()
    } == {processing_time * 1_000}


@st.composite
def _mixed_batch_cases(
    draw: st.DrawFn,
) -> tuple[list[str], int, set[int]]:
    batch_length = draw(st.integers(min_value=2, max_value=12))
    poison_positions = draw(
        st.sets(
            st.integers(min_value=0, max_value=batch_length - 1),
            min_size=1,
            max_size=batch_length - 1,
        )
    )
    kinds = [
        draw(st.sampled_from(_POISON_KINDS)) if index in poison_positions else "valid"
        for index in range(batch_length)
    ]
    poison_count = len(poison_positions)
    failed_sends = draw(
        st.sets(
            st.integers(min_value=1, max_value=poison_count),
            max_size=poison_count,
        )
    )
    sequence_start = draw(st.integers(min_value=1, max_value=10**30))
    return kinds, sequence_start, failed_sends


def _record_for_kind(kind: str, sequence_number: str, index: int) -> dict[str, Any]:
    partition_key = f"u{index % 3}"
    if kind == "valid":
        return build_kinesis_record(
            sequence_number,
            _event(
                user_id=partition_key,
                event_type=_EVENT_TYPES[index % len(_EVENT_TYPES)],
                timestamp=_PROCESSING_TIME - (index % 120),
            ),
            partition_key=partition_key,
        )
    if kind == "invalid_base64":
        return build_raw_kinesis_record(
            sequence_number,
            f"%%%invalid-{index}%%%",
            partition_key=partition_key,
        )
    if kind == "invalid_utf8":
        return build_kinesis_record(
            sequence_number,
            b"\xff" + bytes([index % 128]),
            partition_key=partition_key,
        )
    if kind == "invalid_json":
        return build_kinesis_record(
            sequence_number,
            f'{{"broken":{index}',
            partition_key=partition_key,
        )
    if kind == "invalid_event":
        return build_kinesis_record(
            sequence_number,
            _event(user_id=partition_key, event_type="scroll"),
            partition_key=partition_key,
        )
    raise AssertionError(f"unsupported generated record kind: {kind}")


@pytest.mark.property
@given(case=_mixed_batch_cases())
def test_property_14_mixed_poison_batches_isolate_malformed_records(
    case: tuple[list[str], int, set[int]],
) -> None:
    """Feature: pipeline-hardening, Property 14: Mixed poison batches isolate malformed records.

    **Validates: Requirements 10.2, 10.3, 10.4, 10.5, 10.9, 14.4, 14.5, 14.6, 14.17**
    """

    kinds, sequence_start, failed_sends = case
    records = [
        _record_for_kind(kind, str(sequence_start + index), index)
        for index, kind in enumerate(kinds)
    ]
    queue = StrictSQSQueue(
        failures=FailureSchedule.fail_on_calls(
            "send_message",
            failed_sends,
            error_code="ServiceUnavailable",
        )
    )
    table = StrictDynamoTable()
    clock = _CountingClock()

    expected_failures: list[str] = []
    expected_captured_sequences: list[str] = []
    poison_ordinal = 0
    for index, kind in enumerate(kinds):
        if kind == "valid":
            continue
        poison_ordinal += 1
        sequence_number = str(sequence_start + index)
        if poison_ordinal in failed_sends:
            expected_failures.append(sequence_number)
        else:
            expected_captured_sequences.append(sequence_number)

    response = _run_batch(records, table=table, queue=queue, clock=clock)
    messages = _parsed_messages(queue)

    assert _total_events(table) == kinds.count("valid")
    assert len(messages) == len(kinds) - kinds.count("valid") - len(failed_sends)
    assert [message["sequence_number"] for message in messages] == (
        expected_captured_sequences
    )
    assert response == {
        "batchItemFailures": [
            {"itemIdentifier": sequence_number}
            for sequence_number in expected_failures
        ]
    }
    assert clock.calls == 1


_VALID_DIAGNOSTIC_TEXT = st.text(
    alphabet=st.characters(blacklist_categories=("Cs",)),
    max_size=5_000,
)


@st.composite
def _diagnostic_cases(draw: st.DrawFn) -> tuple[str, str, bytes]:
    mode = draw(st.sampled_from(("decoded", "invalid_base64", "invalid_utf8")))
    if mode == "decoded":
        source = draw(_VALID_DIAGNOSTIC_TEXT)
        digest_input = source.encode("utf-8")
    elif mode == "invalid_base64":
        encoded_text = draw(_VALID_DIAGNOSTIC_TEXT)
        source = f"<base64:{encoded_text}>"
        digest_input = encoded_text.encode("utf-8")
    else:
        digest_input = draw(st.binary(max_size=18_000))
        encoded_text = base64.b64encode(digest_input).decode("ascii")
        source = f"<base64:{encoded_text}>"
    return mode, source, digest_input


def _preview_oracle(source: str) -> tuple[str, bool]:
    byte_count = 0
    prefix: list[str] = []
    for character in source:
        encoded_size = len(character.encode("utf-8"))
        if (
            len(prefix) == _PREVIEW_CODEPOINT_LIMIT
            or byte_count + encoded_size > _PREVIEW_UTF8_LIMIT
        ):
            break
        prefix.append(character)
        byte_count += encoded_size
    preview = "".join(prefix)
    return preview, len(preview) != len(source)


@pytest.mark.property
@given(
    diagnostic=_diagnostic_cases(),
    reason=st.sampled_from(_SANITIZED_REASONS),
    include_source_arn=st.booleans(),
    sequence_number=st.integers(min_value=0, max_value=10**50).map(str),
    partition_key=st.text(
        alphabet="abcdefghijklmnopqrstuvwxyz0123456789-_.:",
        min_size=1,
        max_size=24,
    ),
    received_at_epoch_ms=st.integers(min_value=0, max_value=10**15),
)
@example(
    diagnostic=("decoded", "a" * 4_097, b"a" * 4_097),
    reason="invalid_json",
    include_source_arn=True,
    sequence_number="9" * 129,
    partition_key="boundary-ascii",
    received_at_epoch_ms=123,
)
@example(
    diagnostic=(
        "decoded",
        "🙂" * 4_097,
        ("🙂" * 4_097).encode("utf-8"),
    ),
    reason="invalid_json",
    include_source_arn=False,
    sequence_number="1",
    partition_key="boundary-utf8",
    received_at_epoch_ms=456,
)
@example(
    diagnostic=(
        "invalid_utf8",
        "<base64:" + "A" * 20_000 + ">",
        b"\xff" * 20_000,
    ),
    reason="invalid_utf8",
    include_source_arn=True,
    sequence_number="2",
    partition_key="fallback",
    received_at_epoch_ms=789,
)
def test_property_15_dlq_envelopes_preserve_bounded_diagnostics_without_raw_payloads(
    diagnostic: tuple[str, str, bytes],
    reason: str,
    include_source_arn: bool,
    sequence_number: str,
    partition_key: str,
    received_at_epoch_ms: int,
) -> None:
    """Feature: pipeline-hardening, Property 15: DLQ envelopes preserve bounded diagnostics without raw payloads.

    **Validates: Requirements 10.2, 10.5, 10.9, 14.7, 14.8, 14.11, 14.12, 14.13, 14.14, 14.15, 14.16, 14.20**
    """

    mode, preview_source, digest_input = diagnostic
    source_arn = (
        "arn:aws:kinesis:us-east-1:111122223333:stream/property"
        if include_source_arn
        else None
    )
    record = build_kinesis_record(
        sequence_number,
        "ignored",
        partition_key=partition_key,
        event_source_arn=source_arn,
    )

    body = lf.build_dlq_envelope(
        record,
        reason=reason,
        payload_digest_input=digest_input,
        payload_preview_source=preview_source,
        received_at_epoch_ms=received_at_epoch_ms,
    )
    message = json.loads(body)
    expected_preview, expected_truncation = _preview_oracle(preview_source)
    expected_fields = {
        "reason",
        "payload_preview",
        "payload_digest",
        "payload_truncated",
        "sequence_number",
        "partition_key",
        "received_at_epoch_ms",
    }
    if include_source_arn:
        expected_fields.add("source_arn")

    assert set(message) == expected_fields
    assert message["payload_preview"] == expected_preview
    assert preview_source.startswith(message["payload_preview"])
    assert len(message["payload_preview"]) <= _PREVIEW_CODEPOINT_LIMIT
    assert len(message["payload_preview"].encode("utf-8")) <= _PREVIEW_UTF8_LIMIT
    assert message["payload_truncated"] is expected_truncation
    assert message["payload_digest"] == hashlib.sha256(digest_input).hexdigest()
    assert message["reason"] == reason
    assert message["sequence_number"] == sequence_number
    assert message["partition_key"] == partition_key
    assert message["received_at_epoch_ms"] == received_at_epoch_ms
    if include_source_arn:
        assert message["source_arn"] == source_arn
    if mode != "decoded":
        assert preview_source.startswith("<base64:")
    assert "raw_payload" not in message
    assert "raw_payload" not in body
    assert body.isascii()
    assert len(body.encode("utf-8")) <= _DLQ_BODY_BYTE_LIMIT
    assert all(is_sqs_allowed_character(character) for character in body)
    validate_sqs_body(body)


@st.composite
def _redelivery_cases(
    draw: st.DrawFn,
) -> tuple[int, set[int], str, bytes]:
    delivery_count = draw(st.integers(min_value=1, max_value=8))
    failed_deliveries = draw(
        st.sets(
            st.integers(min_value=1, max_value=delivery_count),
            max_size=delivery_count - 1,
        )
    )
    sequence_number = str(draw(st.integers(min_value=1, max_value=10**30)))
    payload = b"\xff" + draw(st.binary(max_size=128))
    return delivery_count, failed_deliveries, sequence_number, payload


@pytest.mark.property
@given(case=_redelivery_cases())
@example(case=(5, {2, 4}, "22", b"\xff\x00stable-payload"))
def test_property_16_poison_redelivery_retains_diagnostic_identity(
    case: tuple[int, set[int], str, bytes],
) -> None:
    """Feature: pipeline-hardening, Property 16: Poison redelivery retains diagnostic identity.

    **Validates: Requirements 10.2, 10.3, 10.5, 10.9, 14.18**
    """

    delivery_count, failed_deliveries, sequence_number, payload = case
    queue = StrictSQSQueue(
        failures=FailureSchedule.fail_on_calls(
            "send_message",
            failed_deliveries,
            error_code="ServiceUnavailable",
        )
    )
    table = StrictDynamoTable()
    clock = _CountingClock()
    poison = build_kinesis_record(
        sequence_number,
        payload,
        partition_key="poison-partition",
    )

    successful_deliveries = 0
    for delivery_number in range(1, delivery_count + 1):
        before = queue.snapshot()
        response = _run_batch([poison], table=table, queue=queue, clock=clock)
        if delivery_number in failed_deliveries:
            assert response == {
                "batchItemFailures": [{"itemIdentifier": sequence_number}]
            }
            assert queue.snapshot() == before
        else:
            successful_deliveries += 1
            assert response == {"batchItemFailures": []}
            assert len(queue.snapshot()) == len(before) + 1
        clock.advance(1)

    messages = _parsed_messages(queue)
    expected_digest = hashlib.sha256(payload).hexdigest()
    assert len(messages) == successful_deliveries
    assert successful_deliveries == delivery_count - len(failed_deliveries)
    assert {message["sequence_number"] for message in messages} == {
        sequence_number
    }
    assert {message["payload_digest"] for message in messages} == {
        expected_digest
    }
    assert table.snapshot() == {}
    assert clock.calls == delivery_count
