"""Focused offline tests for stream safety, DLQ bounds, and replay ordering."""

from __future__ import annotations

import base64
import hashlib
import json
from dataclasses import dataclass
from typing import Any

import pytest

from lambda_fn import lambda_function as lf
from shared.features import MAX_TIMESTAMP, build_sliding_window_features
from tests.property_helpers import (
    FailureSchedule,
    StrictDynamoTable,
    StrictSQSQueue,
    build_kinesis_record,
    build_raw_kinesis_record,
    client_error,
    validate_sqs_body,
)

BASE = 1_700_000_040
DLQ_URL = "https://sqs.test/dlq"


@dataclass
class CountingClock:
    current: float = float(BASE)
    calls: int = 0

    def time(self) -> float:
        self.calls += 1
        return self.current

    def advance(self, seconds: float) -> None:
        self.current += seconds


class UserFailingTable(StrictDynamoTable):
    """Strict table that fails writes for selected partition keys."""

    def __init__(self, failed_users: set[str]) -> None:
        super().__init__()
        self.failed_users = failed_users

    def update_item(self, **kwargs: Any) -> dict[str, Any]:
        if kwargs["Key"]["user_id"] in self.failed_users:
            raise client_error("ProvisionedThroughputExceededException", "UpdateItem")
        return super().update_item(**kwargs)


def event(user: str = "u1", event_type: str = "view", timestamp: int = BASE) -> dict[str, Any]:
    return {"user_id": user, "event_type": event_type, "timestamp": timestamp}


def run_batch(
    records: list[dict[str, Any]],
    *,
    table: StrictDynamoTable | None = None,
    queue: StrictSQSQueue | None = None,
    clock: CountingClock | None = None,
) -> tuple[dict[str, Any], StrictDynamoTable, StrictSQSQueue, CountingClock]:
    target_table = table or StrictDynamoTable()
    target_queue = queue or StrictSQSQueue()
    target_clock = clock or CountingClock()
    response = lf.process_batch(
        {"Records": records},
        table=target_table,
        sqs=target_queue,
        dlq_url=DLQ_URL,
        clock=target_clock,
    )
    return response, target_table, target_queue, target_clock


def parsed_messages(queue: StrictSQSQueue) -> list[dict[str, Any]]:
    return [json.loads(body) for body in queue.messages]


def total_events(table: StrictDynamoTable, user: str = "u1") -> int:
    return sum(
        int(item["total_events"])
        for (item_user, _window_min), item in table.snapshot().items()
        if item_user == user
    )


def test_lambda_handler_is_a_thin_aws_dependency_wrapper(monkeypatch: pytest.MonkeyPatch) -> None:
    table = StrictDynamoTable()
    queue = StrictSQSQueue()
    clock = CountingClock()
    monkeypatch.setattr(lf, "table", table)
    monkeypatch.setattr(lf, "sqs", queue)
    monkeypatch.setattr(lf, "DLQ_URL", DLQ_URL)
    monkeypatch.setattr(lf, "_SYSTEM_CLOCK", clock)
    monkeypatch.delenv("DLQ_URL", raising=False)

    response = lf.lambda_handler(
        {"Records": [build_kinesis_record(1, event(), partition_key="u1")]},
        None,
    )

    assert response == {"batchItemFailures": []}
    assert total_events(table) == 1
    assert queue.messages == []
    assert clock.calls == 1


def test_process_batch_captures_clock_once_and_enforces_future_boundary() -> None:
    clock = CountingClock(BASE + 0.75)
    records = [
        build_kinesis_record(1, event(timestamp=BASE + 300), partition_key="u1"),
        build_kinesis_record(2, event(timestamp=BASE + 301), partition_key="u1"),
    ]

    response, table, queue, _ = run_batch(records, clock=clock)

    assert response == {"batchItemFailures": []}
    assert clock.calls == 1
    assert total_events(table) == 1
    message = parsed_messages(queue)[0]
    assert message["reason"] == "timestamp_too_far_in_future"
    assert message["received_at_epoch_ms"] == int((BASE + 0.75) * 1_000)
    only_item = next(iter(table.snapshot().values()))
    assert only_item["updated_at_ms"] == int((BASE + 0.75) * 1_000)


def test_processing_time_millisecond_timestamp_has_epoch_seconds_reason() -> None:
    record = build_kinesis_record(
        7,
        event(timestamp=BASE * 1_000),
        partition_key="u1",
    )

    response, table, queue, _ = run_batch([record])

    assert response == {"batchItemFailures": []}
    assert table.snapshot() == {}
    assert parsed_messages(queue)[0]["reason"] == "timestamp_must_use_epoch_seconds"


@pytest.mark.parametrize(
    ("record", "expected_reason"),
    [
        (build_raw_kinesis_record(1, "%%%not-base64%%%"), "invalid_base64"),
        (build_kinesis_record(2, b"\xff\xfe"), "invalid_utf8"),
        (build_kinesis_record(3, '{"user_id":"u1",broken'), "invalid_json"),
        (build_kinesis_record(5, event(event_type="scroll")), "invalid_event"),
        (
            build_kinesis_record(6, event(timestamp=MAX_TIMESTAMP + 1)),
            "timestamp_exceeds_maximum",
        ),
    ],
)
def test_each_malformed_category_is_isolated(
    record: dict[str, Any], expected_reason: str
) -> None:
    response, table, queue, _ = run_batch([record])

    assert response == {"batchItemFailures": []}
    assert table.snapshot() == {}
    assert [message["reason"] for message in parsed_messages(queue)] == [expected_reason]


def test_json_parser_recursion_is_isolated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_loads = json.loads

    def parser_recursion(_text: str) -> object:
        raise RecursionError("nested input exceeded the parser limit")

    monkeypatch.setattr(lf.json, "loads", parser_recursion)
    response, table, queue, _ = run_batch(
        [build_kinesis_record(4, event(), partition_key="u1")]
    )

    assert response == {"batchItemFailures": []}
    assert table.snapshot() == {}
    assert original_loads(queue.messages[0])["reason"] == "json_nesting_too_deep"


def test_mixed_batch_continues_after_each_poison_record() -> None:
    records = [
        build_raw_kinesis_record(1, "not base64"),
        build_kinesis_record(2, event(event_type="view"), partition_key="u1"),
        build_kinesis_record(3, b"\xff"),
        build_kinesis_record(4, event(event_type="click"), partition_key="u1"),
        build_kinesis_record(5, "not-json"),
        build_kinesis_record(6, event(event_type="purchase"), partition_key="u1"),
        build_kinesis_record(7, event(event_type="other")),
        build_kinesis_record(8, event(event_type="view"), partition_key="u1"),
    ]

    response, table, queue, _ = run_batch(records)

    assert response == {"batchItemFailures": []}
    assert total_events(table) == 4
    assert [message["reason"] for message in parsed_messages(queue)] == [
        "invalid_base64",
        "invalid_utf8",
        "invalid_json",
        "invalid_event",
    ]


def test_decoded_text_preview_digest_and_ascii_serialization_are_exact() -> None:
    payload = 'not-json\x00漢🙂"\\\n'
    payload_bytes = payload.encode("utf-8")
    source_arn = "arn:aws:kinesis:us-east-1:111122223333:stream/test"
    record = build_kinesis_record(
        11,
        payload_bytes,
        partition_key="partition-1",
        event_source_arn=source_arn,
    )

    _, _, queue, _ = run_batch([record])

    body = queue.messages[0]
    message = json.loads(body)
    assert message == {
        "reason": "invalid_json",
        "payload_preview": payload,
        "payload_digest": hashlib.sha256(payload_bytes).hexdigest(),
        "payload_truncated": False,
        "sequence_number": "11",
        "partition_key": "partition-1",
        "received_at_epoch_ms": BASE * 1_000,
        "source_arn": source_arn,
    }
    assert body.isascii()
    assert "raw_payload" not in body
    validate_sqs_body(body)


@pytest.mark.parametrize("failure_kind", ["base64", "utf8"])
def test_decode_failures_use_exact_base64_fallback_and_complete_digest(
    failure_kind: str,
) -> None:
    if failure_kind == "base64":
        encoded_data = "%%%not-base64%%%"
        record = build_raw_kinesis_record(12, encoded_data)
        digest_input = encoded_data.encode("utf-8")
        expected_reason = "invalid_base64"
    else:
        digest_input = b"\xff\xfe\x00"
        encoded_data = base64.b64encode(digest_input).decode("ascii")
        record = build_raw_kinesis_record(12, encoded_data)
        expected_reason = "invalid_utf8"

    _, _, queue, _ = run_batch([record])

    message = parsed_messages(queue)[0]
    assert message["reason"] == expected_reason
    assert message["payload_preview"] == f"<base64:{encoded_data}>"
    assert message["payload_digest"] == hashlib.sha256(digest_input).hexdigest()
    assert message["payload_truncated"] is False


def test_dlq_builder_honors_codepoint_and_utf8_preview_boundaries() -> None:
    record = build_kinesis_record(
        "9" * 129,
        "ignored",
        partition_key="pk",
        event_source_arn="arn:aws:kinesis:region:account:stream/example",
    )

    for source in ("漢" * 4_096, "🙂" * 4_096):
        body = lf.build_dlq_envelope(
            record,
            reason="invalid_json",
            payload_digest_input=source.encode("utf-8"),
            payload_preview_source=source,
            received_at_epoch_ms=123,
        )
        message = json.loads(body)
        assert message["payload_preview"] == source
        assert message["payload_truncated"] is False
        assert len(message["payload_preview"]) == lf.MAX_PREVIEW_CODEPOINTS
        assert len(message["payload_preview"].encode("utf-8")) <= lf.MAX_PREVIEW_UTF8_BYTES

    oversized = "🙂" * 4_097 + "never-retained"
    body = lf.build_dlq_envelope(
        record,
        reason="invalid_json",
        payload_digest_input=oversized.encode("utf-8"),
        payload_preview_source=oversized,
        received_at_epoch_ms=123,
    )
    message = json.loads(body)
    assert message["payload_preview"] == "🙂" * 4_096
    assert message["payload_truncated"] is True
    assert message["payload_digest"] == hashlib.sha256(oversized.encode("utf-8")).hexdigest()


def test_hostile_large_diagnostic_remains_allowlisted_and_below_sqs_limit() -> None:
    record = build_kinesis_record(13, "ignored", partition_key="pk")
    source = ('\x00\n\r\t"\\漢🙂' * 50_000) + "suffix"
    complete_digest_input = source.encode("utf-8")

    body = lf.build_dlq_envelope(
        record,
        reason="invalid_json",
        payload_digest_input=complete_digest_input,
        payload_preview_source=source,
        received_at_epoch_ms=BASE * 1_000,
    )
    message = json.loads(body)

    assert set(message) == {
        "reason",
        "payload_preview",
        "payload_digest",
        "payload_truncated",
        "sequence_number",
        "partition_key",
        "received_at_epoch_ms",
    }
    assert len(message["payload_preview"]) <= lf.MAX_PREVIEW_CODEPOINTS
    assert len(message["payload_preview"].encode("utf-8")) <= lf.MAX_PREVIEW_UTF8_BYTES
    assert message["payload_truncated"] is True
    assert message["payload_digest"] == hashlib.sha256(complete_digest_input).hexdigest()
    assert "raw_payload" not in message
    assert body.isascii()
    assert len(body.encode("utf-8")) <= lf.MAX_DLQ_BODY_BYTES
    validate_sqs_body(body)


def test_dlq_builder_rejects_unsanitized_reasons() -> None:
    record = build_kinesis_record(14, "ignored")
    with pytest.raises(ValueError, match="sanitized poison reason"):
        lf.build_dlq_envelope(
            record,
            reason="JSONDecodeError: attacker-controlled details",
            payload_digest_input=b"payload",
            payload_preview_source="payload",
            received_at_epoch_ms=1,
        )


def test_failed_strict_sqs_send_reports_only_the_poison_identifier() -> None:
    queue = StrictSQSQueue(
        failures=FailureSchedule({"send_message": ["ServiceUnavailable"]})
    )
    records = [
        build_kinesis_record(20, "not-json"),
        build_kinesis_record(21, event(), partition_key="u1"),
    ]

    response, table, _, _ = run_batch(records, queue=queue)

    assert response == {"batchItemFailures": [{"itemIdentifier": "20"}]}
    assert queue.messages == []
    assert total_events(table) == 1


def test_poison_redelivery_retains_sequence_and_digest_identity() -> None:
    queue = StrictSQSQueue()
    table = StrictDynamoTable()
    clock = CountingClock()
    poison = build_kinesis_record(22, b"\xff\x00")

    for _ in range(3):
        response, _, _, _ = run_batch(
            [poison], table=table, queue=queue, clock=clock
        )
        assert response == {"batchItemFailures": []}
        clock.advance(1)

    messages = parsed_messages(queue)
    assert len(messages) == 3
    assert {message["sequence_number"] for message in messages} == {"22"}
    assert len({message["payload_digest"] for message in messages}) == 1
    assert len({message["received_at_epoch_ms"] for message in messages}) == 3


def test_pad_seq_supports_full_width_and_preserves_numeric_order() -> None:
    boundary = "9" * 129
    assert lf.SEQ_WIDTH == 129
    assert len(lf.pad_seq("0")) == 129
    assert len(lf.pad_seq("1")) == 129
    assert lf.pad_seq(boundary) == boundary
    assert int(lf.pad_seq("00042")) == 42
    assert lf.pad_seq("9") < lf.pad_seq("10")
    assert lf.pad_seq("9" * 128) < lf.pad_seq("1" + "0" * 128)


@pytest.mark.parametrize(
    "value",
    [
        "",
        "+1",
        "-1",
        " 1",
        "1 ",
        "1.0",
        "12a",
        "１２",
        "١٢",
        "1" * 130,
        None,
        1,
    ],
)
def test_pad_seq_rejects_every_non_ascii_decimal_domain(value: object) -> None:
    with pytest.raises(ValueError, match="ASCII decimal"):
        lf.pad_seq(value)  # type: ignore[arg-type]


def test_immediate_duplicate_delivery_is_a_complete_noop() -> None:
    table = StrictDynamoTable()
    queue = StrictSQSQueue()
    batch = [
        build_kinesis_record(30, event(event_type="view"), partition_key="u1"),
        build_kinesis_record(31, event(event_type="click"), partition_key="u1"),
    ]

    run_batch(batch, table=table, queue=queue)
    first_snapshot = table.snapshot()
    run_batch(batch, table=table, queue=queue)

    assert table.snapshot() == first_snapshot
    assert total_events(table) == 2


def test_lowest_failure_redelivery_converges_without_double_counting() -> None:
    failures = FailureSchedule(
        {"update_item": [None, "ProvisionedThroughputExceededException"]}
    )
    table = StrictDynamoTable(failures=failures)
    queue = StrictSQSQueue()
    first_batch = [
        build_kinesis_record(40, event("u1"), partition_key="u1"),
        build_kinesis_record(41, event("u2"), partition_key="u2"),
        build_kinesis_record(42, event("u1", "click"), partition_key="u1"),
    ]

    first, _, _, _ = run_batch(first_batch, table=table, queue=queue)
    assert first == {"batchItemFailures": [{"itemIdentifier": "41"}]}

    replay_from_lowest_failure = first_batch[1:] + [
        build_kinesis_record(43, event("u1", "view"), partition_key="u1")
    ]
    second, _, _, _ = run_batch(
        replay_from_lowest_failure,
        table=table,
        queue=queue,
    )

    assert second == {"batchItemFailures": []}
    assert total_events(table, "u1") == 3
    assert total_events(table, "u2") == 1


def test_transient_bucket_failure_replay_converges_and_later_duplicate_is_noop() -> None:
    table = StrictDynamoTable(
        failures=FailureSchedule(
            {"update_item": ["ProvisionedThroughputExceededException"]}
        )
    )
    queue = StrictSQSQueue()
    batch = [
        build_kinesis_record(50, event(event_type="view"), partition_key="u1"),
        build_kinesis_record(51, event(event_type="click"), partition_key="u1"),
    ]

    first, _, _, _ = run_batch(batch, table=table, queue=queue)
    assert first == {
        "batchItemFailures": [
            {"itemIdentifier": "50"},
            {"itemIdentifier": "51"},
        ]
    }

    second, _, _, _ = run_batch(batch, table=table, queue=queue)
    assert second == {"batchItemFailures": []}
    converged = table.snapshot()
    run_batch(batch, table=table, queue=queue)

    assert table.snapshot() == converged
    assert total_events(table) == 2


def test_out_of_order_events_preserve_maximum_and_equal_time_sequence_order() -> None:
    table = StrictDynamoTable()
    queue = StrictSQSQueue()

    run_batch(
        [
            build_kinesis_record(
                60,
                event(event_type="click", timestamp=BASE + 50),
                partition_key="u1",
            )
        ],
        table=table,
        queue=queue,
    )
    run_batch(
        [
            build_kinesis_record(
                61,
                event(event_type="view", timestamp=BASE + 10),
                partition_key="u1",
            ),
            build_kinesis_record(
                62,
                event(event_type="purchase", timestamp=BASE + 50),
                partition_key="u1",
            ),
        ],
        table=table,
        queue=queue,
    )

    item = table.snapshot()[("u1", BASE // 60)]
    assert item["total_events"] == 3
    assert item["last_event_ts"] == BASE + 50
    assert item["last_event_type"] == "purchase"
    assert item["expires_at"] == (BASE // 60) * 60 + 3_600


def test_event_time_bucket_visibility_changes_only_at_query_boundaries() -> None:
    table = StrictDynamoTable()
    records = [
        build_kinesis_record(
            70,
            event(timestamp=BASE - 300),
            partition_key="u1",
        ),
        build_kinesis_record(
            71,
            event(timestamp=BASE - 301),
            partition_key="u1",
        ),
        build_kinesis_record(
            72,
            event(timestamp=BASE + 300),
            partition_key="u1",
        ),
    ]

    response, _, _, _ = run_batch(records, table=table)
    snapshot = table.snapshot()

    assert response == {"batchItemFailures": []}
    assert set(snapshot) == {
        ("u1", (BASE - 300) // 60),
        ("u1", (BASE - 301) // 60),
        ("u1", (BASE + 300) // 60),
    }
    for (_user, window_min), item in snapshot.items():
        assert item["expires_at"] == window_min * 60 + 3_600

    current = build_sliding_window_features(snapshot.values(), BASE)
    when_future_bucket_is_current = build_sliding_window_features(
        snapshot.values(), BASE + 300
    )
    assert current["total_events_5m"] == 1
    assert when_future_bucket_is_current["total_events_5m"] == 1
    assert current["last_event_ts"] == BASE - 300
    assert when_future_bucket_is_current["last_event_ts"] == BASE + 300


def test_failures_are_unique_current_batch_identifiers_in_batch_order() -> None:
    table = UserFailingTable({"u2", "u3"})
    queue = StrictSQSQueue(
        failures=FailureSchedule({"send_message": ["ServiceUnavailable"]})
    )
    records = [
        build_kinesis_record(80, event("u2"), partition_key="u2"),
        build_kinesis_record(81, "not-json"),
        build_kinesis_record(82, event("u1"), partition_key="u1"),
        build_kinesis_record(83, event("u2", "click"), partition_key="u2"),
        build_kinesis_record(84, event("u3"), partition_key="u3"),
    ]

    response, _, _, _ = run_batch(records, table=table, queue=queue)

    assert response == {
        "batchItemFailures": [
            {"itemIdentifier": "80"},
            {"itemIdentifier": "81"},
            {"itemIdentifier": "83"},
            {"itemIdentifier": "84"},
        ]
    }
    assert total_events(table, "u1") == 1
    assert queue.messages == []


def test_one_bucket_is_preaggregated_into_one_write_with_exact_ttl() -> None:
    schedule = FailureSchedule()
    table = StrictDynamoTable(failures=schedule)
    records = [
        build_kinesis_record(index, event(), partition_key="u1")
        for index in range(90, 140)
    ]

    response, _, _, _ = run_batch(records, table=table)

    assert response == {"batchItemFailures": []}
    assert schedule.snapshot()["calls"] == {"update_item": 1}
    item = table.snapshot()[("u1", BASE // 60)]
    assert item["total_events"] == 50
    assert item["expires_at"] == (BASE // 60) * 60 + 3_600
