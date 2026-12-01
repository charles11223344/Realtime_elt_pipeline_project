"""Hypothesis properties for one-shard replay and failure selection."""

from __future__ import annotations

from collections import Counter, defaultdict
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
)

_PROCESSING_TIME = 1_700_000_040
_DLQ_URL = "https://sqs.test/property-dlq"
_EVENT_TYPES = ("view", "click", "purchase")
_EVENTS = st.fixed_dictionaries(
    {
        "user_id": st.sampled_from(("u0", "u1", "u2")),
        "event_type": st.sampled_from(_EVENT_TYPES),
        # This compact range generates timestamp ties, out-of-order arrivals,
        # and several event-time minute buckets without crossing ingress bounds.
        "timestamp": st.integers(
            min_value=_PROCESSING_TIME - 180,
            max_value=_PROCESSING_TIME + 180,
        ),
    }
)


@dataclass
class _CountingClock:
    current: float = float(_PROCESSING_TIME)
    calls: int = 0

    def time(self) -> float:
        self.calls += 1
        return self.current

    def advance(self, seconds: int) -> None:
        self.current += seconds


def _records(
    events: list[dict[str, Any]],
    sequence_start: int,
) -> list[dict[str, Any]]:
    return [
        build_kinesis_record(
            sequence_start + index,
            event,
            partition_key=event["user_id"],
        )
        for index, event in enumerate(events)
    ]


def _sequence_number(record: dict[str, Any]) -> str:
    return str(record["kinesis"]["sequenceNumber"])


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


def _distinct_event_oracle(
    records: list[dict[str, Any]],
) -> dict[tuple[str, int], dict[str, object]]:
    """Compute distinct-event bucket state independently of production helpers."""

    grouped: dict[tuple[str, int], list[tuple[str, dict[str, Any]]]] = defaultdict(list)
    for record in records:
        sequence_number = _sequence_number(record)
        event = record["_property_event"]
        grouped[(event["user_id"], event["timestamp"] // 60)].append(
            (sequence_number, event)
        )

    expected: dict[tuple[str, int], dict[str, object]] = {}
    for key, group in grouped.items():
        counts = Counter(event["event_type"] for _sequence, event in group)
        maximum_timestamp = max(event["timestamp"] for _sequence, event in group)
        last_tied_event = next(
            event
            for _sequence, event in reversed(group)
            if event["timestamp"] == maximum_timestamp
        )
        expected[key] = {
            "total_events": len(group),
            "view_count": counts["view"],
            "click_count": counts["click"],
            "purchase_count": counts["purchase"],
            "last_event_ts": maximum_timestamp,
            "last_event_type": last_tied_event["event_type"],
        }
    return expected


def _annotated_records(
    events: list[dict[str, Any]],
    sequence_start: int,
) -> list[dict[str, Any]]:
    """Retain an oracle-only event copy outside the serialized Kinesis payload."""

    records = _records(events, sequence_start)
    for record, event in zip(records, events, strict=True):
        record["_property_event"] = dict(event)
    return records


def _deliver_with_lowest_failure_redelivery(
    records: list[dict[str, Any]],
    *,
    batch_size: int,
    table: StrictDynamoTable,
    queue: StrictSQSQueue,
    clock: _CountingClock,
    failure_count: int,
) -> None:
    """Model one-shard retries from the first failed record in each delivery."""

    cursor = 0
    deliveries = 0
    maximum_deliveries = len(records) + failure_count + 1

    while cursor < len(records):
        batch_end = min(cursor + batch_size, len(records))
        delivery_start = cursor

        while True:
            response = _run_batch(
                records[delivery_start:batch_end],
                table=table,
                queue=queue,
                clock=clock,
            )
            deliveries += 1
            assert deliveries <= maximum_deliveries

            failed = {
                item["itemIdentifier"]
                for item in response["batchItemFailures"]
            }
            if not failed:
                break

            delivery_start = next(
                index
                for index in range(delivery_start, batch_end)
                if _sequence_number(records[index]) in failed
            )

        cursor = batch_end


@st.composite
def _replay_cases(
    draw: st.DrawFn,
) -> tuple[list[dict[str, Any]], int, int, tuple[bool, ...]]:
    events = draw(st.lists(_EVENTS, min_size=1, max_size=18))
    sequence_start = draw(st.integers(min_value=1, max_value=10**30))
    batch_size = draw(st.integers(min_value=1, max_value=100))
    failure_flags = tuple(draw(st.lists(st.booleans(), max_size=6)))
    return events, sequence_start, batch_size, failure_flags


@pytest.mark.property
@given(case=_replay_cases())
@example(
    case=(
        [
            {"user_id": "u0", "event_type": "view", "timestamp": _PROCESSING_TIME},
            {"user_id": "u1", "event_type": "click", "timestamp": _PROCESSING_TIME + 1},
            {"user_id": "u0", "event_type": "purchase", "timestamp": _PROCESSING_TIME},
        ],
        10,
        1,
        (False, True, True, False),
    )
)
@example(
    case=(
        [
            {"user_id": "u0", "event_type": "view", "timestamp": _PROCESSING_TIME + 5},
            {"user_id": "u0", "event_type": "click", "timestamp": _PROCESSING_TIME + 5},
        ],
        20,
        100,
        (True,),
    )
)
def test_property_10_finite_one_shard_redelivery_converges_to_distinct_event_state(
    case: tuple[list[dict[str, Any]], int, int, tuple[bool, ...]],
) -> None:
    """Feature: pipeline-hardening, Property 10: Finite one-shard redelivery converges to distinct-event state.

    **Validates: Requirements 10.2, 10.3, 10.4, 10.9, 13.1, 13.2, 13.3**
    """

    events, sequence_start, batch_size, failure_flags = case
    records = _annotated_records(events, sequence_start)
    failure_code = "ProvisionedThroughputExceededException"
    schedule = FailureSchedule(
        {
            "update_item": [
                failure_code if should_fail else None
                for should_fail in failure_flags
            ]
        }
    )
    table = StrictDynamoTable(failures=schedule)
    queue = StrictSQSQueue()
    clock = _CountingClock()

    _deliver_with_lowest_failure_redelivery(
        records,
        batch_size=batch_size,
        table=table,
        queue=queue,
        clock=clock,
        failure_count=sum(failure_flags),
    )

    expected = _distinct_event_oracle(records)
    actual = table.snapshot()
    assert set(actual) == set(expected)
    for key, expected_bucket in expected.items():
        for field, expected_value in expected_bucket.items():
            assert actual[key][field] == expected_value
    assert queue.snapshot() == []


@pytest.mark.property
@given(
    events=st.lists(_EVENTS, min_size=1, max_size=18),
    sequence_start=st.integers(min_value=1, max_value=10**30),
    elapsed_seconds=st.integers(min_value=0, max_value=3_600),
)
def test_property_11_immediate_successful_duplicate_delivery_is_a_no_op(
    events: list[dict[str, Any]],
    sequence_start: int,
    elapsed_seconds: int,
) -> None:
    """Feature: pipeline-hardening, Property 11: Immediate successful duplicate delivery is a no-op.

    **Validates: Requirements 10.2, 10.3, 10.4, 10.9, 13.4**
    """

    records = _records(events, sequence_start)
    table = StrictDynamoTable()
    queue = StrictSQSQueue()
    clock = _CountingClock()

    first_response = _run_batch(records, table=table, queue=queue, clock=clock)
    first_table_snapshot = table.snapshot()
    first_queue_snapshot = queue.snapshot()
    clock.advance(elapsed_seconds)
    second_response = _run_batch(records, table=table, queue=queue, clock=clock)

    assert first_response == {"batchItemFailures": []}
    assert second_response == {"batchItemFailures": []}
    assert table.snapshot() == first_table_snapshot
    assert queue.snapshot() == first_queue_snapshot


@st.composite
def _failed_bucket_cases(
    draw: st.DrawFn,
) -> tuple[list[dict[str, Any]], int, set[tuple[str, int]]]:
    events = draw(st.lists(_EVENTS, min_size=1, max_size=18))
    sequence_start = draw(st.integers(min_value=1, max_value=10**30))
    bucket_order = list(
        dict.fromkeys(
            (event["user_id"], event["timestamp"] // 60)
            for event in events
        )
    )
    failed_buckets = draw(
        st.sets(
            st.sampled_from(bucket_order),
            max_size=len(bucket_order),
        )
    )
    return events, sequence_start, failed_buckets


def _failed_identifier_oracle(
    events: list[dict[str, Any]],
    sequence_start: int,
    failed_buckets: set[tuple[str, int]],
) -> list[str]:
    expected: list[str] = []
    emitted: set[str] = set()
    for index, event in enumerate(events):
        sequence_number = str(sequence_start + index)
        bucket = (event["user_id"], event["timestamp"] // 60)
        if bucket in failed_buckets and sequence_number not in emitted:
            expected.append(sequence_number)
            emitted.add(sequence_number)
    return expected


@pytest.mark.property
@given(case=_failed_bucket_cases())
@example(
    case=(
        [
            {"user_id": "u0", "event_type": "view", "timestamp": _PROCESSING_TIME},
            {"user_id": "u1", "event_type": "click", "timestamp": _PROCESSING_TIME},
            {"user_id": "u0", "event_type": "purchase", "timestamp": _PROCESSING_TIME + 1},
        ],
        30,
        {("u0", _PROCESSING_TIME // 60)},
    )
)
def test_property_12_bucket_failures_select_exact_ordered_identifiers(
    case: tuple[list[dict[str, Any]], int, set[tuple[str, int]]],
) -> None:
    """Feature: pipeline-hardening, Property 12: Bucket failures select exact ordered identifiers.

    **Validates: Requirements 10.2, 10.3, 10.4, 10.9, 13.5, 13.6**
    """

    events, sequence_start, failed_buckets = case
    records = _records(events, sequence_start)
    bucket_order = list(
        dict.fromkeys(
            (event["user_id"], event["timestamp"] // 60)
            for event in events
        )
    )
    failure_code = "ProvisionedThroughputExceededException"
    table = StrictDynamoTable(
        failures=FailureSchedule(
            {
                "update_item": [
                    failure_code if bucket in failed_buckets else None
                    for bucket in bucket_order
                ]
            }
        )
    )
    queue = StrictSQSQueue()
    clock = _CountingClock()

    response = _run_batch(records, table=table, queue=queue, clock=clock)
    actual_identifiers = [
        item["itemIdentifier"]
        for item in response["batchItemFailures"]
    ]
    expected_identifiers = _failed_identifier_oracle(
        events,
        sequence_start,
        failed_buckets,
    )

    assert actual_identifiers == expected_identifiers
    assert len(actual_identifiers) == len(set(actual_identifiers))
    assert set(table.snapshot()) == set(bucket_order) - failed_buckets
    assert queue.snapshot() == []
