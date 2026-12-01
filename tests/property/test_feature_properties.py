"""Hypothesis properties for fixed windows and event-time visibility."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

import pytest
from hypothesis import given, strategies as st

from api.app import query_buckets
from lambda_fn import lambda_function as lf
from shared.features import (
    FIXED_LOOKBACK_MINUTES,
    MODEL_FEATURES,
    bucket_expires_at,
    build_sliding_window_features,
    get_query_boundary,
    to_model_input,
)
from tests.property_helpers import (
    StrictDynamoTable,
    StrictSQSQueue,
    build_kinesis_event,
    build_kinesis_record,
)

_EVENT_TYPES = ("view", "click", "purchase")
_DLQ_URL = "https://sqs.test/feature-property-dlq"


class _RecordingDynamoTable(StrictDynamoTable):
    """Strict table that also exposes detached query arguments."""

    def __init__(self) -> None:
        super().__init__()
        self.query_calls: list[dict[str, object]] = []

    def query(self, **kwargs: Any) -> dict[str, Any]:
        self.query_calls.append(dict(kwargs))
        return super().query(**kwargs)


def _condition_values(expression: object) -> tuple[object, object, object]:
    """Read a boto3 key expression without using production query helpers."""

    user_id: object = None
    lower: object = None
    upper: object = None

    def walk(node: object) -> None:
        nonlocal user_id, lower, upper
        operator = getattr(node, "expression_operator", None)
        values = getattr(node, "_values", ())
        if operator == "AND":
            for child in values:
                walk(child)
        elif (
            operator == "="
            and len(values) == 2
            and getattr(values[0], "name", None) == "user_id"
        ):
            user_id = values[1]
        elif (
            operator == "BETWEEN"
            and len(values) == 3
            and getattr(values[0], "name", None) == "window_min"
        ):
            lower, upper = values[1], values[2]

    walk(expression)
    return user_id, lower, upper


@st.composite
def _boundary_cases(draw: st.DrawFn) -> tuple[int, tuple[int, ...]]:
    anchor_minute = draw(st.integers(min_value=10, max_value=10_000_000))
    generated_offsets = draw(
        st.sets(st.integers(min_value=-8, max_value=3), max_size=12)
    )
    # Always include the complete active range and explicit old/future sentinels.
    offsets = generated_offsets | set(range(-6, 2))
    return anchor_minute, tuple(sorted(offsets))


@pytest.mark.property
@given(case=_boundary_cases())
def test_property_17_fixed_query_boundaries_select_only_six_active_minute_keys(
    case: tuple[int, tuple[int, ...]],
) -> None:
    """Feature: pipeline-hardening, Property 17: Fixed query boundaries select only the six active minute keys.

    **Validates: Requirements 10.2, 10.9, 15.1, 15.2, 15.3, 15.4, 15.12, 15.13**
    """

    anchor_minute, minute_offsets = case
    table = _RecordingDynamoTable()
    for offset in minute_offsets:
        window_min = anchor_minute + offset
        table.seed_item({"user_id": "boundary-user", "window_min": window_min})
        table.seed_item({"user_id": "other-user", "window_min": window_min})

    # Running every offset explicitly proves the whole-oldest-minute bound for
    # all possible positions of the exact cutoff within a minute.
    for second_offset in range(60):
        query_time = anchor_minute * 60 + second_offset
        expected_lower = (query_time - 300) // 60
        expected_upper = query_time // 60

        assert get_query_boundary(query_time) == (expected_lower, expected_upper)
        selected = query_buckets(table, "boundary-user", query_time)
        selected_minutes = [int(item["window_min"]) for item in selected]
        expected_minutes = [
            anchor_minute + offset
            for offset in minute_offsets
            if expected_lower <= anchor_minute + offset <= expected_upper
        ]

        assert selected_minutes == expected_minutes
        assert selected_minutes == list(range(anchor_minute - 5, anchor_minute + 1))
        assert len(selected_minutes) <= 6
        assert all(expected_lower <= minute <= expected_upper for minute in selected_minutes)
        assert anchor_minute + 1 not in selected_minutes

        query_call = table.query_calls[-1]
        assert set(query_call) == {"KeyConditionExpression", "Limit"}
        assert query_call["Limit"] == 6
        assert _condition_values(query_call["KeyConditionExpression"]) == (
            "boundary-user",
            expected_lower,
            expected_upper,
        )

        exact_cutoff = query_time - 300
        oldest_included_event = expected_lower * 60
        overcount_seconds = exact_cutoff - oldest_included_event
        assert overcount_seconds == second_offset
        assert 0 <= overcount_seconds <= 59


@st.composite
def _feature_cases(
    draw: st.DrawFn,
) -> tuple[int, list[dict[str, object]], list[dict[str, object]]]:
    anchor_minute = draw(st.integers(min_value=10, max_value=10_000_000))
    second_offset = draw(st.integers(min_value=0, max_value=59))
    query_time = anchor_minute * 60 + second_offset
    minute_offsets = draw(
        st.lists(
            st.integers(min_value=-8, max_value=2),
            unique=True,
            max_size=11,
        )
    )

    buckets: list[dict[str, object]] = []
    for minute_offset in minute_offsets:
        views = draw(st.integers(min_value=0, max_value=40))
        clicks = draw(st.integers(min_value=0, max_value=40))
        purchases = draw(st.integers(min_value=0, max_value=20))
        if views + clicks + purchases == 0:
            views = 1
        positive_types = [
            event_type
            for event_type, count in (
                ("view", views),
                ("click", clicks),
                ("purchase", purchases),
            )
            if count > 0
        ]
        last_event_type = draw(st.sampled_from(positive_types))
        window_min = anchor_minute + minute_offset
        last_event_ts = window_min * 60 + draw(
            st.integers(min_value=0, max_value=59)
        )
        has_update_time = draw(st.booleans())
        freshness_ms = draw(st.integers(min_value=0, max_value=5_000))
        updated_at_ms = (
            last_event_ts * 1_000 + freshness_ms if has_update_time else 0
        )
        buckets.append(
            {
                "user_id": "feature-user",
                "window_min": window_min,
                "total_events": views + clicks + purchases,
                "view_count": views,
                "click_count": clicks,
                "purchase_count": purchases,
                "last_event_type": last_event_type,
                "last_event_ts": last_event_ts,
                "updated_at_ms": updated_at_ms,
            }
        )

    order = draw(st.permutations(tuple(range(len(buckets)))))
    permutation = [buckets[index] for index in order]
    return query_time, buckets, permutation


def _feature_oracle(
    buckets: list[dict[str, object]], query_time: int
) -> dict[str, object]:
    """Compute fixed-window features without production feature helpers."""

    lower_minute = (query_time - 300) // 60
    upper_minute = query_time // 60
    active = [
        bucket
        for bucket in buckets
        if lower_minute <= int(bucket["window_min"]) <= upper_minute
    ]
    views = sum(int(bucket["view_count"]) for bucket in active)
    clicks = sum(int(bucket["click_count"]) for bucket in active)
    purchases = sum(int(bucket["purchase_count"]) for bucket in active)
    total = sum(int(bucket["total_events"]) for bucket in active)

    if not active:
        last_event_type: object = None
        last_event_ts: int | None = None
        recency: float | None = None
        freshness: int | None = None
    else:
        latest = max(active, key=lambda bucket: int(bucket["last_event_ts"]))
        last_event_type = latest["last_event_type"]
        last_event_ts = int(latest["last_event_ts"])
        recency = min(max(0.0, float(query_time - last_event_ts)), 359.0)
        updated_at_ms = int(latest["updated_at_ms"])
        freshness = (
            max(0, updated_at_ms - last_event_ts * 1_000)
            if updated_at_ms
            else None
        )

    return {
        "view_count_5m": views,
        "click_count_5m": clicks,
        "purchase_count_5m": purchases,
        "total_events_5m": total,
        "ctr_5m": clicks / max(views, 1),
        "events_per_min_5m": total / FIXED_LOOKBACK_MINUTES,
        "recency_sec": recency,
        "last_event_type": last_event_type,
        "last_event_ts": last_event_ts,
        "feature_freshness_ms": freshness,
        "active_buckets": len(active),
        "lookback_minutes": FIXED_LOOKBACK_MINUTES,
    }


def _model_vector_oracle(features: dict[str, object]) -> list[float]:
    expected: list[float] = []
    for name in MODEL_FEATURES:
        value = features[name]
        if name == "recency_sec":
            numeric = 300.0 if value is None else float(value)
            numeric = min(max(numeric, 0.0), 300.0)
        else:
            numeric = 0.0 if value is None else float(value)
        expected.append(numeric)
    return expected


def _assert_feature_result(
    actual: dict[str, object], expected: dict[str, object]
) -> None:
    for field in (
        "view_count_5m",
        "click_count_5m",
        "purchase_count_5m",
        "total_events_5m",
        "recency_sec",
        "last_event_type",
        "last_event_ts",
        "feature_freshness_ms",
        "active_buckets",
        "lookback_minutes",
    ):
        assert actual[field] == expected[field]
    assert actual["ctr_5m"] == pytest.approx(expected["ctr_5m"])
    assert actual["events_per_min_5m"] == pytest.approx(
        expected["events_per_min_5m"]
    )


@pytest.mark.property
@given(case=_feature_cases())
def test_property_18_fixed_window_features_match_the_active_minute_oracle(
    case: tuple[int, list[dict[str, object]], list[dict[str, object]]],
) -> None:
    """Feature: pipeline-hardening, Property 18: Fixed-window features match the active-minute oracle.

    **Validates: Requirements 10.2, 10.9, 15.5, 15.6, 15.7, 15.8, 15.9, 15.10, 15.11**
    """

    query_time, buckets, permutation = case
    expected = _feature_oracle(buckets, query_time)
    actual = build_sliding_window_features(buckets, query_time)
    reordered = build_sliding_window_features(permutation, query_time)

    _assert_feature_result(actual, expected)
    _assert_feature_result(reordered, expected)
    assert reordered == actual

    vector = to_model_input(actual)
    assert vector == _model_vector_oracle(expected)
    assert len(vector) == len(MODEL_FEATURES)
    assert all(isinstance(value, float) and math.isfinite(value) for value in vector)
    recency_index = MODEL_FEATURES.index("recency_sec")
    assert 0.0 <= vector[recency_index] <= 300.0

    if actual["active_buckets"]:
        assert actual["recency_sec"] is not None
        assert 0.0 <= float(actual["recency_sec"]) < 360.0
        assert actual["feature_freshness_ms"] is None or int(
            actual["feature_freshness_ms"]
        ) >= 0

    # Empty state is an explicit part of every generated execution, rather than
    # relying on Hypothesis eventually drawing an empty active collection.
    empty_expected = _feature_oracle([], query_time)
    empty_actual = build_sliding_window_features([], query_time)
    _assert_feature_result(empty_actual, empty_expected)
    assert empty_actual["recency_sec"] is None
    assert empty_actual["last_event_ts"] is None
    assert empty_actual["feature_freshness_ms"] is None
    assert to_model_input(empty_actual) == _model_vector_oracle(empty_expected)


@dataclass
class _CountingClock:
    current: float
    calls: int = 0

    def time(self) -> float:
        self.calls += 1
        return self.current


@st.composite
def _event_time_cases(draw: st.DrawFn) -> dict[str, object]:
    current_minute = draw(st.integers(min_value=10, max_value=10_000_000))
    current_second = draw(st.integers(min_value=2, max_value=59))
    processing_time = current_minute * 60 + current_second
    lower_minute = current_minute - 5

    older_second = draw(st.integers(min_value=0, max_value=current_second - 1))
    newer_second = draw(
        st.integers(min_value=older_second + 1, max_value=current_second)
    )
    late_second = draw(st.integers(min_value=0, max_value=current_second - 1))
    hidden_second = draw(st.integers(min_value=0, max_value=59))
    future_second = draw(st.integers(min_value=0, max_value=59))
    event_types = draw(
        st.tuples(
            *(st.sampled_from(_EVENT_TYPES) for _ in range(5))
        )
    )
    sequence_start = draw(st.integers(min_value=1, max_value=10**30))

    return {
        "processing_time": processing_time,
        "sequence_start": sequence_start,
        "late_visible": {
            "user_id": "late-visible",
            "event_type": event_types[0],
            "timestamp": lower_minute * 60 + late_second,
        },
        "old_hidden": {
            "user_id": "old-hidden",
            "event_type": event_types[1],
            "timestamp": (lower_minute - 1) * 60 + hidden_second,
        },
        # The unique newer event arrives before the older event.
        "out_of_order_newer": {
            "user_id": "out-of-order",
            "event_type": event_types[2],
            "timestamp": current_minute * 60 + newer_second,
        },
        "out_of_order_older": {
            "user_id": "out-of-order",
            "event_type": event_types[3],
            "timestamp": current_minute * 60 + older_second,
        },
        "allowed_future": {
            "user_id": "allowed-future",
            "event_type": event_types[4],
            "timestamp": (current_minute + 1) * 60 + future_second,
        },
    }


def _visible_minutes(
    table: StrictDynamoTable, user_id: str, query_time: int
) -> list[int]:
    return [
        int(item["window_min"])
        for item in query_buckets(table, user_id, query_time)
    ]


@pytest.mark.property
@given(case=_event_time_cases())
def test_property_19_event_time_writes_and_visibility_follow_minute_boundaries(
    case: dict[str, object],
) -> None:
    """Feature: pipeline-hardening, Property 19: Event-time writes and visibility follow minute boundaries.

    **Validates: Requirements 10.2, 10.3, 10.4, 10.9, 10.12, 15.16, 15.17, 15.18, 15.19, 15.21**
    """

    processing_time = int(case["processing_time"])
    sequence_start = int(case["sequence_start"])
    event_names = (
        "late_visible",
        "old_hidden",
        "out_of_order_newer",
        "out_of_order_older",
        "allowed_future",
    )
    events = [dict(case[name]) for name in event_names]
    records = [
        build_kinesis_record(
            sequence_start + index,
            event,
            partition_key=str(event["user_id"]),
        )
        for index, event in enumerate(events)
    ]
    table = StrictDynamoTable()
    queue = StrictSQSQueue()
    clock = _CountingClock(float(processing_time))

    response = lf.process_batch(
        build_kinesis_event(records),
        table=table,
        sqs=queue,
        dlq_url=_DLQ_URL,
        clock=clock,
    )

    assert response == {"batchItemFailures": []}
    assert queue.snapshot() == []
    assert clock.calls == 1

    snapshot = table.snapshot()
    expected_keys = {
        (str(event["user_id"]), int(event["timestamp"]) // 60)
        for event in events
    }
    assert set(snapshot) == expected_keys
    assert sum(int(item["total_events"]) for item in snapshot.values()) == len(events)
    for (user_id, window_min), item in snapshot.items():
        assert item["user_id"] == user_id
        assert int(item["window_min"]) == window_min
        assert int(item["expires_at"]) == bucket_expires_at(window_min)
        assert int(item["expires_at"]) == window_min * 60 + 3_600

    newer = dict(case["out_of_order_newer"])
    older = dict(case["out_of_order_older"])
    out_of_order_key = ("out-of-order", int(newer["timestamp"]) // 60)
    out_of_order_bucket = snapshot[out_of_order_key]
    assert int(older["timestamp"]) < int(newer["timestamp"])
    assert int(out_of_order_bucket["total_events"]) == 2
    assert int(out_of_order_bucket["last_event_ts"]) == int(newer["timestamp"])
    assert out_of_order_bucket["last_event_type"] == newer["event_type"]

    lower_minute = (processing_time - 300) // 60
    upper_minute = processing_time // 60
    late_visible = dict(case["late_visible"])
    old_hidden = dict(case["old_hidden"])
    allowed_future = dict(case["allowed_future"])
    future_minute = int(allowed_future["timestamp"]) // 60

    assert int(late_visible["timestamp"]) < processing_time - 300
    assert int(late_visible["timestamp"]) // 60 == lower_minute
    assert _visible_minutes(table, "late-visible", processing_time) == [lower_minute]

    assert int(old_hidden["timestamp"]) // 60 < lower_minute
    assert _visible_minutes(table, "old-hidden", processing_time) == []

    assert int(allowed_future["timestamp"]) <= processing_time + 300
    assert future_minute > upper_minute
    assert _visible_minutes(table, "allowed-future", processing_time) == []
    assert _visible_minutes(
        table, "allowed-future", int(allowed_future["timestamp"])
    ) == [future_minute]
