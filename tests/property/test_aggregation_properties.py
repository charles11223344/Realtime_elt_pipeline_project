"""Hypothesis properties for ordered minute-bucket aggregation."""

from __future__ import annotations

from collections import Counter, defaultdict
import string
from typing import Any

import pytest
from hypothesis import example, given, strategies as st

from shared.features import aggregate_batch_by_bucket

_EVENT_TYPES = ("view", "click", "purchase")
_USER_IDS = st.one_of(
    st.sampled_from(("u0", "u1", "u2")),
    st.text(
        alphabet=string.ascii_letters + string.digits + "_-:.",
        min_size=1,
        max_size=12,
    ),
)
_EVENTS = st.fixed_dictionaries(
    {
        "user_id": _USER_IDS,
        "event_type": st.sampled_from(_EVENT_TYPES),
        # A compact range creates many minute collisions and timestamp ties.
        "timestamp": st.integers(min_value=1, max_value=12 * 60 - 1),
    }
)


@st.composite
def _record_lists(
    draw: st.DrawFn,
    *,
    min_size: int = 0,
    max_size: int = 36,
) -> list[tuple[str, dict[str, Any]]]:
    events = draw(st.lists(_EVENTS, min_size=min_size, max_size=max_size))
    sequence_start = draw(st.integers(min_value=1, max_value=10**30))
    return [
        (str(sequence_start + index), event)
        for index, event in enumerate(events)
    ]


def _group_records(
    records: list[tuple[str, dict[str, Any]]],
) -> dict[tuple[str, int], list[tuple[str, dict[str, Any]]]]:
    groups: dict[tuple[str, int], list[tuple[str, dict[str, Any]]]] = defaultdict(list)
    for sequence_number, event in records:
        groups[(event["user_id"], event["timestamp"] // 60)].append(
            (sequence_number, event)
        )
    return dict(groups)


def _aggregation_oracle(
    records: list[tuple[str, dict[str, Any]]],
) -> dict[tuple[str, int], dict[str, object]]:
    """Compute the specified result without calling aggregation helpers."""

    expected: dict[tuple[str, int], dict[str, object]] = {}
    for key, group in _group_records(records).items():
        counts = Counter(event["event_type"] for _sequence, event in group)
        maximum_timestamp = max(event["timestamp"] for _sequence, event in group)
        last_tied_event = next(
            event
            for _sequence, event in reversed(group)
            if event["timestamp"] == maximum_timestamp
        )
        expected[key] = {
            "user_id": key[0],
            "window_min": key[1],
            "total_events": len(group),
            "view_count": counts["view"],
            "click_count": counts["click"],
            "purchase_count": counts["purchase"],
            "last_event_type": last_tied_event["event_type"],
            "last_event_ts": maximum_timestamp,
            "sequence_numbers": [sequence for sequence, _event in group],
        }
    return expected


_ORDERED_ORACLE_EXAMPLE = [
    ("10", {"user_id": "unique", "event_type": "view", "timestamp": 61}),
    ("11", {"user_id": "tie", "event_type": "view", "timestamp": 125}),
    ("12", {"user_id": "unique", "event_type": "purchase", "timestamp": 119}),
    ("13", {"user_id": "tie", "event_type": "purchase", "timestamp": 125}),
    ("14", {"user_id": "tie", "event_type": "click", "timestamp": 121}),
]


@pytest.mark.property
@given(records=_record_lists())
@example(records=_ORDERED_ORACLE_EXAMPLE)
def test_property_8_bucket_aggregation_matches_independent_ordered_oracle(
    records: list[tuple[str, dict[str, Any]]],
) -> None:
    """Feature: pipeline-hardening, Property 8: Bucket aggregation matches an independent ordered oracle.

    **Validates: Requirements 10.2, 10.9, 12.1, 12.2, 12.3, 12.4, 12.6, 12.7**
    """

    actual = aggregate_batch_by_bucket(records)
    expected = _aggregation_oracle(records)

    assert actual == expected
    assert sum(bucket["total_events"] for bucket in actual.values()) == len(records)

    for key, group in _group_records(records).items():
        bucket = actual[key]
        assert (
            bucket["view_count"]
            + bucket["click_count"]
            + bucket["purchase_count"]
            == bucket["total_events"]
        )
        maximum_timestamp = max(event["timestamp"] for _sequence, event in group)
        maximum_events = [
            event for _sequence, event in group if event["timestamp"] == maximum_timestamp
        ]
        expected_type = maximum_events[-1]["event_type"]
        assert bucket["last_event_ts"] == maximum_timestamp
        assert bucket["last_event_type"] == expected_type
        if len(maximum_events) == 1:
            assert bucket["last_event_type"] == maximum_events[0]["event_type"]


@st.composite
def _records_and_permutation(
    draw: st.DrawFn,
) -> tuple[
    list[tuple[str, dict[str, Any]]],
    list[tuple[str, dict[str, Any]]],
]:
    records = draw(_record_lists(max_size=24))
    order = draw(st.permutations(tuple(range(len(records)))))
    return records, [records[index] for index in order]


@pytest.mark.property
@given(record_orders=_records_and_permutation())
@example(
    record_orders=(
        _ORDERED_ORACLE_EXAMPLE,
        list(reversed(_ORDERED_ORACLE_EXAMPLE)),
    )
)
def test_property_9_bucket_aggregation_preserves_order_independent_fields(
    record_orders: tuple[
        list[tuple[str, dict[str, Any]]],
        list[tuple[str, dict[str, Any]]],
    ],
) -> None:
    """Feature: pipeline-hardening, Property 9: Bucket aggregation preserves order-independent fields.

    **Validates: Requirements 10.2, 10.9, 12.5, 12.6**
    """

    records, permutation = record_orders
    original = aggregate_batch_by_bucket(records)
    reordered = aggregate_batch_by_bucket(permutation)

    assert set(original) == set(reordered)
    groups = _group_records(records)
    for key in original:
        original_bucket = original[key]
        reordered_bucket = reordered[key]
        for field in (
            "total_events",
            "view_count",
            "click_count",
            "purchase_count",
            "last_event_ts",
        ):
            assert original_bucket[field] == reordered_bucket[field]
        assert set(original_bucket["sequence_numbers"]) == set(
            reordered_bucket["sequence_numbers"]
        )

        maximum_timestamp = original_bucket["last_event_ts"]
        maximum_events = [
            event
            for _sequence, event in groups[key]
            if event["timestamp"] == maximum_timestamp
        ]
        if len(maximum_events) == 1:
            unique_type = maximum_events[0]["event_type"]
            assert original_bucket["last_event_type"] == unique_type
            assert reordered_bucket["last_event_type"] == unique_type
