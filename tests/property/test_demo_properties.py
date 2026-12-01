"""Hypothesis properties for bounded, deterministic local demo state."""

from __future__ import annotations

from dataclasses import dataclass
from fractions import Fraction
import json
import math
import random
from typing import Any

import pytest
from fastapi.testclient import TestClient
from hypothesis import example, given, strategies as st

from api import app as api_module
from api.local_backend import (
    LocalKinesisPipeline,
    SEED_EVENT_TYPES,
    SEED_USER_ID,
)
from shared.model import LogisticModel

_BASE_TIME = 1_700_000_040
_MUTATION_ROUTES = ("event", "burst", "poison", "replay", "reset")
_MODEL = LogisticModel.from_json(api_module.DEFAULT_MODEL_PATH.read_bytes())
_CLIENT = TestClient(api_module.app)


@dataclass
class _MutableClock:
    current: float = float(_BASE_TIME)

    def time(self) -> float:
        return self.current

    def advance(self, seconds: int) -> None:
        if seconds < 0:
            raise ValueError("clock advances must be non-negative")
        self.current += seconds


def _event_bytes(user_id: str, event_type: str, timestamp: int) -> bytes:
    return json.dumps(
        {
            "user_id": user_id,
            "event_type": event_type,
            "timestamp": timestamp,
        },
        separators=(",", ":"),
    ).encode("utf-8")


def _put_event(
    pipeline: LocalKinesisPipeline,
    user_id: str,
    event_type: str,
    timestamp: int,
) -> None:
    pipeline.put_record(
        StreamName=pipeline.stream_name,
        Data=_event_bytes(user_id, event_type, timestamp),
        PartitionKey=user_id,
    )


def _put_poison(pipeline: LocalKinesisPipeline, user_id: str) -> None:
    pipeline.put_record(
        StreamName=pipeline.stream_name,
        Data=b'{"broken":',
        PartitionKey=user_id,
    )


def _local_services(pipeline: LocalKinesisPipeline) -> api_module.AppServices:
    return api_module.AppServices(
        mode="local",
        model=_MODEL,
        table=pipeline.table,
        pipeline=pipeline,
        kinesis=pipeline,
        stream_name=pipeline.stream_name,
        clock=pipeline.clock,
        public_demo=True,
    )


def _apply_valid_mutation(
    pipeline: LocalKinesisPipeline,
    *,
    kind: str,
    event_type: str,
    count: int,
    index: int,
) -> None:
    """Apply one valid route-shaped mutation after reserving its shared token."""

    assert pipeline.reserve_mutation(kind) is None
    user_id = f"trace-user-{index}"
    timestamp = int(pipeline.clock.time())
    if kind == "event":
        _put_event(pipeline, user_id, event_type, timestamp)
    elif kind == "burst":
        event_types = pipeline.generate_event_types(count)
        pipeline.put_records(
            StreamName=pipeline.stream_name,
            Records=[
                {
                    "Data": _event_bytes(user_id, generated_type, timestamp),
                    "PartitionKey": user_id,
                }
                for generated_type in event_types
            ],
        )
    elif kind == "poison":
        _put_poison(pipeline, user_id)
    elif kind == "replay":
        pipeline.run_replay_demo(user_id)
    else:  # pragma: no cover - constrained by the strategy
        raise AssertionError(f"unsupported mutation kind: {kind}")


_TRACE_STEP = st.tuples(
    st.sampled_from(("event", "burst", "poison", "replay")),
    st.sampled_from(("view", "click", "purchase")),
    st.integers(min_value=1, max_value=5),
    st.integers(min_value=0, max_value=120),
)


@pytest.mark.property
@given(
    trace=st.lists(_TRACE_STEP, max_size=8),
    reset_delay=st.integers(min_value=0, max_value=600),
    seed=st.integers(min_value=-10_000, max_value=10_000),
)
@example(
    trace=[
        ("event", "purchase", 1, 0),
        ("burst", "view", 5, 1),
        ("poison", "click", 1, 2),
        ("replay", "view", 1, 3),
    ],
    reset_delay=60,
    seed=7,
)
def test_property_25_demo_seeding_and_reset_establish_exactly_one_seed_state(
    trace: list[tuple[str, str, int, int]],
    reset_delay: int,
    seed: int,
) -> None:
    """Feature: pipeline-hardening, Property 25: Demo seeding and reset establish exactly one seed state.

    **Validates: Requirements 10.2, 10.9, 10.12, 21.2, 21.3, 21.6**
    """

    clock = _MutableClock()
    pipeline = LocalKinesisPipeline(
        clock=clock,
        bucket_limit=128,
        archive_limit=256,
        dlq_limit=64,
        rate_limit_requests=64,
        rate_limit_window_seconds=60,
        seed=seed,
    )

    assert pipeline.seed_once() is True
    startup_state = pipeline.state_snapshot()
    assert pipeline.seed_once() is False
    assert pipeline.state_snapshot() == startup_state

    for index, (kind, event_type, count, advance) in enumerate(trace):
        clock.advance(advance)
        _apply_valid_mutation(
            pipeline,
            kind=kind,
            event_type=event_type,
            count=count,
            index=index,
        )

    clock.advance(reset_delay)
    reset_time = int(clock.time())
    previous_generation = pipeline.state_generation

    public_reset_state = pipeline.reset()
    state = pipeline.state_snapshot()

    assert pipeline.seed_once() is False
    assert pipeline.state_snapshot() == state
    assert state["state_generation"] == previous_generation + 1
    assert public_reset_state["state_generation"] == previous_generation + 1
    assert state["state_seeded_at_epoch"] == reset_time
    assert state["seed_applied"] is True

    expected_key = (SEED_USER_ID, reset_time // 60)
    assert set(state["table"]) == {expected_key}
    seed_bucket = state["table"][expected_key]
    assert (
        int(seed_bucket["total_events"]),
        int(seed_bucket["view_count"]),
        int(seed_bucket["click_count"]),
        int(seed_bucket["purchase_count"]),
        int(seed_bucket["last_event_ts"]),
        seed_bucket["last_event_type"],
    ) == (8, 6, 2, 0, reset_time, "click")

    assert state["sequence"] == len(SEED_EVENT_TYPES)
    assert state["archive_insertion_sequence"] == len(SEED_EVENT_TYPES)
    assert [entry["seq"] for entry in state["archive"]] == [
        str(value) for value in range(len(SEED_EVENT_TYPES), 0, -1)
    ]
    assert all(
        entry["partition_key"] == SEED_USER_ID for entry in state["archive"]
    )
    assert state["dlq"] == {"total_received": 0, "messages": []}
    assert state["throttle_users"] == []
    assert state["metrics"] == {
        "records_ingested": 8,
        "lambda_invocations": 1,
        "partial_batch_failures": 0,
        "replays_deduplicated": 0,
    }
    assert state["table_stats"] == {
        "writes": 1,
        "conflict_retries": 0,
        "throttled_writes": 0,
        "queries": 0,
        "expired_buckets_purged": 0,
        "capacity_evictions": 0,
    }
    assert state["rng_state"] == random.Random(seed).getstate()
    assert state["rate_limiter"]["tokens"] == 0.0
    assert state["rate_limiter"]["last_refill_time"] == clock.time()


def _write_local_bucket(
    pipeline: LocalKinesisPipeline,
    *,
    user_id: str,
    window_min: int,
    expires_at: int,
    sequence: int,
) -> None:
    pipeline.table.update_item(
        Key={"user_id": user_id, "window_min": window_min},
        UpdateExpression=(
            "SET updated_at_ms = :updated, expires_at = :expires, "
            "max_seq = :max_seq ADD total_events :total, "
            "view_count :views, click_count :clicks, "
            "purchase_count :purchases"
        ),
        ExpressionAttributeValues={
            ":updated": int(pipeline.clock.time() * 1_000),
            ":expires": expires_at,
            ":max_seq": str(sequence),
            ":total": 1,
            ":views": 1,
            ":clicks": 0,
            ":purchases": 0,
        },
    )


_COLLECTION_OPERATION = st.tuples(
    st.sampled_from(("bucket", "archive", "dlq")),
    st.integers(min_value=0, max_value=5),
    st.integers(min_value=0, max_value=3),
    st.integers(min_value=-2, max_value=8),
    st.integers(min_value=0, max_value=4),
)


@pytest.mark.property
@given(
    operations=st.lists(_COLLECTION_OPERATION, min_size=1, max_size=24),
    bucket_limit=st.integers(min_value=1, max_value=5),
    archive_limit=st.integers(min_value=1, max_value=5),
    dlq_limit=st.integers(min_value=1, max_value=5),
)
@example(
    operations=[
        ("bucket", 5, 0, 5, 0),
        ("bucket", 0, 0, 5, 0),
        ("bucket", 3, 0, 5, 0),
        ("archive", 0, 0, 0, 0),
        ("archive", 1, 0, 0, 0),
        ("archive", 2, 0, 0, 0),
        ("dlq", 0, 0, 0, 0),
        ("dlq", 1, 0, 0, 0),
        ("dlq", 2, 0, 0, 5),
    ],
    bucket_limit=2,
    archive_limit=2,
    dlq_limit=2,
)
def test_property_26_local_collections_remain_bounded_with_deterministic_eviction(
    operations: list[tuple[str, int, int, int, int]],
    bucket_limit: int,
    archive_limit: int,
    dlq_limit: int,
) -> None:
    """Feature: pipeline-hardening, Property 26: Local collections remain bounded with deterministic eviction.

    **Validates: Requirements 10.2, 10.9, 10.12, 21.9, 21.10, 21.11**
    """

    def no_op_processor(
        _event: dict[str, Any], **_dependencies: Any
    ) -> dict[str, list[dict[str, str]]]:
        return {"batchItemFailures": []}

    clock = _MutableClock()
    pipeline = LocalKinesisPipeline(
        clock=clock,
        bucket_limit=bucket_limit,
        archive_limit=archive_limit,
        dlq_limit=dlq_limit,
        process_batch_fn=no_op_processor,
    )
    expected_buckets: dict[tuple[str, int], int] = {}
    expected_archive: list[tuple[str, str]] = []
    expected_dlq: list[int] = []
    archive_sequence = 0

    for operation_index, (
        kind,
        user_slot,
        window_slot,
        expiry_delta,
        advance,
    ) in enumerate(operations, start=1):
        clock.advance(advance)
        now = clock.time()
        expected_buckets = {
            key: expiry
            for key, expiry in expected_buckets.items()
            if expiry > now
        }

        if kind == "bucket":
            key = (f"u{user_slot}", 100 + window_slot)
            expires_at = int(now) + expiry_delta
            existed = key in expected_buckets
            _write_local_bucket(
                pipeline,
                user_id=key[0],
                window_min=key[1],
                expires_at=expires_at,
                sequence=operation_index,
            )
            if expires_at <= now:
                expected_buckets.pop(key, None)
            else:
                if not existed and len(expected_buckets) >= bucket_limit:
                    victim = min(
                        expected_buckets,
                        key=lambda candidate: (
                            expected_buckets[candidate],
                            candidate[0],
                            candidate[1],
                        ),
                    )
                    del expected_buckets[victim]
                expected_buckets[key] = expires_at
        elif kind == "archive":
            archive_sequence += 1
            marker = f"archive-{operation_index}"
            pipeline.put_record(
                StreamName=pipeline.stream_name,
                Data=marker.encode("utf-8"),
                PartitionKey=marker,
            )
            expected_archive.insert(0, (str(archive_sequence), marker))
            del expected_archive[archive_limit:]
        else:
            pipeline.dlq.send_message(
                QueueUrl=pipeline.dlq_url,
                MessageBody=json.dumps(
                    {"operation": operation_index}, separators=(",", ":")
                ),
            )
            expected_dlq.insert(0, operation_index)
            del expected_dlq[dlq_limit:]

        actual_buckets = pipeline.table.snapshot()
        assert {
            key: int(item["expires_at"]) for key, item in actual_buckets.items()
        } == expected_buckets
        assert [
            (entry["seq"], entry["partition_key"])
            for entry in pipeline.archive_snapshot()
        ] == expected_archive
        assert [
            message["operation"]
            for message in pipeline.dlq.recent_messages(limit=dlq_limit)
        ] == expected_dlq
        assert len(actual_buckets) <= bucket_limit
        assert len(pipeline.archive_snapshot()) <= archive_limit
        assert len(pipeline.dlq.recent_messages(limit=dlq_limit)) <= dlq_limit


@dataclass
class _TokenBucketOracle:
    capacity: int
    window_seconds: int
    tokens: Fraction
    last_refill_time: Fraction

    @classmethod
    def create(
        cls, capacity: int, window_seconds: int, now: int
    ) -> "_TokenBucketOracle":
        return cls(
            capacity=capacity,
            window_seconds=window_seconds,
            tokens=Fraction(capacity),
            last_refill_time=Fraction(now),
        )

    def reserve(self, now: int) -> int | None:
        effective_now = max(Fraction(now), self.last_refill_time)
        elapsed = effective_now - self.last_refill_time
        refill_rate = Fraction(self.capacity, self.window_seconds)
        refilled = min(
            Fraction(self.capacity), self.tokens + elapsed * refill_rate
        )
        if refilled >= 1:
            self.tokens = refilled - 1
            self.last_refill_time = effective_now
            return None
        return max(1, math.ceil((1 - refilled) / refill_rate))

    def reset_empty(self, now: int) -> None:
        self.tokens = Fraction(0)
        self.last_refill_time = Fraction(now)


def _route_path(route: str, operation_index: int, burst_count: int) -> str:
    user_id = f"route-user-{operation_index}"
    if route == "event":
        return f"/demo/event/{user_id}?event_type=view"
    if route == "burst":
        return f"/demo/burst/{user_id}?count={burst_count}"
    if route == "poison":
        return f"/demo/poison/{user_id}"
    if route == "replay":
        return f"/demo/replay-test/{user_id}"
    if route == "reset":
        return "/demo/reset"
    raise AssertionError(f"unsupported route: {route}")


_RATE_OPERATION = st.tuples(
    st.sampled_from(_MUTATION_ROUTES),
    st.integers(min_value=1, max_value=api_module.DEMO_BURST_LIMIT),
    st.integers(min_value=0, max_value=30),
)


@pytest.mark.property
@given(
    operations=st.lists(_RATE_OPERATION, min_size=1, max_size=8),
    capacity=st.integers(min_value=1, max_value=6),
    window_seconds=st.integers(min_value=1, max_value=30),
)
@example(
    operations=[
        ("event", 1, 0),
        ("burst", api_module.DEMO_BURST_LIMIT, 0),
        ("poison", 1, 0),
        ("replay", 1, 0),
        ("reset", 1, 0),
    ],
    capacity=4,
    window_seconds=60,
)
def test_property_27_shared_token_bucket_blocks_before_mutation(
    operations: list[tuple[str, int, int]],
    capacity: int,
    window_seconds: int,
) -> None:
    """Feature: pipeline-hardening, Property 27: The shared token bucket blocks before mutation.

    **Validates: Requirements 10.2, 10.9, 10.12, 21.13, 21.14**
    """

    clock = _MutableClock()
    pipeline = LocalKinesisPipeline(
        clock=clock,
        bucket_limit=256,
        archive_limit=1_024,
        dlq_limit=256,
        rate_limit_requests=capacity,
        rate_limit_window_seconds=window_seconds,
    )
    api_module.app.state.services = _local_services(pipeline)
    oracle = _TokenBucketOracle.create(capacity, window_seconds, int(clock.time()))

    for operation_index, (route, burst_count, advance) in enumerate(operations):
        clock.advance(advance)
        now = int(clock.time())
        before = pipeline.state_snapshot()
        expected_retry = oracle.reserve(now)

        response = _CLIENT.post(_route_path(route, operation_index, burst_count))

        if expected_retry is None:
            assert response.status_code == 200
            if route == "reset":
                oracle.reset_empty(now)
            assert pipeline.state_snapshot() != before
        else:
            assert response.status_code == 429
            assert response.headers["retry-after"] == str(expected_retry)
            assert pipeline.state_snapshot() == before

        limiter = pipeline.rate_limiter.snapshot()
        assert limiter["tokens"] == pytest.approx(float(oracle.tokens), abs=1e-12)
        assert limiter["last_refill_time"] == pytest.approx(
            float(oracle.last_refill_time), abs=1e-12
        )


_INVALID_BURST_COUNT = st.one_of(
    st.integers(min_value=-10_000, max_value=0),
    st.integers(
        min_value=api_module.DEMO_BURST_LIMIT + 1,
        max_value=api_module.DEMO_BURST_LIMIT + 10_000,
    ),
)
_INVALID_POSITIVE_INTEGER = st.one_of(
    st.integers(min_value=-10_000, max_value=0),
    st.sampled_from(
        (
            True,
            False,
            "",
            "-1",
            "+1",
            " 1",
            "1 ",
            "1.0",
            "secret-value",
            "١",
        )
    ),
    st.floats(allow_nan=True, allow_infinity=True, width=64),
)
_SETTING_ARGUMENTS = {
    "LOCAL_BUCKET_LIMIT": "bucket_limit",
    "LOCAL_ARCHIVE_LIMIT": "archive_limit",
    "LOCAL_DLQ_LIMIT": "dlq_limit",
    "DEMO_RATE_LIMIT_REQUESTS": "rate_limit_requests",
    "DEMO_RATE_LIMIT_WINDOW_SECONDS": "rate_limit_window_seconds",
}


@pytest.mark.property
@given(
    burst_count=_INVALID_BURST_COUNT,
    setting_name=st.sampled_from(tuple(_SETTING_ARGUMENTS)),
    invalid_setting=_INVALID_POSITIVE_INTEGER,
)
def test_property_28_invalid_demo_bounds_fail_without_state_mutation(
    burst_count: int,
    setting_name: str,
    invalid_setting: object,
) -> None:
    """Feature: pipeline-hardening, Property 28: Invalid demo bounds fail without state mutation.

    **Validates: Requirements 10.2, 10.9, 21.12, 21.17**
    """

    clock = _MutableClock()
    pipeline = LocalKinesisPipeline(clock=clock)
    api_module.app.state.services = _local_services(pipeline)
    before = pipeline.state_snapshot()

    response = _CLIENT.post(f"/demo/burst/valid-user?count={burst_count}")

    assert response.status_code == 422
    assert pipeline.state_snapshot() == before

    constructor_argument = _SETTING_ARGUMENTS[setting_name]
    with pytest.raises(
        ValueError,
        match=rf"^{setting_name} must be a positive integer$",
    ):
        LocalKinesisPipeline(
            clock=_MutableClock(),
            **{constructor_argument: invalid_setting},
        )
    assert pipeline.state_snapshot() == before
