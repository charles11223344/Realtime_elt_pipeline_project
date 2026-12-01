"""Focused tests for deterministic, bounded local demo state."""

from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
import json
import math
import random
from typing import Any

import pytest

from api.local_backend import LocalKinesisPipeline, SEED_USER_ID
from lambda_fn import lambda_function as lf

BASE_TIME = 1_700_000_040


def _event_bytes(
    user_id: str,
    *,
    event_type: str = "view",
    timestamp: int = BASE_TIME,
) -> bytes:
    return json.dumps(
        {"user_id": user_id, "event_type": event_type, "timestamp": timestamp}
    ).encode("utf-8")


def _put_event(
    pipeline: LocalKinesisPipeline,
    user_id: str,
    *,
    event_type: str = "view",
    timestamp: int = BASE_TIME,
) -> dict[str, Any]:
    return pipeline.put_record(
        StreamName=pipeline.stream_name,
        Data=_event_bytes(user_id, event_type=event_type, timestamp=timestamp),
        PartitionKey=user_id,
    )


def _put_poison(pipeline: LocalKinesisPipeline, user_id: str = "poison-user") -> None:
    pipeline.put_record(
        StreamName=pipeline.stream_name,
        Data=b'{"broken":',
        PartitionKey=user_id,
    )


def _item_for(pipeline: LocalKinesisPipeline, user_id: str) -> dict[str, Any]:
    matches = [
        item
        for (item_user_id, _), item in pipeline.table.snapshot().items()
        if item_user_id == user_id
    ]
    assert len(matches) == 1
    return matches[0]


def test_concurrent_pipelines_are_isolated_without_lambda_global_swaps(
    fake_clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    global_table = object()
    global_sqs = object()
    monkeypatch.setattr(lf, "table", global_table)
    monkeypatch.setattr(lf, "sqs", global_sqs)
    monkeypatch.setattr(lf, "DLQ_URL", "sentinel://global")
    first = LocalKinesisPipeline(stream_name="first", clock=fake_clock)
    second = LocalKinesisPipeline(stream_name="second", clock=fake_clock)

    def send(pipeline: LocalKinesisPipeline, user_id: str) -> None:
        for _ in range(12):
            _put_event(pipeline, user_id)

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(send, first, "first-user"),
            executor.submit(send, second, "second-user"),
        ]
        for future in futures:
            future.result()

    assert int(_item_for(first, "first-user")["total_events"]) == 12
    assert int(_item_for(second, "second-user")["total_events"]) == 12
    assert all(key[0] == "first-user" for key in first.table.snapshot())
    assert all(key[0] == "second-user" for key in second.table.snapshot())
    assert first.metrics["records_ingested"] == 12
    assert second.metrics["records_ingested"] == 12
    assert lf.table is global_table
    assert lf.sqs is global_sqs
    assert lf.DLQ_URL == "sentinel://global"


def test_process_batch_receives_only_pipeline_owned_dependencies(fake_clock) -> None:
    calls: list[dict[str, Any]] = []

    def recording_processor(event: dict[str, Any], **dependencies: Any) -> dict[str, Any]:
        calls.append({"event": event, **dependencies})
        return lf.process_batch(event, **dependencies)

    pipeline = LocalKinesisPipeline(
        clock=fake_clock,
        process_batch_fn=recording_processor,
    )
    _put_event(pipeline, "owned-user")

    assert len(calls) == 1
    assert calls[0]["table"] is pipeline.table
    assert calls[0]["sqs"] is pipeline.dlq
    assert calls[0]["dlq_url"] == pipeline.dlq_url
    assert calls[0]["clock"] is pipeline.clock


def test_readiness_check_is_non_mutating(fake_clock) -> None:
    pipeline = LocalKinesisPipeline(clock=fake_clock)
    _put_event(pipeline, "ready-user")
    _put_poison(pipeline)
    before = pipeline.state_snapshot()

    assert pipeline.check_ready() is True

    assert pipeline.state_snapshot() == before


def test_observed_expired_buckets_are_physically_removed(fake_clock) -> None:
    pipeline = LocalKinesisPipeline(clock=fake_clock, bucket_limit=2)
    _put_event(pipeline, "expires")
    item = _item_for(pipeline, "expires")
    expires_at = int(item["expires_at"])

    fake_clock.set(expires_at)

    assert pipeline.table.bucket_count() == 0
    assert pipeline.table.snapshot() == {}
    assert pipeline.table._items == {}
    assert pipeline.table.stats["expired_buckets_purged"] == 1


def test_bucket_capacity_uses_expiry_then_key_tie_breaking(fake_clock) -> None:
    pipeline = LocalKinesisPipeline(clock=fake_clock, bucket_limit=2)
    _put_event(pipeline, "alpha")
    _put_event(pipeline, "zulu")

    _put_event(pipeline, "middle")

    assert set(pipeline.table.snapshot()) == {
        ("middle", BASE_TIME // 60),
        ("zulu", BASE_TIME // 60),
    }
    assert pipeline.table.stats["capacity_evictions"] == 1


def test_archive_and_dlq_evict_oldest_insertions(fake_clock) -> None:
    pipeline = LocalKinesisPipeline(
        clock=fake_clock,
        archive_limit=2,
        dlq_limit=2,
    )
    for user_id in ("one", "two", "three"):
        _put_event(pipeline, user_id)

    assert [record["seq"] for record in pipeline.archive_snapshot()] == ["3", "2"]

    for _ in range(3):
        _put_poison(pipeline)

    messages = pipeline.dlq.recent_messages(limit=10)
    assert pipeline.dlq.total_received == 3
    assert [message["sequence_number"] for message in messages] == ["6", "5"]
    assert [record["seq"] for record in pipeline.archive_snapshot()] == ["6", "5"]


def test_all_snapshots_are_defensive(fake_clock) -> None:
    pipeline = LocalKinesisPipeline(clock=fake_clock, archive_limit=5, dlq_limit=5)
    _put_event(pipeline, "snapshot-user")
    _put_poison(pipeline)

    table_snapshot = pipeline.table.snapshot()
    table_snapshot[next(iter(table_snapshot))]["total_events"] = 999
    archive_snapshot = pipeline.archive_snapshot()
    archive_snapshot[0]["partition_key"] = "changed"
    dlq_snapshot = pipeline.dlq.recent_messages()
    dlq_snapshot[0]["reason"] = "changed"
    public_snapshot = pipeline.snapshot()
    public_snapshot["pipeline"]["records_ingested"] = 999
    public_snapshot["dlq"]["recent_messages"][0]["reason"] = "changed"

    assert int(_item_for(pipeline, "snapshot-user")["total_events"]) == 1
    assert pipeline.archive_snapshot()[0]["partition_key"] == "poison-user"
    assert pipeline.dlq.recent_messages()[0]["reason"] == "invalid_json"
    assert pipeline.snapshot()["pipeline"]["records_ingested"] == 2
    assert pipeline.snapshot()["dlq"]["recent_messages"][0]["reason"] == "invalid_json"


@pytest.mark.parametrize(
    ("setting_name", "constructor_argument"),
    [
        ("LOCAL_BUCKET_LIMIT", "bucket_limit"),
        ("LOCAL_ARCHIVE_LIMIT", "archive_limit"),
        ("LOCAL_DLQ_LIMIT", "dlq_limit"),
        ("DEMO_RATE_LIMIT_REQUESTS", "rate_limit_requests"),
        ("DEMO_RATE_LIMIT_WINDOW_SECONDS", "rate_limit_window_seconds"),
    ],
)
def test_non_positive_configuration_is_rejected_with_sanitized_error(
    fake_clock,
    setting_name: str,
    constructor_argument: str,
) -> None:
    with pytest.raises(ValueError, match=rf"^{setting_name} must be a positive integer$"):
        LocalKinesisPipeline(clock=fake_clock, **{constructor_argument: "0"})


@pytest.mark.parametrize("invalid_value", [True, -1, "-1", " 1", "1.5", "secret-value"])
def test_non_integer_capacity_syntax_is_rejected(fake_clock, invalid_value: object) -> None:
    with pytest.raises(
        ValueError, match=r"^LOCAL_BUCKET_LIMIT must be a positive integer$"
    ) as error:
        LocalKinesisPipeline(clock=fake_clock, bucket_limit=invalid_value)
    assert repr(invalid_value) not in str(error.value)


def test_environment_capacity_values_are_parsed(monkeypatch: pytest.MonkeyPatch, fake_clock) -> None:
    monkeypatch.setenv("LOCAL_BUCKET_LIMIT", "2")
    monkeypatch.setenv("LOCAL_ARCHIVE_LIMIT", "3")
    monkeypatch.setenv("LOCAL_DLQ_LIMIT", "4")
    monkeypatch.setenv("DEMO_RATE_LIMIT_REQUESTS", "5")
    monkeypatch.setenv("DEMO_RATE_LIMIT_WINDOW_SECONDS", "6")

    pipeline = LocalKinesisPipeline(clock=fake_clock)

    assert pipeline.bucket_limit == 2
    assert pipeline.archive_limit == 3
    assert pipeline.dlq_limit == 4
    assert pipeline.rate_limiter.capacity == 5
    assert pipeline.rate_limiter.window_seconds == 6


def test_seed_once_is_exact_and_idempotent(fake_clock) -> None:
    captured_events: list[dict[str, Any]] = []

    def capture_seed(event: dict[str, Any], **dependencies: Any) -> dict[str, Any]:
        for record in event["Records"]:
            payload = base64.b64decode(record["kinesis"]["data"])
            captured_events.append(json.loads(payload))
        return lf.process_batch(event, **dependencies)

    pipeline = LocalKinesisPipeline(
        clock=fake_clock,
        process_batch_fn=capture_seed,
    )

    assert pipeline.seed_once() is True
    first_state = pipeline.state_snapshot()
    assert pipeline.seed_once() is False

    item = _item_for(pipeline, SEED_USER_ID)
    assert int(item["total_events"]) == 8
    assert int(item["view_count"]) == 6
    assert int(item["click_count"]) == 2
    assert int(item["purchase_count"]) == 0
    assert int(item["last_event_ts"]) == int(fake_clock.time())
    assert captured_events == [
        {
            "user_id": SEED_USER_ID,
            "event_type": event_type,
            "timestamp": int(fake_clock.time()),
        }
        for event_type in (("view",) * 6 + ("click",) * 2)
    ]
    assert pipeline.state_seeded_at_epoch == int(fake_clock.time())
    assert pipeline.state_generation == 0
    assert pipeline.state_snapshot() == first_state


def test_reset_clears_arbitrary_state_reseeds_and_resets_rng_and_limiter(fake_clock) -> None:
    pipeline = LocalKinesisPipeline(
        clock=fake_clock,
        seed=123,
        archive_limit=20,
        rate_limit_requests=2,
        rate_limit_window_seconds=5,
    )
    pipeline.seed_once()
    _put_event(pipeline, "other-user", event_type="purchase")
    _put_poison(pipeline)
    pipeline.generate_event_types(7)
    assert pipeline.reserve_mutation("event") is None
    fake_clock.advance(30)

    reset_snapshot = pipeline.reset()

    items = pipeline.table.snapshot()
    assert set(items) == {(SEED_USER_ID, int(fake_clock.time()) // 60)}
    item = _item_for(pipeline, SEED_USER_ID)
    assert (
        int(item["total_events"]),
        int(item["view_count"]),
        int(item["click_count"]),
        int(item["purchase_count"]),
    ) == (8, 6, 2, 0)
    assert pipeline.dlq.total_received == 0
    assert len(pipeline.archive_snapshot()) == 8
    assert pipeline.metrics == {
        "records_ingested": 8,
        "lambda_invocations": 1,
        "partial_batch_failures": 0,
        "replays_deduplicated": 0,
    }
    assert pipeline.state_generation == 1
    assert pipeline.state_seeded_at_epoch == int(fake_clock.time())
    assert reset_snapshot["state_generation"] == 1
    assert pipeline.state_snapshot()["sequence"] == 8
    expected_rng = random.Random(123).choices(
        ["view", "click", "purchase"], weights=[70, 27, 3], k=10
    )
    assert pipeline.generate_event_types(10) == expected_rng
    assert pipeline.reserve_mutation("burst") == 3


def test_each_reset_creates_one_new_seed_generation(fake_clock) -> None:
    pipeline = LocalKinesisPipeline(clock=fake_clock, archive_limit=20)
    assert pipeline.seed_once() is True
    assert pipeline.seed_once() is False

    fake_clock.advance(60)
    pipeline.reset()
    first_reset_time = int(fake_clock.time())
    assert pipeline.seed_once() is False
    assert pipeline.state_generation == 1
    assert len(pipeline.archive_snapshot()) == 8

    fake_clock.advance(60)
    pipeline.reset()

    assert pipeline.state_generation == 2
    assert pipeline.state_seeded_at_epoch == int(fake_clock.time())
    assert pipeline.state_seeded_at_epoch != first_reset_time
    assert pipeline.seed_once() is False
    assert len(pipeline.table.snapshot()) == 1
    assert len(pipeline.archive_snapshot()) == 8
    assert pipeline.state_snapshot()["sequence"] == 8


def test_token_bucket_refill_and_integer_retry_trace(fake_clock) -> None:
    pipeline = LocalKinesisPipeline(
        clock=fake_clock,
        rate_limit_requests=2,
        rate_limit_window_seconds=4,
    )

    assert pipeline.reserve_mutation("event") is None
    assert pipeline.reserve_mutation("burst") is None
    assert pipeline.reserve_mutation("poison") == 2
    fake_clock.advance(1)
    assert pipeline.reserve_mutation("replay") == 1
    fake_clock.advance(1)
    assert pipeline.reserve_mutation("reset") is None
    assert pipeline.reserve_mutation("event") == 2
    fake_clock.advance(4)
    assert pipeline.reserve_mutation("event") is None
    assert pipeline.reserve_mutation("event") is None


def test_token_bucket_retry_ceiling_uses_exact_refill_math(fake_clock) -> None:
    pipeline = LocalKinesisPipeline(
        clock=fake_clock,
        rate_limit_requests=1,
        rate_limit_window_seconds=24,
    )

    assert pipeline.reserve_mutation("event") is None
    fake_clock.advance(1)
    before = pipeline.state_snapshot()

    assert pipeline.reserve_mutation("burst") == 23
    assert pipeline.state_snapshot() == before


def test_denied_reservation_leaves_all_local_state_unchanged(fake_clock) -> None:
    pipeline = LocalKinesisPipeline(
        clock=fake_clock,
        rate_limit_requests=1,
        rate_limit_window_seconds=10,
    )
    _put_event(pipeline, "unchanged-user")
    assert pipeline.reserve_mutation("event") is None
    fake_clock.advance(1)
    before = pipeline.state_snapshot()

    assert pipeline.reserve_mutation("reset") == 9

    assert pipeline.state_snapshot() == before


def test_every_mutation_route_uses_one_shared_budget(fake_clock) -> None:
    pipeline = LocalKinesisPipeline(
        clock=fake_clock,
        rate_limit_requests=4,
        rate_limit_window_seconds=60,
    )

    for route in ("event", "burst", "poison", "replay"):
        assert pipeline.reserve_mutation(route) is None

    assert pipeline.reserve_mutation("reset") == math.ceil(60 / 4)


def test_time_driven_backend_operations_use_clock_without_sleeping(fake_clock) -> None:
    pipeline = LocalKinesisPipeline(
        clock=fake_clock,
        bucket_limit=1,
        rate_limit_requests=1,
        rate_limit_window_seconds=2,
    )
    pipeline.seed_once()
    pipeline.reserve_mutation("event")
    pipeline.reserve_mutation("event")
    fake_clock.advance(2)
    pipeline.reserve_mutation("event")
    pipeline.reset()

    assert pipeline.state_seeded_at_epoch == int(fake_clock.time())
