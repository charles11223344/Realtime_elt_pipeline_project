"""Bounded, deterministic in-process dependencies for the local demo."""

from __future__ import annotations

import base64
from collections import deque
from collections.abc import Callable, Mapping
import copy
from decimal import Decimal
from fractions import Fraction
import json
import math
import os
import random
import threading
from typing import Any

from botocore.exceptions import ClientError

from lambda_fn import lambda_function as lf

DEFAULT_LOCAL_BUCKET_LIMIT = 5_000
DEFAULT_LOCAL_ARCHIVE_LIMIT = 1_000
DEFAULT_LOCAL_DLQ_LIMIT = 200
DEFAULT_DEMO_RATE_LIMIT_REQUESTS = 60
DEFAULT_DEMO_RATE_LIMIT_WINDOW_SECONDS = 60
DEFAULT_DEMO_SEED = 7
SEED_USER_ID = "demo-user-1"
SEED_EVENT_TYPES = ("view",) * 6 + ("click",) * 2
LOCAL_DLQ_URL = "local://sqs/poison-pill-dlq"

BatchProcessor = Callable[..., dict[str, list[dict[str, str]]]]


def _client_error(code: str, operation: str = "UpdateItem") -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, operation)


def _to_decimal(value: Any) -> Any:
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return Decimal(value)
    return value


def _positive_integer(value: object, setting_name: str) -> int:
    """Parse an integer setting without accepting booleans or loose syntax."""

    if isinstance(value, bool):
        raise ValueError(f"{setting_name} must be a positive integer")
    if isinstance(value, int):
        parsed = value
    elif isinstance(value, str) and value.isascii() and value.isdecimal():
        parsed = int(value)
    else:
        raise ValueError(f"{setting_name} must be a positive integer")
    if parsed <= 0:
        raise ValueError(f"{setting_name} must be a positive integer")
    return parsed


def _integer(value: object, setting_name: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{setting_name} must be an integer")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        signless = value[1:] if value[:1] in {"+", "-"} else value
        if signless and signless.isascii() and signless.isdecimal():
            return int(value)
    raise ValueError(f"{setting_name} must be an integer")


def _setting(explicit: object | None, name: str, default: int) -> object:
    if explicit is not None:
        return explicit
    return os.environ.get(name, str(default))


def _clock_time(clock: lf.ProcessClock) -> float:
    try:
        now = float(clock.time())
    except (AttributeError, TypeError, ValueError, OverflowError) as exc:
        raise ValueError("process clock must return a finite number") from exc
    if not math.isfinite(now):
        raise ValueError("process clock must return a finite number")
    return now


def _extract_query_bounds(
    expr: Any,
) -> tuple[str | None, int | None, int | None]:
    """Extract supported user and minute bounds from boto3 key conditions."""

    user_id: str | None = None
    min_window: int | None = None
    max_window: int | None = None

    def walk(node: Any) -> None:
        nonlocal user_id, min_window, max_window
        op = getattr(node, "expression_operator", None)
        values = getattr(node, "_values", ())
        if op == "AND":
            for child in values:
                walk(child)
        elif op == "=" and len(values) == 2:
            if getattr(values[0], "name", None) == "user_id":
                user_id = str(values[1])
        elif op == ">=" and len(values) == 2:
            if getattr(values[0], "name", None) == "window_min":
                min_window = int(values[1])
        elif op == "<=" and len(values) == 2:
            if getattr(values[0], "name", None) == "window_min":
                max_window = int(values[1])
        elif op == "BETWEEN" and len(values) == 3:
            if getattr(values[0], "name", None) == "window_min":
                min_window = int(values[1])
                max_window = int(values[2])

    walk(expr)
    return user_id, min_window, max_window


class LocalDynamoTable:
    """Small DynamoDB emulator with physical TTL and deterministic eviction."""

    def __init__(
        self,
        *,
        clock: lf.ProcessClock | None = None,
        lock: threading.RLock | None = None,
        max_buckets: object = DEFAULT_LOCAL_BUCKET_LIMIT,
    ) -> None:
        self._clock = clock if clock is not None else lf.SystemClock()
        self._lock = lock if lock is not None else threading.RLock()
        self.max_buckets = _positive_integer(max_buckets, "LOCAL_BUCKET_LIMIT")
        self._items: dict[tuple[str, int], dict[str, Any]] = {}
        self.throttle_users: set[str] = set()
        self._stats = self._new_stats()

    @staticmethod
    def _new_stats() -> dict[str, int]:
        return {
            "writes": 0,
            "conflict_retries": 0,
            "throttled_writes": 0,
            "queries": 0,
            "expired_buckets_purged": 0,
            "capacity_evictions": 0,
        }

    @property
    def items(self) -> dict[tuple[str, int], dict[str, Any]]:
        """Return a defensive, TTL-filtered state snapshot."""

        return self.snapshot()

    @property
    def stats(self) -> dict[str, int]:
        with self._lock:
            return dict(self._stats)

    @staticmethod
    def _is_expired(item: Mapping[str, Any], now_sec: float) -> bool:
        expires_at = item.get("expires_at")
        return expires_at is not None and float(expires_at) <= now_sec

    def _purge_expired_locked(self, now_sec: float) -> int:
        expired = [
            key for key, item in self._items.items() if self._is_expired(item, now_sec)
        ]
        for key in expired:
            del self._items[key]
        self._stats["expired_buckets_purged"] += len(expired)
        return len(expired)

    @staticmethod
    def _eviction_key(
        entry: tuple[tuple[str, int], Mapping[str, Any]],
    ) -> tuple[int, str, int]:
        (user_id, window_min), item = entry
        expires_at = int(item.get("expires_at", 2**63 - 1))
        return expires_at, user_id, window_min

    def _evict_for_insert_locked(self) -> None:
        if len(self._items) < self.max_buckets:
            return
        victim_key, _ = min(self._items.items(), key=self._eviction_key)
        del self._items[victim_key]
        self._stats["capacity_evictions"] += 1

    def get_item(self, Key: Mapping[str, Any], **_: Any) -> dict[str, Any]:
        key = (str(Key["user_id"]), int(Key["window_min"]))
        with self._lock:
            self._purge_expired_locked(_clock_time(self._clock))
            item = self._items.get(key)
            return {"Item": copy.deepcopy(item)} if item is not None else {}

    def update_item(
        self,
        Key: Mapping[str, Any],
        UpdateExpression: str,
        ExpressionAttributeValues: Mapping[str, Any],
        ConditionExpression: str | None = None,
        **_: Any,
    ) -> dict[str, Any]:
        user_id = str(Key["user_id"])
        window_min = int(Key["window_min"])
        key = (user_id, window_min)

        with self._lock:
            now = _clock_time(self._clock)
            self._purge_expired_locked(now)
            if user_id in self.throttle_users:
                self._stats["throttled_writes"] += 1
                raise _client_error("ProvisionedThroughputExceededException", "UpdateItem")

            existing = self._items.get(key)
            item = dict(existing) if existing is not None else {}
            if ConditionExpression and not self._evaluate_condition(
                ConditionExpression, item, ExpressionAttributeValues
            ):
                self._stats["conflict_retries"] += 1
                raise _client_error("ConditionalCheckFailedException", "UpdateItem")

            item["user_id"] = user_id
            item["window_min"] = Decimal(window_min)
            for field, placeholder in (
                ("total_events", ":total"),
                ("view_count", ":views"),
                ("click_count", ":clicks"),
                ("purchase_count", ":purchases"),
            ):
                previous = int(item.get(field, 0))
                item[field] = Decimal(
                    previous + int(ExpressionAttributeValues[placeholder])
                )

            item["updated_at_ms"] = _to_decimal(ExpressionAttributeValues[":updated"])
            item["expires_at"] = _to_decimal(ExpressionAttributeValues[":expires"])
            item["max_seq"] = str(ExpressionAttributeValues[":max_seq"])
            if "last_event_ts = :last_ts" in UpdateExpression:
                item["last_event_type"] = ExpressionAttributeValues[":last_type"]
                item["last_event_ts"] = _to_decimal(
                    ExpressionAttributeValues[":last_ts"]
                )

            if self._is_expired(item, now):
                self._items.pop(key, None)
                self._stats["expired_buckets_purged"] += 1
            else:
                if existing is None:
                    self._evict_for_insert_locked()
                self._items[key] = item
            self._stats["writes"] += 1
            return {"Attributes": copy.deepcopy(item)}

    @staticmethod
    def _evaluate_condition(
        expression: str,
        item: Mapping[str, Any],
        values: Mapping[str, Any],
    ) -> bool:
        if expression == "attribute_not_exists(max_seq)":
            return "max_seq" not in item
        if expression == "max_seq = :expected_seq":
            return item.get("max_seq") == values[":expected_seq"]
        sequence_ok = "max_seq" not in item or item["max_seq"] < values[":min_seq"]
        timestamp_ok = "last_event_ts" not in item or int(item["last_event_ts"]) <= int(
            values[":last_ts"]
        )
        return sequence_ok and timestamp_ok

    def query(self, KeyConditionExpression: Any, **kwargs: Any) -> dict[str, Any]:
        user_id, min_window, max_window = _extract_query_bounds(KeyConditionExpression)
        with self._lock:
            self._purge_expired_locked(_clock_time(self._clock))
            self._stats["queries"] += 1
            matched = []
            for (item_user_id, item_window), item in self._items.items():
                if user_id is not None and item_user_id != user_id:
                    continue
                if min_window is not None and item_window < min_window:
                    continue
                if max_window is not None and item_window > max_window:
                    continue
                matched.append(copy.deepcopy(item))
            matched.sort(key=lambda value: int(value["window_min"]))
            limit = kwargs.get("Limit")
            if isinstance(limit, int) and not isinstance(limit, bool) and limit >= 0:
                matched = matched[:limit]
            return {"Items": matched}

    def bucket_count(self) -> int:
        with self._lock:
            self._purge_expired_locked(_clock_time(self._clock))
            return len(self._items)

    def snapshot(self) -> dict[tuple[str, int], dict[str, Any]]:
        with self._lock:
            self._purge_expired_locked(_clock_time(self._clock))
            return copy.deepcopy(self._items)

    def clear(self) -> None:
        with self._lock:
            self._items.clear()
            self.throttle_users.clear()
            self._stats = self._new_stats()


class LocalSqsDlq:
    """Bounded in-memory SQS DLQ with defensive newest-first reads."""

    def __init__(
        self,
        *,
        lock: threading.RLock | None = None,
        max_messages: object = DEFAULT_LOCAL_DLQ_LIMIT,
    ) -> None:
        self._lock = lock if lock is not None else threading.RLock()
        self.max_messages = _positive_integer(max_messages, "LOCAL_DLQ_LIMIT")
        self._messages: deque[tuple[int, dict[str, Any]]] = deque()
        self._insertion_sequence = 0
        self._total_received = 0

    @property
    def total_received(self) -> int:
        with self._lock:
            return self._total_received

    def send_message(self, QueueUrl: str, MessageBody: str) -> dict[str, Any]:
        del QueueUrl
        parsed = json.loads(MessageBody)
        if not isinstance(parsed, dict):
            raise ValueError("local DLQ messages must be JSON objects")
        with self._lock:
            self._insertion_sequence += 1
            self._total_received += 1
            self._messages.appendleft((self._insertion_sequence, copy.deepcopy(parsed)))
            while len(self._messages) > self.max_messages:
                self._messages.pop()
            return {"MessageId": f"local-dlq-{self._total_received}"}

    def recent_messages(self, limit: int = 20) -> list[dict[str, Any]]:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
            raise ValueError("limit must be a non-negative integer")
        with self._lock:
            return copy.deepcopy([message for _, message in list(self._messages)[:limit]])

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "total_received": self._total_received,
                "messages": copy.deepcopy(
                    [message for _, message in self._messages]
                ),
            }

    def clear(self) -> None:
        with self._lock:
            self._messages.clear()
            self._insertion_sequence = 0
            self._total_received = 0


class LocalMutationRateLimiter:
    """One injected-clock token bucket shared by all demo mutations."""

    def __init__(
        self,
        *,
        clock: lf.ProcessClock,
        lock: threading.RLock,
        capacity: object,
        window_seconds: object,
        initial_time: float | None = None,
    ) -> None:
        self.capacity = _positive_integer(capacity, "DEMO_RATE_LIMIT_REQUESTS")
        self.window_seconds = _positive_integer(
            window_seconds, "DEMO_RATE_LIMIT_WINDOW_SECONDS"
        )
        self._clock = clock
        self._lock = lock
        self._refill_per_second = Fraction(self.capacity, self.window_seconds)
        self._tokens = Fraction(self.capacity)
        startup_time = _clock_time(clock) if initial_time is None else float(initial_time)
        self._last_refill_time = Fraction(str(startup_time))

    def _refilled_tokens(self, now: float) -> tuple[Fraction, Fraction]:
        exact_now = Fraction(str(now))
        effective_now = max(exact_now, self._last_refill_time)
        elapsed = effective_now - self._last_refill_time
        tokens = min(
            Fraction(self.capacity),
            self._tokens + elapsed * self._refill_per_second,
        )
        return tokens, effective_now

    def reserve(self) -> int | None:
        """Consume one token, or return a delay without mutating denied state."""

        with self._lock:
            tokens, effective_now = self._refilled_tokens(_clock_time(self._clock))
            if tokens >= 1:
                self._tokens = tokens - 1
                self._last_refill_time = effective_now
                return None
            seconds = (1 - tokens) / self._refill_per_second
            return max(1, math.ceil(seconds))

    def reset_empty(self, now: float | None = None) -> None:
        with self._lock:
            reset_time = _clock_time(self._clock) if now is None else float(now)
            if not math.isfinite(reset_time):
                raise ValueError("process clock must return a finite number")
            self._tokens = Fraction(0)
            self._last_refill_time = Fraction(str(reset_time))

    def snapshot(self) -> dict[str, int | float]:
        with self._lock:
            return {
                "capacity": self.capacity,
                "window_seconds": self.window_seconds,
                "tokens": float(self._tokens),
                "last_refill_time": float(self._last_refill_time),
            }


class LocalKinesisPipeline:
    """One isolated in-process stream, state store, archive, and DLQ."""

    def __init__(
        self,
        stream_name: str = "local-clickstream",
        *,
        clock: lf.ProcessClock | None = None,
        bucket_limit: object | None = None,
        archive_limit: object | None = None,
        dlq_limit: object | None = None,
        rate_limit_requests: object | None = None,
        rate_limit_window_seconds: object | None = None,
        seed: object | None = None,
        process_batch_fn: BatchProcessor | None = None,
    ) -> None:
        self.stream_name = stream_name
        self.clock = clock if clock is not None else lf.SystemClock()
        self._lock = threading.RLock()
        self.bucket_limit = _positive_integer(
            _setting(bucket_limit, "LOCAL_BUCKET_LIMIT", DEFAULT_LOCAL_BUCKET_LIMIT),
            "LOCAL_BUCKET_LIMIT",
        )
        self.archive_limit = _positive_integer(
            _setting(archive_limit, "LOCAL_ARCHIVE_LIMIT", DEFAULT_LOCAL_ARCHIVE_LIMIT),
            "LOCAL_ARCHIVE_LIMIT",
        )
        self.dlq_limit = _positive_integer(
            _setting(dlq_limit, "LOCAL_DLQ_LIMIT", DEFAULT_LOCAL_DLQ_LIMIT),
            "LOCAL_DLQ_LIMIT",
        )
        limiter_capacity = _positive_integer(
            _setting(
                rate_limit_requests,
                "DEMO_RATE_LIMIT_REQUESTS",
                DEFAULT_DEMO_RATE_LIMIT_REQUESTS,
            ),
            "DEMO_RATE_LIMIT_REQUESTS",
        )
        limiter_window = _positive_integer(
            _setting(
                rate_limit_window_seconds,
                "DEMO_RATE_LIMIT_WINDOW_SECONDS",
                DEFAULT_DEMO_RATE_LIMIT_WINDOW_SECONDS,
            ),
            "DEMO_RATE_LIMIT_WINDOW_SECONDS",
        )
        self.seed = _integer(
            _setting(seed, "DEMO_SEED", DEFAULT_DEMO_SEED), "DEMO_SEED"
        )
        self.rng = random.Random(self.seed)
        self._process_batch = process_batch_fn or lf.process_batch
        self.dlq_url = LOCAL_DLQ_URL
        startup_time = _clock_time(self.clock)
        self.process_started_at_epoch = int(startup_time)
        self.table = LocalDynamoTable(
            clock=self.clock,
            lock=self._lock,
            max_buckets=self.bucket_limit,
        )
        self.dlq = LocalSqsDlq(lock=self._lock, max_messages=self.dlq_limit)
        self._archive: deque[tuple[int, dict[str, Any]]] = deque()
        self._archive_insertion_sequence = 0
        self._seq = 0
        self._metrics = self._new_metrics()
        self.state_generation = 0
        self.state_seeded_at_epoch: int | None = None
        self.seed_applied = False
        self.rate_limiter = LocalMutationRateLimiter(
            clock=self.clock,
            lock=self._lock,
            capacity=limiter_capacity,
            window_seconds=limiter_window,
            initial_time=startup_time,
        )

    @staticmethod
    def _new_metrics() -> dict[str, int]:
        return {
            "records_ingested": 0,
            "lambda_invocations": 0,
            "partial_batch_failures": 0,
            "replays_deduplicated": 0,
        }

    @property
    def metrics(self) -> dict[str, int]:
        with self._lock:
            return dict(self._metrics)

    @property
    def raw_archive(self) -> list[dict[str, Any]]:
        return self.archive_snapshot()

    def _next_seq(self) -> str:
        self._seq += 1
        return str(self._seq)

    def _build_kinesis_record(
        self, data: bytes, partition_key: str, sequence_number: str
    ) -> dict[str, Any]:
        return {
            "eventSourceARN": (
                "arn:aws:kinesis:local:000000000000:stream/"
                f"{self.stream_name}"
            ),
            "kinesis": {
                "sequenceNumber": sequence_number,
                "partitionKey": partition_key,
                "data": base64.b64encode(data).decode("ascii"),
            },
        }

    def _archive_record_locked(
        self, sequence_number: str, partition_key: str, data: bytes, now_ms: int
    ) -> None:
        self._archive_insertion_sequence += 1
        self._archive.appendleft(
            (
                self._archive_insertion_sequence,
                {
                    "seq": sequence_number,
                    "partition_key": partition_key,
                    "bytes": len(data),
                    "ts_ms": now_ms,
                },
            )
        )
        while len(self._archive) > self.archive_limit:
            self._archive.pop()

    def _invoke_processor(
        self, kinesis_records: list[dict[str, Any]]
    ) -> dict[str, list[dict[str, str]]]:
        self._metrics["lambda_invocations"] += 1
        return self._process_batch(
            {"Records": kinesis_records},
            table=self.table,
            sqs=self.dlq,
            dlq_url=self.dlq_url,
            clock=self.clock,
        )

    def _put_record_locked(
        self, *, Data: bytes | str, PartitionKey: str
    ) -> dict[str, Any]:
        data = Data.encode("utf-8") if isinstance(Data, str) else bytes(Data)
        sequence_number = self._next_seq()
        record = self._build_kinesis_record(data, PartitionKey, sequence_number)
        self._metrics["records_ingested"] += 1
        self._archive_record_locked(
            sequence_number,
            PartitionKey,
            data,
            int(_clock_time(self.clock) * 1_000),
        )
        response = self._invoke_processor([record])
        self._metrics["partial_batch_failures"] += len(
            response.get("batchItemFailures", [])
        )
        return {
            "SequenceNumber": sequence_number,
            "ShardId": "shardId-000000000000",
        }

    def put_record(
        self, StreamName: str, Data: bytes | str, PartitionKey: str
    ) -> dict[str, Any]:
        del StreamName
        with self._lock:
            return self._put_record_locked(Data=Data, PartitionKey=PartitionKey)

    def _put_records_locked(
        self, records: list[Mapping[str, Any]]
    ) -> dict[str, Any]:
        kinesis_records: list[dict[str, Any]] = []
        record_results: list[dict[str, str]] = []
        now_ms = int(_clock_time(self.clock) * 1_000)
        for item in records:
            sequence_number = self._next_seq()
            raw_data = item["Data"]
            data = raw_data.encode("utf-8") if isinstance(raw_data, str) else bytes(raw_data)
            partition_key = str(item["PartitionKey"])
            kinesis_records.append(
                self._build_kinesis_record(data, partition_key, sequence_number)
            )
            record_results.append(
                {
                    "SequenceNumber": sequence_number,
                    "ShardId": "shardId-000000000000",
                }
            )
            self._archive_record_locked(
                sequence_number, partition_key, data, now_ms
            )
        self._metrics["records_ingested"] += len(kinesis_records)
        response = self._invoke_processor(kinesis_records)
        self._metrics["partial_batch_failures"] += len(
            response.get("batchItemFailures", [])
        )
        return {"FailedRecordCount": 0, "Records": record_results}

    def put_records(
        self, StreamName: str, Records: list[Mapping[str, Any]]
    ) -> dict[str, Any]:
        del StreamName
        with self._lock:
            return self._put_records_locked(Records)

    def reserve_mutation(self, route: str | None = None) -> int | None:
        """Reserve one shared mutation token, regardless of route name."""

        del route
        return self.rate_limiter.reserve()

    def generate_event_types(self, count: int) -> list[str]:
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise ValueError("count must be a non-negative integer")
        with self._lock:
            return self.rng.choices(
                ["view", "click", "purchase"], weights=[70, 27, 3], k=count
            )

    def seed_once(self) -> bool:
        """Apply the fixed demo seed at most once until a reset clears state."""

        with self._lock:
            if self.seed_applied:
                return False
            return self._seed_once_locked(int(_clock_time(self.clock)))

    def _seed_once_locked(self, seed_time: int) -> bool:
        if self.seed_applied:
            return False
        records = [
            {
                "Data": json.dumps(
                    {
                        "user_id": SEED_USER_ID,
                        "event_type": event_type,
                        "timestamp": seed_time,
                    },
                    separators=(",", ":"),
                ).encode("utf-8"),
                "PartitionKey": SEED_USER_ID,
            }
            for event_type in SEED_EVENT_TYPES
        ]
        self._put_records_locked(records)
        self.seed_applied = True
        self.state_seeded_at_epoch = seed_time
        return True

    def reset(self) -> dict[str, Any]:
        """Clear all mutable demo state, empty the limiter, and seed once."""

        with self._lock:
            reset_time = _clock_time(self.clock)
            self.table.clear()
            self.dlq.clear()
            self._archive.clear()
            self._archive_insertion_sequence = 0
            self._seq = 0
            self._metrics = self._new_metrics()
            self.rng.seed(self.seed)
            self.seed_applied = False
            self.state_seeded_at_epoch = None
            self.state_generation += 1
            self.rate_limiter.reset_empty(reset_time)
            self._seed_once_locked(int(reset_time))
            return self.snapshot()

    def run_replay_demo(self, user_id: str) -> dict[str, Any]:
        """Demonstrate one-shard replay without double-counting committed events."""

        throttled_user = f"{user_id}-throttled"
        now = int(_clock_time(self.clock))
        with self._lock:
            before_total = sum(
                int(item.get("total_events", 0))
                for (item_user, _), item in self.table.snapshot().items()
                if item_user == user_id
            )

            seq1, seq2, seq3, seq4 = (self._next_seq() for _ in range(4))
            records = [
                self._build_kinesis_record(
                    json.dumps(
                        {"user_id": user_id, "event_type": "view", "timestamp": now}
                    ).encode("utf-8"),
                    user_id,
                    seq1,
                ),
                self._build_kinesis_record(
                    json.dumps(
                        {
                            "user_id": throttled_user,
                            "event_type": "view",
                            "timestamp": now,
                        }
                    ).encode("utf-8"),
                    throttled_user,
                    seq2,
                ),
                self._build_kinesis_record(
                    json.dumps(
                        {"user_id": user_id, "event_type": "click", "timestamp": now}
                    ).encode("utf-8"),
                    user_id,
                    seq3,
                ),
                self._build_kinesis_record(
                    json.dumps(
                        {"user_id": user_id, "event_type": "click", "timestamp": now}
                    ).encode("utf-8"),
                    user_id,
                    seq4,
                ),
            ]
            archive_time_ms = int(_clock_time(self.clock) * 1_000)
            for sequence_number, partition_key, record in (
                (seq1, user_id, records[0]),
                (seq2, throttled_user, records[1]),
                (seq3, user_id, records[2]),
                (seq4, user_id, records[3]),
            ):
                encoded = record["kinesis"]["data"]
                self._archive_record_locked(
                    sequence_number,
                    partition_key,
                    base64.b64decode(encoded),
                    archive_time_ms,
                )

            self.table.throttle_users.add(throttled_user)
            try:
                attempt1 = self._invoke_processor(records[:3])
            finally:
                self.table.throttle_users.discard(throttled_user)
            attempt2 = self._invoke_processor([records[1], records[2], records[3]])
            self._metrics["records_ingested"] += 4
            self._metrics["partial_batch_failures"] += len(
                attempt1.get("batchItemFailures", [])
            ) + len(attempt2.get("batchItemFailures", []))
            self._metrics["replays_deduplicated"] += 1

            after_total = sum(
                int(item.get("total_events", 0))
                for (item_user, _), item in self.table.snapshot().items()
                if item_user == user_id
            )

            delta = after_total - before_total
            return {
                "user_id": user_id,
                "throttled_neighbor": throttled_user,
                "attempt1_failures": attempt1["batchItemFailures"],
                "attempt2_failures": attempt2["batchItemFailures"],
                "replayed_seq": seq3,
                "events_added_for_user": delta,
                "expected_events_added": 3,
                "double_count_prevented": delta == 3,
            }

    def archive_snapshot(self) -> list[dict[str, Any]]:
        with self._lock:
            return copy.deepcopy([entry for _, entry in self._archive])

    def check_ready(self) -> bool:
        """Check initialized dependencies without reading or mutating demo data."""

        with self._lock:
            return all(
                (
                    self.table is not None,
                    self.dlq is not None,
                    self.bucket_limit > 0,
                    self.archive_limit > 0,
                    self.dlq_limit > 0,
                    self.rate_limiter.capacity > 0,
                    self.rate_limiter.window_seconds > 0,
                )
            )

    def state_snapshot(self) -> dict[str, Any]:
        """Return a deep snapshot of all mutable state for deterministic tests."""

        with self._lock:
            return copy.deepcopy(
                {
                    "sequence": self._seq,
                    "table": self.table.snapshot(),
                    "table_stats": self.table.stats,
                    "throttle_users": sorted(self.table.throttle_users),
                    "archive": [entry for _, entry in self._archive],
                    "archive_insertion_sequence": self._archive_insertion_sequence,
                    "dlq": self.dlq.snapshot(),
                    "metrics": self._metrics,
                    "rng_state": self.rng.getstate(),
                    "state_generation": self.state_generation,
                    "state_seeded_at_epoch": self.state_seeded_at_epoch,
                    "seed_applied": self.seed_applied,
                    "rate_limiter": self.rate_limiter.snapshot(),
                }
            )

    def snapshot(self) -> dict[str, Any]:
        """Return safe aggregate demo metadata and defensive recent entries."""

        with self._lock:
            active_buckets = self.table.bucket_count()
            table_stats = self.table.stats
            recent_dlq_messages = self.dlq.recent_messages(limit=10)
            return copy.deepcopy(
                {
                    "mode": "local",
                    "stream_name": self.stream_name,
                    "ephemeral": True,
                    "process_started_at_epoch": self.process_started_at_epoch,
                    "state_generation": self.state_generation,
                    "state_seeded_at_epoch": self.state_seeded_at_epoch,
                    "seed_applied": self.seed_applied,
                    "limits": {
                        "buckets": self.bucket_limit,
                        "archive": self.archive_limit,
                        "dlq": self.dlq_limit,
                        "mutation_requests": self.rate_limiter.capacity,
                        "mutation_window_seconds": self.rate_limiter.window_seconds,
                    },
                    "pipeline": dict(self._metrics),
                    "dynamodb": {
                        **table_stats,
                        "active_buckets": active_buckets,
                    },
                    "archive": {
                        "retained_records": len(self._archive),
                        "recent_records": [entry for _, entry in self._archive],
                    },
                    "dlq": {
                        "total_messages": self.dlq.total_received,
                        "retained_messages": len(
                            self.dlq.recent_messages(self.dlq_limit)
                        ),
                        "recent_messages": recent_dlq_messages,
                    },
                }
            )
