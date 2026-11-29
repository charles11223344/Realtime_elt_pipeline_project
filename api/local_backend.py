"""Zero-AWS local emulator for end-to-end testing and interactive demos.

Runs the exact same Kinesis -> Lambda -> DynamoDB -> SQS DLQ flow in-process
by invoking the real `lambda_fn.lambda_function.lambda_handler`, so developers
and learners can run, inspect, and verify every correctness guarantee locally
without AWS credentials or cloud costs.
"""

from __future__ import annotations

import base64
from collections import deque
from decimal import Decimal
import json
import threading
import time
from typing import Any

from botocore.exceptions import ClientError

from lambda_fn import lambda_function as lf


def _client_error(code: str, operation: str = "UpdateItem") -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, operation)


def _to_decimal(value: Any) -> Any:
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return Decimal(value)
    return value


def _extract_query_bounds(expr: Any) -> tuple[str | None, int | None]:
    """Extract (user_id, min_window_min) from a boto3 KeyConditionExpression."""
    user_id: str | None = None
    min_window: int | None = None

    def walk(node: Any) -> None:
        nonlocal user_id, min_window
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

    walk(expr)
    return user_id, min_window


class LocalDynamoTable:
    """Thread-safe in-memory DynamoDB emulator supporting conditional ADD updates and TTL."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.items: dict[tuple[str, int], dict[str, Any]] = {}
        self.throttle_users: set[str] = set()
        self.stats = {
            "writes": 0,
            "conflict_retries": 0,
            "throttled_writes": 0,
            "queries": 0,
        }

    def _is_expired(self, item: dict[str, Any], now_sec: float) -> bool:
        expires_at = item.get("expires_at")
        return expires_at is not None and int(expires_at) <= int(now_sec)

    def get_item(self, Key: dict[str, Any], **_: Any) -> dict[str, Any]:
        k = (str(Key["user_id"]), int(Key["window_min"]))
        with self._lock:
            item = self.items.get(k)
            if not item or self._is_expired(item, time.time()):
                return {}
            return {"Item": dict(item)}

    def update_item(
        self,
        Key: dict[str, Any],
        UpdateExpression: str,
        ExpressionAttributeValues: dict[str, Any],
        ConditionExpression: str | None = None,
    ) -> dict[str, Any]:
        uid = str(Key["user_id"])
        wmin = int(Key["window_min"])
        k = (uid, wmin)

        with self._lock:
            if uid in self.throttle_users:
                self.stats["throttled_writes"] += 1
                raise _client_error("ProvisionedThroughputExceededException", "UpdateItem")

            existing = self.items.get(k)
            if existing and self._is_expired(existing, time.time()):
                existing = None
            item = dict(existing) if existing else {}

            if ConditionExpression and not self._evaluate_condition(
                ConditionExpression, item, ExpressionAttributeValues
            ):
                self.stats["conflict_retries"] += 1
                raise _client_error("ConditionalCheckFailedException", "UpdateItem")

            item["user_id"] = uid
            item["window_min"] = Decimal(wmin)
            for field, placeholder in (
                ("total_events", ":total"),
                ("view_count", ":views"),
                ("click_count", ":clicks"),
                ("purchase_count", ":purchases"),
            ):
                prev = int(item.get(field, 0))
                item[field] = Decimal(prev + int(ExpressionAttributeValues[placeholder]))

            item["updated_at_ms"] = _to_decimal(ExpressionAttributeValues[":updated"])
            item["expires_at"] = _to_decimal(ExpressionAttributeValues[":expires"])
            item["max_seq"] = str(ExpressionAttributeValues[":max_seq"])
            if "last_event_ts = :last_ts" in UpdateExpression:
                item["last_event_type"] = ExpressionAttributeValues[":last_type"]
                item["last_event_ts"] = _to_decimal(ExpressionAttributeValues[":last_ts"])

            self.items[k] = item
            self.stats["writes"] += 1
            return {"Attributes": dict(item)}

    @staticmethod
    def _evaluate_condition(expr: str, item: dict[str, Any], values: dict[str, Any]) -> bool:
        if expr == "attribute_not_exists(max_seq)":
            return "max_seq" not in item
        if expr == "max_seq = :expected_seq":
            return item.get("max_seq") == values[":expected_seq"]
        seq_ok = "max_seq" not in item or item["max_seq"] < values[":min_seq"]
        ts_ok = "last_event_ts" not in item or int(item["last_event_ts"]) <= int(values[":last_ts"])
        return seq_ok and ts_ok

    def query(self, KeyConditionExpression: Any, **_: Any) -> dict[str, Any]:
        uid, min_window = _extract_query_bounds(KeyConditionExpression)
        now_sec = time.time()
        with self._lock:
            self.stats["queries"] += 1
            matched = []
            for (item_uid, item_wmin), item in self.items.items():
                if uid is not None and item_uid != uid:
                    continue
                if min_window is not None and item_wmin < min_window:
                    continue
                if self._is_expired(item, now_sec):
                    continue
                matched.append(dict(item))
        matched.sort(key=lambda it: int(it["window_min"]))
        return {"Items": matched}

    def bucket_count(self) -> int:
        now_sec = time.time()
        with self._lock:
            return sum(1 for item in self.items.values() if not self._is_expired(item, now_sec))


class LocalSqsDlq:
    """Thread-safe in-memory SQS DLQ emulator."""

    def __init__(self, max_messages: int = 200) -> None:
        self._lock = threading.Lock()
        self._messages: deque[dict[str, Any]] = deque(maxlen=max_messages)
        self.total_received = 0

    def send_message(self, QueueUrl: str, MessageBody: str) -> dict[str, Any]:
        parsed = json.loads(MessageBody)
        with self._lock:
            self.total_received += 1
            self._messages.appendleft(parsed)
        return {"MessageId": f"local-dlq-{self.total_received}"}

    def recent_messages(self, limit: int = 20) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._messages)[:limit]


class LocalKinesisPipeline:
    """In-process Kinesis stream wired directly to the real Lambda consumer."""

    def __init__(self, stream_name: str = "local-clickstream") -> None:
        self.stream_name = stream_name
        self.table = LocalDynamoTable()
        self.dlq = LocalSqsDlq()
        self.dlq_url = "local://sqs/poison-pill-dlq"
        self._lock = threading.Lock()
        self._seq = 0
        self.raw_archive: deque[dict[str, Any]] = deque(maxlen=1000)
        self.metrics = {
            "records_ingested": 0,
            "lambda_invocations": 0,
            "partial_batch_failures": 0,
            "replays_deduplicated": 0,
        }

    def _next_seq(self) -> str:
        self._seq += 1
        return str(self._seq)

    def _build_kinesis_record(self, data: bytes, partition_key: str, seq: str) -> dict[str, Any]:
        return {
            "eventSourceARN": f"arn:aws:kinesis:local:000000000000:stream/{self.stream_name}",
            "kinesis": {
                "sequenceNumber": seq,
                "partitionKey": partition_key,
                "data": base64.b64encode(data).decode("ascii"),
            },
        }

    def _invoke_lambda(self, kinesis_records: list[dict[str, Any]]) -> dict[str, Any]:
        prev_table, prev_sqs, prev_dlq_url = lf.table, lf.sqs, lf.DLQ_URL
        lf.table = self.table
        lf.sqs = self.dlq
        lf.DLQ_URL = self.dlq_url
        try:
            self.metrics["lambda_invocations"] += 1
            return lf.lambda_handler({"Records": kinesis_records}, None)
        finally:
            lf.table, lf.sqs, lf.DLQ_URL = prev_table, prev_sqs, prev_dlq_url

    def put_record(self, StreamName: str, Data: bytes, PartitionKey: str) -> dict[str, Any]:
        with self._lock:
            seq = self._next_seq()
            rec = self._build_kinesis_record(Data, PartitionKey, seq)
            self.metrics["records_ingested"] += 1
            self.raw_archive.appendleft(
                {"seq": seq, "partition_key": PartitionKey, "bytes": len(Data), "ts_ms": int(time.time() * 1000)}
            )
            resp = self._invoke_lambda([rec])
            self.metrics["partial_batch_failures"] += len(resp.get("batchItemFailures", []))
            return {"SequenceNumber": seq, "ShardId": "shardId-000000000000"}

    def put_records(self, StreamName: str, Records: list[dict[str, Any]]) -> dict[str, Any]:
        with self._lock:
            kinesis_records = []
            record_results = []
            now_ms = int(time.time() * 1000)
            for item in Records:
                seq = self._next_seq()
                data = item["Data"]
                if isinstance(data, str):
                    data = data.encode("utf-8")
                pk = item["PartitionKey"]
                kinesis_records.append(self._build_kinesis_record(data, pk, seq))
                record_results.append({"SequenceNumber": seq, "ShardId": "shardId-000000000000"})
                self.raw_archive.appendleft(
                    {"seq": seq, "partition_key": pk, "bytes": len(data), "ts_ms": now_ms}
                )
            self.metrics["records_ingested"] += len(kinesis_records)
            resp = self._invoke_lambda(kinesis_records)
            self.metrics["partial_batch_failures"] += len(resp.get("batchItemFailures", []))
            return {"FailedRecordCount": 0, "Records": record_results}

    def run_replay_demo(self, user_id: str) -> dict[str, Any]:
        """Demonstrate partial-batch throttling + Kinesis replay with zero double-counting."""
        throttled_user = f"{user_id}-throttled"
        now = int(time.time())
        with self._lock:
            before_total = sum(
                int(it.get("total_events", 0))
                for (u, _), it in self.table.items.items()
                if u == user_id
            )

            seq1, seq2, seq3, seq4 = (self._next_seq() for _ in range(4))
            r1 = self._build_kinesis_record(
                json.dumps({"user_id": user_id, "event_type": "view", "timestamp": now}).encode(),
                user_id,
                seq1,
            )
            r2 = self._build_kinesis_record(
                json.dumps({"user_id": throttled_user, "event_type": "view", "timestamp": now}).encode(),
                throttled_user,
                seq2,
            )
            r3 = self._build_kinesis_record(
                json.dumps({"user_id": user_id, "event_type": "click", "timestamp": now}).encode(),
                user_id,
                seq3,
            )
            r4 = self._build_kinesis_record(
                json.dumps({"user_id": user_id, "event_type": "click", "timestamp": now}).encode(),
                user_id,
                seq4,
            )

            # Attempt 1: throttled_user fails; user_id's r1 & r3 succeed and commit max_seq=seq3.
            self.table.throttle_users.add(throttled_user)
            try:
                attempt1 = self._invoke_lambda([r1, r2, r3])
            finally:
                self.table.throttle_users.discard(throttled_user)

            # Attempt 2: Kinesis replays from lowest failed seq (seq2), so r3 is delivered AGAIN + new r4.
            attempt2 = self._invoke_lambda([r2, r3, r4])
            self.metrics["records_ingested"] += 4
            self.metrics["partial_batch_failures"] += len(attempt1.get("batchItemFailures", []))
            self.metrics["replays_deduplicated"] += 1

            after_total = sum(
                int(it.get("total_events", 0))
                for (u, _), it in self.table.items.items()
                if u == user_id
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

    def snapshot(self) -> dict[str, Any]:
        return {
            "mode": "local",
            "stream_name": self.stream_name,
            "pipeline": dict(self.metrics),
            "dynamodb": {
                **self.table.stats,
                "active_buckets": self.table.bucket_count(),
            },
            "dlq": {
                "total_messages": self.dlq.total_received,
                "recent_messages": self.dlq.recent_messages(limit=10),
            },
        }
