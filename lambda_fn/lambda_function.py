"""Kinesis to DynamoDB consumer with replay-safe bucket writes.

The AWS entry point is intentionally a thin dependency wrapper. ``process_batch``
contains the deterministic stream behavior and accepts its table, queue, URL,
and clock explicitly so the complete ingestion path can be tested offline.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import logging
import math
import os
import re
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from shared.features import (
    MAX_TIMESTAMP,
    aggregate_batch_by_bucket,
    bucket_expires_at,
    validate_event,
)

logger = logging.getLogger()
logger.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

TABLE_NAME = os.environ.get("TABLE_NAME", "")
DLQ_URL = os.environ.get("DLQ_URL", "")

# Lazily initialized per execution environment and reused across warm invocations.
dynamodb = None
sqs = None
table = None

ALLOWED_FUTURE_SKEW_SECONDS = 300
MAX_PREVIEW_CODEPOINTS = 4_096
MAX_PREVIEW_UTF8_BYTES = 16_384
MAX_DLQ_BODY_BYTES = 262_144
SEQ_WIDTH = 129
MAX_CONFLICT_RETRIES = 3

_SEQUENCE_PATTERN = re.compile(r"^[0-9]{1,129}$")
SANITIZED_POISON_REASONS = frozenset(
    {
        "invalid_base64",
        "invalid_utf8",
        "invalid_json",
        "json_nesting_too_deep",
        "invalid_event",
        "timestamp_exceeds_maximum",
        "timestamp_must_use_epoch_seconds",
        "timestamp_too_far_in_future",
    }
)

_COUNTER_ADD = (
    " ADD total_events :total, view_count :views, click_count :clicks, "
    "purchase_count :purchases"
)
_SET_META = "SET updated_at_ms = :updated, expires_at = :expires, max_seq = :max_seq"
_SET_LAST = ", last_event_type = :last_type, last_event_ts = :last_ts"


class ProcessClock(Protocol):
    """Clock dependency captured once for each processed stream batch."""

    def time(self) -> float: ...


class SystemClock:
    """Runtime wall clock used only by the AWS dependency wrapper."""

    def time(self) -> float:
        return time.time()


@dataclass(frozen=True)
class PoisonDiagnostic:
    """Complete digest input and bounded-preview source for one poison record."""

    reason: str
    payload_digest_input: bytes
    payload_preview_source: str


_SYSTEM_CLOCK: ProcessClock = SystemClock()


def pad_seq(sequence_number: str) -> str:
    """Validate and left-pad one documented Kinesis sequence number."""

    if (
        not isinstance(sequence_number, str)
        or _SEQUENCE_PATTERN.fullmatch(sequence_number) is None
    ):
        raise ValueError("sequence number must contain 1 through 129 ASCII decimal digits")
    return sequence_number.zfill(SEQ_WIDTH)


def _is_conditional_failure(err: ClientError) -> bool:
    return err.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException"


def _get_sqs():
    global sqs
    if sqs is None:
        sqs = boto3.client("sqs")
    return sqs


def _get_table():
    global dynamodb, table
    if table is not None:
        return table
    name = os.environ.get("TABLE_NAME") or TABLE_NAME
    if not name:
        raise RuntimeError("TABLE_NAME environment variable is not configured")
    if dynamodb is None:
        dynamodb = boto3.resource("dynamodb")
    table = dynamodb.Table(name)
    return table


def _is_sqs_allowed_character(character: str) -> bool:
    codepoint = ord(character)
    return (
        codepoint in (0x09, 0x0A, 0x0D)
        or 0x20 <= codepoint <= 0xD7FF
        or 0xE000 <= codepoint <= 0xFFFD
        or 0x10000 <= codepoint <= 0x10FFFF
    )


def _bounded_preview(source: str) -> tuple[str, bool]:
    """Return the longest prefix within both preview limits."""

    if not isinstance(source, str):
        raise TypeError("payload preview source must be a string")

    byte_count = 0
    end = 0
    for end, character in enumerate(source, start=1):
        encoded_size = len(character.encode("utf-8"))
        if end > MAX_PREVIEW_CODEPOINTS or byte_count + encoded_size > MAX_PREVIEW_UTF8_BYTES:
            return source[: end - 1], True
        byte_count += encoded_size
    return source, False


def _required_record_text(value: object, field_name: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a string")
    return value


def build_dlq_envelope(
    record: Mapping[str, Any],
    *,
    reason: str,
    payload_digest_input: bytes,
    payload_preview_source: str,
    received_at_epoch_ms: int,
) -> str:
    """Build one compact, ASCII-safe, allowlisted DLQ message body.

    The digest always covers the complete diagnostic input. Only the preview is
    bounded, and truncation is true exactly when that preview omits a suffix.
    """

    if reason not in SANITIZED_POISON_REASONS:
        raise ValueError("reason must be a sanitized poison reason")
    if not isinstance(payload_digest_input, bytes):
        raise TypeError("payload_digest_input must be bytes")
    if isinstance(received_at_epoch_ms, bool) or not isinstance(received_at_epoch_ms, int):
        raise ValueError("received_at_epoch_ms must be an integer")

    kinesis = record.get("kinesis")
    if not isinstance(kinesis, Mapping):
        raise ValueError("record kinesis metadata must be an object")

    preview, truncated = _bounded_preview(payload_preview_source)
    envelope: dict[str, Any] = {
        "reason": reason,
        "payload_preview": preview,
        "payload_digest": hashlib.sha256(payload_digest_input).hexdigest(),
        "payload_truncated": truncated,
        "sequence_number": _required_record_text(
            kinesis.get("sequenceNumber"), "sequence_number"
        ),
        "partition_key": _required_record_text(kinesis.get("partitionKey"), "partition_key"),
        "received_at_epoch_ms": received_at_epoch_ms,
    }

    source_arn = record.get("eventSourceARN")
    if source_arn is not None:
        envelope["source_arn"] = _required_record_text(source_arn, "source_arn")

    body = json.dumps(
        envelope,
        allow_nan=False,
        ensure_ascii=True,
        separators=(",", ":"),
    )
    encoded_body = body.encode("utf-8")
    if len(encoded_body) > MAX_DLQ_BODY_BYTES:
        raise ValueError("DLQ envelope exceeds the maximum SQS message size")
    if any(not _is_sqs_allowed_character(character) for character in body):
        raise ValueError("DLQ envelope contains a character disallowed by SQS")
    return body


def _fallback_preview(encoded_data: str) -> str:
    return f"<base64:{encoded_data}>"


def _looks_like_processing_time_milliseconds(timestamp: int, processing_time: int) -> bool:
    if timestamp <= 0 or processing_time <= 0:
        return False
    timestamp_as_seconds = timestamp // 1_000
    if timestamp_as_seconds <= 0:
        return False
    return abs(timestamp_as_seconds - processing_time) <= ALLOWED_FUTURE_SKEW_SECONDS


def _schema_failure_reason(value: object, processing_time: int) -> str:
    """Classify a timestamp-only schema failure without exposing validator text."""

    if not isinstance(value, Mapping):
        return "invalid_event"
    timestamp = value.get("timestamp")
    if isinstance(timestamp, bool) or not isinstance(timestamp, int):
        return "invalid_event"

    replacement_timestamp = min(MAX_TIMESTAMP, max(1, processing_time))
    candidate = dict(value)
    candidate["timestamp"] = replacement_timestamp
    try:
        validate_event(candidate)
    except ValueError:
        return "invalid_event"

    if _looks_like_processing_time_milliseconds(timestamp, processing_time):
        return "timestamp_must_use_epoch_seconds"
    if timestamp > MAX_TIMESTAMP:
        return "timestamp_exceeds_maximum"
    return "invalid_event"


def _decode_record(
    record: Mapping[str, Any],
    processing_time: int,
) -> tuple[dict[str, Any] | None, PoisonDiagnostic | None]:
    kinesis = record.get("kinesis")
    if not isinstance(kinesis, Mapping):
        raise ValueError("record kinesis metadata must be an object")

    encoded_value = kinesis.get("data", "")
    encoded_data = encoded_value if isinstance(encoded_value, str) else str(encoded_value)
    fallback_input = encoded_data.encode("utf-8")
    fallback_preview = _fallback_preview(encoded_data)

    if not isinstance(encoded_value, str):
        return None, PoisonDiagnostic("invalid_base64", fallback_input, fallback_preview)

    try:
        decoded_bytes = base64.b64decode(encoded_data, validate=True)
    except (binascii.Error, TypeError, ValueError, UnicodeEncodeError):
        return None, PoisonDiagnostic("invalid_base64", fallback_input, fallback_preview)

    try:
        decoded_text = decoded_bytes.decode("utf-8")
    except UnicodeDecodeError:
        return None, PoisonDiagnostic("invalid_utf8", decoded_bytes, fallback_preview)

    try:
        value = json.loads(decoded_text)
    except RecursionError:
        return None, PoisonDiagnostic(
            "json_nesting_too_deep", decoded_bytes, decoded_text
        )
    except json.JSONDecodeError:
        return None, PoisonDiagnostic("invalid_json", decoded_bytes, decoded_text)

    try:
        normalized = validate_event(value)
    except ValueError:
        return None, PoisonDiagnostic(
            _schema_failure_reason(value, processing_time), decoded_bytes, decoded_text
        )

    timestamp = normalized["timestamp"]
    if _looks_like_processing_time_milliseconds(timestamp, processing_time):
        return None, PoisonDiagnostic(
            "timestamp_must_use_epoch_seconds", decoded_bytes, decoded_text
        )
    if timestamp > processing_time + ALLOWED_FUTURE_SKEW_SECONDS:
        return None, PoisonDiagnostic(
            "timestamp_too_far_in_future", decoded_bytes, decoded_text
        )
    return normalized, None


def _send_to_dlq(
    *,
    sqs_client: Any,
    dlq_url: str,
    record: Mapping[str, Any],
    diagnostic: PoisonDiagnostic,
    received_at_epoch_ms: int,
) -> bool:
    body = build_dlq_envelope(
        record,
        reason=diagnostic.reason,
        payload_digest_input=diagnostic.payload_digest_input,
        payload_preview_source=diagnostic.payload_preview_source,
        received_at_epoch_ms=received_at_epoch_ms,
    )
    try:
        sqs_client.send_message(QueueUrl=dlq_url, MessageBody=body)
        return True
    except (ClientError, BotoCoreError):
        sequence_number = record.get("kinesis", {}).get("sequenceNumber")
        logger.exception(
            "Failed to send poison pill to DLQ sequence_number=%s",
            sequence_number,
        )
        return False


def _update_values(agg: Mapping[str, Any], now_ms: int) -> dict[str, Any]:
    return {
        ":total": agg["total_events"],
        ":views": agg["view_count"],
        ":clicks": agg["click_count"],
        ":purchases": agg["purchase_count"],
        ":updated": now_ms,
        ":expires": bucket_expires_at(agg["window_min"]),
        ":max_seq": max(pad_seq(sequence) for sequence in agg["sequence_numbers"]),
    }


def _write_bucket(
    target_table: Any,
    agg: Mapping[str, Any],
    events_by_seq: Mapping[str, Mapping[str, Any]],
    now_ms: int,
) -> None:
    key = {"user_id": agg["user_id"], "window_min": agg["window_min"]}

    # Fast path: one write. A replay or an older event-time maximum moves to
    # the guarded slow path without incrementing counters twice.
    try:
        target_table.update_item(
            Key=key,
            UpdateExpression=_SET_META + _SET_LAST + _COUNTER_ADD,
            ConditionExpression=(
                "(attribute_not_exists(max_seq) OR max_seq < :min_seq) AND "
                "(attribute_not_exists(last_event_ts) OR last_event_ts <= :last_ts)"
            ),
            ExpressionAttributeValues={
                **_update_values(agg, now_ms),
                ":min_seq": min(
                    pad_seq(sequence) for sequence in agg["sequence_numbers"]
                ),
                ":last_type": agg["last_event_type"],
                ":last_ts": agg["last_event_ts"],
            },
        )
        return
    except ClientError as err:
        if not _is_conditional_failure(err):
            raise

    # Slow path: read the stored watermark, drop already-applied records, and
    # retry under optimistic concurrency. This is the one-shard replay guard.
    for _ in range(MAX_CONFLICT_RETRIES):
        stored = target_table.get_item(
            Key=key,
            ConsistentRead=True,
            ProjectionExpression="max_seq, last_event_ts",
        ).get("Item", {})
        stored_max_seq = stored.get("max_seq")
        stored_last_ts = int(stored.get("last_event_ts") or 0)

        pending = [
            (sequence, events_by_seq[sequence])
            for sequence in agg["sequence_numbers"]
            if stored_max_seq is None or pad_seq(sequence) > stored_max_seq
        ]
        if not pending:
            return

        fresh = next(iter(aggregate_batch_by_bucket(pending).values()))
        values = _update_values(fresh, now_ms)
        expression = _SET_META
        if fresh["last_event_ts"] >= stored_last_ts:
            expression += _SET_LAST
            values[":last_type"] = fresh["last_event_type"]
            values[":last_ts"] = fresh["last_event_ts"]

        if stored_max_seq is None:
            condition = "attribute_not_exists(max_seq)"
        else:
            condition = "max_seq = :expected_seq"
            values[":expected_seq"] = stored_max_seq

        try:
            target_table.update_item(
                Key=key,
                UpdateExpression=expression + _COUNTER_ADD,
                ConditionExpression=condition,
                ExpressionAttributeValues=values,
            )
            return
        except ClientError as err:
            if not _is_conditional_failure(err):
                raise
    raise RuntimeError(f"Exceeded conflict retries for bucket {key}")


def _capture_batch_time(clock: ProcessClock) -> tuple[int, int]:
    try:
        batch_time = float(clock.time())
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("process clock must return a finite number") from exc
    if not math.isfinite(batch_time):
        raise ValueError("process clock must return a finite number")
    return int(batch_time), int(batch_time * 1_000)


def process_batch(
    event: Mapping[str, Any],
    *,
    table: Any,
    sqs: Any,
    dlq_url: str,
    clock: ProcessClock,
) -> dict[str, list[dict[str, str]]]:
    """Process one Kinesis batch using only explicitly supplied dependencies."""

    processing_time, received_at_epoch_ms = _capture_batch_time(clock)
    records = event.get("Records", [])
    failed_sequences: set[str] = set()
    batch_sequence_order: list[str] = []
    valid: list[tuple[str, dict[str, Any]]] = []
    poison_count = 0

    for record in records:
        kinesis_data = record.get("kinesis", {})
        sequence_number = _required_record_text(
            kinesis_data.get("sequenceNumber"), "sequence_number"
        )
        batch_sequence_order.append(sequence_number)

        normalized, diagnostic = _decode_record(record, processing_time)
        if diagnostic is not None:
            poison_count += 1
            if not _send_to_dlq(
                sqs_client=sqs,
                dlq_url=dlq_url,
                record=record,
                diagnostic=diagnostic,
                received_at_epoch_ms=received_at_epoch_ms,
            ):
                failed_sequences.add(sequence_number)
            continue

        if normalized is None:  # Defensive assertion for static/type checkers.
            raise AssertionError("decoded record must be valid or diagnostic")
        valid.append((sequence_number, normalized))

    events_by_seq = dict(valid)
    buckets = aggregate_batch_by_bucket(valid)
    for agg in buckets.values():
        try:
            _write_bucket(table, agg, events_by_seq, received_at_epoch_ms)
        except (ClientError, BotoCoreError, RuntimeError):
            logger.exception(
                "DynamoDB write failed for user_id=%s window_min=%s",
                agg["user_id"],
                agg["window_min"],
            )
            failed_sequences.update(agg["sequence_numbers"])

    ordered_failures: list[str] = []
    emitted: set[str] = set()
    for sequence_number in batch_sequence_order:
        if sequence_number in failed_sequences and sequence_number not in emitted:
            ordered_failures.append(sequence_number)
            emitted.add(sequence_number)

    logger.info(
        json.dumps(
            {
                "records": len(records),
                "valid": len(valid),
                "poison": poison_count,
                "buckets": len(buckets),
                "failed_records": len(ordered_failures),
            },
            separators=(",", ":"),
        )
    )
    return {
        "batchItemFailures": [
            {"itemIdentifier": sequence_number}
            for sequence_number in ordered_failures
        ]
    }


def lambda_handler(event: Mapping[str, Any], context: object) -> dict[str, Any]:
    """Resolve warm AWS dependencies and delegate to the injected processor."""

    del context
    dlq_url = os.environ.get("DLQ_URL") or DLQ_URL
    return process_batch(
        event,
        table=_get_table(),
        sqs=_get_sqs(),
        dlq_url=dlq_url,
        clock=_SYSTEM_CLOCK,
    )
