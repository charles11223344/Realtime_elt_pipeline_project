"""Strict, deterministic in-memory helpers for offline property tests.

The helpers intentionally use boto3's value serializer but never construct an
AWS client or resource. Every public snapshot is a deep copy so an assertion
cannot mutate fake service state accidentally.
"""

from __future__ import annotations

import base64
import copy
import json
import re
import threading
from collections import Counter, deque
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from boto3.dynamodb.types import TypeSerializer
from botocore.exceptions import ClientError

MAX_SQS_BODY_BYTES = 262_144


def defensive_snapshot(value: Any) -> Any:
    """Return a detached copy suitable for assertions and before/after checks."""

    return copy.deepcopy(value)


def _payload_bytes(payload: Any) -> bytes:
    if isinstance(payload, bytes):
        return payload
    if isinstance(payload, bytearray):
        return bytes(payload)
    if isinstance(payload, str):
        return payload.encode("utf-8")
    return json.dumps(
        payload,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def build_kinesis_record(
    sequence_number: str | int,
    payload: Any,
    *,
    partition_key: str = "test-partition",
    event_source_arn: str | None = None,
) -> dict[str, Any]:
    """Build one deterministic Kinesis event-source record."""

    data = base64.b64encode(_payload_bytes(payload)).decode("ascii")
    return build_raw_kinesis_record(
        sequence_number,
        data,
        partition_key=partition_key,
        event_source_arn=event_source_arn,
    )


def build_raw_kinesis_record(
    sequence_number: str | int,
    encoded_data: str,
    *,
    partition_key: str = "test-partition",
    event_source_arn: str | None = None,
) -> dict[str, Any]:
    """Build a record with exact base64 text, including intentionally bad text."""

    record: dict[str, Any] = {
        "kinesis": {
            "data": encoded_data,
            "partitionKey": partition_key,
            "sequenceNumber": str(sequence_number),
        }
    }
    if event_source_arn is not None:
        record["eventSourceARN"] = event_source_arn
    return record


def build_kinesis_event(records: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Build an event without retaining mutable references to input records."""

    return {"Records": defensive_snapshot(list(records))}


def client_error(code: str, operation: str) -> ClientError:
    """Create a deterministic botocore-style service error."""

    return ClientError(
        {"Error": {"Code": code, "Message": code}},
        operation,
    )


class FailureSchedule:
    """Consume deterministic per-operation outcomes in call order.

    An outcome of ``None`` succeeds. A string raises a ``ClientError`` with
    that error code, and an exception instance is raised directly.
    """

    def __init__(
        self,
        outcomes: Mapping[str, Iterable[str | BaseException | None]] | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self._outcomes: dict[str, deque[str | BaseException | None]] = {}
        self._calls: Counter[str] = Counter()
        for operation, scheduled in (outcomes or {}).items():
            self.schedule(operation, *list(scheduled))

    def schedule(
        self,
        operation: str,
        *outcomes: str | BaseException | None,
    ) -> "FailureSchedule":
        if not operation:
            raise ValueError("operation must not be empty")
        with self._lock:
            self._outcomes.setdefault(operation, deque()).extend(outcomes)
        return self

    @classmethod
    def fail_on_calls(
        cls,
        operation: str,
        call_numbers: Iterable[int],
        *,
        error_code: str = "ProvisionedThroughputExceededException",
    ) -> "FailureSchedule":
        """Create a finite schedule that fails exactly the one-based calls."""

        failures = set(call_numbers)
        if any(not isinstance(number, int) or isinstance(number, bool) or number < 1 for number in failures):
            raise ValueError("call numbers must be positive integers")
        final_call = max(failures, default=0)
        outcomes = [error_code if call in failures else None for call in range(1, final_call + 1)]
        return cls({operation: outcomes})

    def raise_if_scheduled(self, operation: str) -> None:
        with self._lock:
            self._calls[operation] += 1
            queue = self._outcomes.get(operation)
            outcome = queue.popleft() if queue else None
        if outcome is None:
            return
        if isinstance(outcome, BaseException):
            raise outcome
        if isinstance(outcome, str):
            aws_operation = "".join(part.title() for part in operation.split("_"))
            raise client_error(outcome, aws_operation)
        raise TypeError(f"Unsupported failure outcome for {operation}")

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "calls": dict(self._calls),
                "remaining": {
                    operation: list(outcomes)
                    for operation, outcomes in self._outcomes.items()
                },
            }


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        return tuple(sorted((str(key), _freeze(item)) for key, item in value.items()))
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    if isinstance(value, (set, frozenset)):
        return frozenset(_freeze(item) for item in value)
    if isinstance(value, bytearray):
        return bytes(value)
    return value


@dataclass(frozen=True)
class _SerializedDynamoKeyValue:
    """Stable snapshot form for a key value unsafe as a Python dict key."""

    token: Any


def _dynamo_storage_token(attribute_value: Mapping[str, Any]) -> Any:
    """Return a hash-safe identity derived from a serialized DynamoDB value."""

    if set(attribute_value) == {"N"}:
        encoded = attribute_value["N"]
        number = Decimal(encoded)
        if number.is_finite():
            # Preserve DynamoDB numeric identity: 1, 1.0, and Decimal("1")
            # address the same item even though their serialized text differs.
            return ("N", number)
        # TypeSerializer accepts some signed/payload non-finite Decimal forms.
        # Their Python hash/equality behavior is unsuitable for dictionary keys.
        return ("N", encoded)
    return _freeze(attribute_value)


def _snapshot_key_value(value: Any, token: Any) -> Any:
    """Keep ordinary key values readable and canonicalize unsafe edge cases."""

    copied = defensive_snapshot(value)
    if isinstance(copied, Decimal) and not copied.is_finite():
        return _SerializedDynamoKeyValue(token)
    try:
        hash(copied)
    except TypeError:
        return _SerializedDynamoKeyValue(token)
    return copied


def _condition_parts(expression: Any) -> dict[str, Any]:
    """Extract equality/range key conditions from boto3 condition objects."""

    result: dict[str, Any] = {}

    def walk(node: Any) -> None:
        operator = getattr(node, "expression_operator", None)
        values = getattr(node, "_values", ())
        if operator == "AND":
            for child in values:
                walk(child)
            return
        if not values:
            return
        name = getattr(values[0], "name", None)
        if name is None:
            return
        if operator == "=" and len(values) == 2:
            result[name] = values[1]
        elif operator == "BETWEEN" and len(values) == 3:
            result[f"{name}__lower"] = values[1]
            result[f"{name}__upper"] = values[2]
        elif operator == ">=" and len(values) == 2:
            result[f"{name}__lower"] = values[1]
        elif operator == "<=" and len(values) == 2:
            result[f"{name}__upper"] = values[1]

    walk(expression)
    return result


class StrictDynamoTable:
    """Minimal DynamoDB table fake with serializer-backed input validation."""

    def __init__(
        self,
        *,
        key_fields: tuple[str, ...] = ("user_id", "window_min"),
        failures: FailureSchedule | None = None,
    ) -> None:
        if not key_fields or len(set(key_fields)) != len(key_fields):
            raise ValueError("key_fields must contain unique field names")
        self.key_fields = key_fields
        self.failures = failures or FailureSchedule()
        self._serializer = TypeSerializer()
        self._items: dict[tuple[tuple[str, Any], ...], dict[str, Any]] = {}
        self._key_values: dict[
            tuple[tuple[str, Any], ...], tuple[Any, ...]
        ] = {}
        self._lock = threading.RLock()

    def _serialize_mapping(
        self,
        values: Mapping[str, Any],
        name: str,
    ) -> dict[str, Any]:
        if not isinstance(values, Mapping):
            raise TypeError(f"{name} must be a mapping")
        # This is deliberately the SDK serializer, including its Decimal
        # precision and non-finite numeric acceptance behavior.
        return {
            field: self._serializer.serialize(value)
            for field, value in values.items()
        }

    def _storage_key(self, key: Mapping[str, Any]) -> tuple[tuple[str, Any], ...]:
        serialized = self._serialize_mapping(key, "Key")
        if any(field not in key for field in self.key_fields):
            missing = [field for field in self.key_fields if field not in key]
            raise ValueError(f"Key is missing fields: {', '.join(missing)}")
        return tuple(
            (field, _dynamo_storage_token(serialized[field]))
            for field in self.key_fields
        )

    def seed_item(
        self,
        item: Mapping[str, Any],
        *,
        key: Mapping[str, Any] | None = None,
    ) -> None:
        """Insert validated setup state without retaining caller references."""

        self._serialize_mapping(item, "item")
        effective_key = key or {field: item[field] for field in self.key_fields}
        storage_key = self._storage_key(effective_key)
        key_values = defensive_snapshot(
            tuple(effective_key[field] for field in self.key_fields)
        )
        with self._lock:
            self._items[storage_key] = defensive_snapshot(dict(item))
            self._key_values[storage_key] = key_values

    def get_item(self, Key: Mapping[str, Any], **_kwargs: Any) -> dict[str, Any]:
        storage_key = self._storage_key(Key)
        self.failures.raise_if_scheduled("get_item")
        with self._lock:
            item = self._items.get(storage_key)
            return {"Item": defensive_snapshot(item)} if item is not None else {}

    @staticmethod
    def _condition_matches(
        expression: str,
        item: Mapping[str, Any],
        values: Mapping[str, Any],
    ) -> bool:
        normalized = " ".join(expression.split())
        if normalized == "attribute_not_exists(max_seq)":
            return "max_seq" not in item
        if normalized == "max_seq = :expected_seq":
            return item.get("max_seq") == values[":expected_seq"]
        if "max_seq < :min_seq" in normalized and "last_event_ts <= :last_ts" in normalized:
            sequence_matches = (
                "max_seq" not in item or item["max_seq"] < values[":min_seq"]
            )
            timestamp_matches = (
                "last_event_ts" not in item
                or item["last_event_ts"] <= values[":last_ts"]
            )
            return sequence_matches and timestamp_matches
        raise NotImplementedError(f"Unsupported condition expression: {expression}")

    @staticmethod
    def _expression_sections(expression: str) -> dict[str, str]:
        matches = list(re.finditer(r"\b(SET|ADD|REMOVE|DELETE)\b", expression))
        sections: dict[str, str] = {}
        for index, match in enumerate(matches):
            start = match.end()
            end = matches[index + 1].start() if index + 1 < len(matches) else len(expression)
            sections[match.group(1)] = expression[start:end].strip()
        return sections

    def update_item(
        self,
        Key: Mapping[str, Any],
        UpdateExpression: str,
        ExpressionAttributeValues: Mapping[str, Any],
        ConditionExpression: str | None = None,
        ExpressionAttributeNames: Mapping[str, str] | None = None,
        ReturnValues: str | None = None,
        **_kwargs: Any,
    ) -> dict[str, Any]:
        # Validate every key and expression value before consuming a scheduled
        # call or constructing mutable replacement state.
        storage_key = self._storage_key(Key)
        self._serialize_mapping(
            ExpressionAttributeValues,
            "ExpressionAttributeValues",
        )
        key_values = defensive_snapshot(
            tuple(Key[field] for field in self.key_fields)
        )
        names = dict(ExpressionAttributeNames or {})
        self.failures.raise_if_scheduled("update_item")

        with self._lock:
            current = defensive_snapshot(self._items.get(storage_key, dict(Key)))
            if ConditionExpression and not self._condition_matches(
                ConditionExpression,
                current,
                ExpressionAttributeValues,
            ):
                raise client_error("ConditionalCheckFailedException", "UpdateItem")

            replacement = defensive_snapshot(current)
            sections = self._expression_sections(UpdateExpression)
            for assignment in filter(None, (part.strip() for part in sections.get("SET", "").split(","))):
                field, placeholder = (part.strip() for part in assignment.split("=", 1))
                field = names.get(field, field)
                replacement[field] = defensive_snapshot(ExpressionAttributeValues[placeholder])
            for addition in filter(None, (part.strip() for part in sections.get("ADD", "").split(","))):
                field, placeholder = addition.split(None, 1)
                field = names.get(field, field)
                value = ExpressionAttributeValues[placeholder.strip()]
                replacement[field] = replacement.get(field, 0) + value

            self._items[storage_key] = replacement
            self._key_values[storage_key] = key_values
            response: dict[str, Any] = {}
            if ReturnValues and ReturnValues != "NONE":
                response["Attributes"] = defensive_snapshot(replacement)
            return response

    def query(
        self,
        KeyConditionExpression: Any,
        Limit: int | None = None,
        **_kwargs: Any,
    ) -> dict[str, Any]:
        self.failures.raise_if_scheduled("query")
        conditions = _condition_parts(KeyConditionExpression)
        with self._lock:
            matched: list[dict[str, Any]] = []
            for item in self._items.values():
                include = True
                for name, expected in conditions.items():
                    if name.endswith("__lower"):
                        include = item.get(name.removesuffix("__lower")) >= expected
                    elif name.endswith("__upper"):
                        include = item.get(name.removesuffix("__upper")) <= expected
                    else:
                        include = item.get(name) == expected
                    if not include:
                        break
                if include:
                    matched.append(defensive_snapshot(item))
            if "window_min" in self.key_fields:
                matched.sort(key=lambda item: item.get("window_min", 0))
            if Limit is not None:
                matched = matched[:Limit]
            return {"Items": matched}

    def snapshot(self) -> dict[tuple[Any, ...], dict[str, Any]]:
        with self._lock:
            result: dict[tuple[Any, ...], dict[str, Any]] = {}
            for storage_key, item in self._items.items():
                raw_values = self._key_values[storage_key]
                display_values = tuple(
                    _snapshot_key_value(raw_value, token)
                    for raw_value, (_field, token) in zip(
                        raw_values,
                        storage_key,
                        strict=True,
                    )
                )
                snapshot_item = defensive_snapshot(item)
                for field, display_value in zip(
                    self.key_fields,
                    display_values,
                    strict=True,
                ):
                    if (
                        field in snapshot_item
                        and isinstance(display_value, _SerializedDynamoKeyValue)
                    ):
                        snapshot_item[field] = display_value
                result[display_values] = snapshot_item
            return result

    @property
    def items(self) -> dict[tuple[Any, ...], dict[str, Any]]:
        """Expose only a defensive view; callers cannot mutate stored state."""

        return self.snapshot()


def is_sqs_allowed_character(character: str) -> bool:
    """Return whether one character is in SQS_Allowed_Characters."""

    if not isinstance(character, str) or len(character) != 1:
        raise ValueError("character must contain exactly one Unicode code point")
    codepoint = ord(character)
    return (
        codepoint in (0x09, 0x0A, 0x0D)
        or 0x20 <= codepoint <= 0xD7FF
        or 0xE000 <= codepoint <= 0xFFFD
        or 0x10000 <= codepoint <= 0x10FFFF
    )


def validate_sqs_body(body: str) -> None:
    """Apply the conservative SQS character and 256 KiB body limits."""

    if not isinstance(body, str):
        raise TypeError("MessageBody must be a string")
    for index, character in enumerate(body):
        if not is_sqs_allowed_character(character):
            raise ValueError(
                f"MessageBody contains disallowed character U+{ord(character):04X} at index {index}"
            )
    body_size = len(body.encode("utf-8"))
    if body_size > MAX_SQS_BODY_BYTES:
        raise ValueError(
            f"MessageBody is {body_size} UTF-8 bytes; maximum is {MAX_SQS_BODY_BYTES}"
        )


class StrictSQSQueue:
    """In-memory SQS fake that validates a complete body before capture."""

    def __init__(self, *, failures: FailureSchedule | None = None) -> None:
        self.failures = failures or FailureSchedule()
        self._calls: list[dict[str, Any]] = []
        self._lock = threading.RLock()

    def send_message(
        self,
        QueueUrl: str = "",
        MessageBody: str = "",
        **kwargs: Any,
    ) -> dict[str, str]:
        validate_sqs_body(MessageBody)
        self.failures.raise_if_scheduled("send_message")
        with self._lock:
            message_id = f"strict-sqs-{len(self._calls) + 1:08d}"
            self._calls.append(
                defensive_snapshot(
                    {
                        "QueueUrl": QueueUrl,
                        "MessageBody": MessageBody,
                        **kwargs,
                    }
                )
            )
        return {"MessageId": message_id}

    @property
    def messages(self) -> list[str]:
        with self._lock:
            return [call["MessageBody"] for call in defensive_snapshot(self._calls)]

    @property
    def calls(self) -> list[dict[str, Any]]:
        return self.snapshot()

    def snapshot(self) -> list[dict[str, Any]]:
        with self._lock:
            return defensive_snapshot(self._calls)


# Readable aliases for property modules that describe these as in-memory fakes.
InMemoryDynamoTable = StrictDynamoTable
InMemorySQSQueue = StrictSQSQueue
StrictSqsQueue = StrictSQSQueue
