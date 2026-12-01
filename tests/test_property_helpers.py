"""Focused self-tests for strict reusable property-test fakes."""

from __future__ import annotations

import base64
import json
import os
from decimal import Decimal

import boto3
import pytest
from boto3.dynamodb.types import TypeSerializer
from botocore.exceptions import ClientError

from tests.property_helpers import (
    MAX_SQS_BODY_BYTES,
    FailureSchedule,
    StrictDynamoTable,
    StrictSQSQueue,
    build_kinesis_event,
    build_kinesis_record,
    build_raw_kinesis_record,
)


def _increment(table: StrictDynamoTable, amount: object = 1) -> None:
    table.update_item(
        Key={"user_id": "u1", "window_min": 10},
        UpdateExpression="ADD total_events :amount",
        ExpressionAttributeValues={":amount": amount},
    )


def test_kinesis_record_builders_are_deterministic_and_defensive() -> None:
    first = build_kinesis_record(
        7,
        {"timestamp": 3, "event_type": "view", "user_id": "u1"},
        partition_key="u1",
        event_source_arn="arn:aws:kinesis:us-east-1:111122223333:stream/test",
    )
    second = build_kinesis_record(
        "7",
        {"user_id": "u1", "event_type": "view", "timestamp": 3},
        partition_key="u1",
        event_source_arn="arn:aws:kinesis:us-east-1:111122223333:stream/test",
    )
    assert first == second
    decoded = base64.b64decode(first["kinesis"]["data"], validate=True)
    assert json.loads(decoded) == {
        "event_type": "view",
        "timestamp": 3,
        "user_id": "u1",
    }

    event = build_kinesis_event([first])
    first["kinesis"]["data"] = "changed"
    assert event["Records"][0]["kinesis"]["data"] != "changed"

    invalid = build_raw_kinesis_record(8, "%%%not-base64%%%")
    assert invalid["kinesis"]["data"] == "%%%not-base64%%%"


def test_failure_schedule_consumes_outcomes_in_call_order() -> None:
    schedule = FailureSchedule.fail_on_calls(
        "update_item",
        {1, 3},
        error_code="ProvisionedThroughputExceededException",
    )
    with pytest.raises(ClientError):
        schedule.raise_if_scheduled("update_item")
    schedule.raise_if_scheduled("update_item")
    with pytest.raises(ClientError):
        schedule.raise_if_scheduled("update_item")
    schedule.raise_if_scheduled("update_item")
    assert schedule.snapshot()["calls"] == {"update_item": 4}


def test_dynamo_rejects_invalid_numeric_keys_and_values_before_mutation() -> None:
    schedule = FailureSchedule()
    table = StrictDynamoTable(failures=schedule)
    _increment(table)
    before = table.snapshot()

    with pytest.raises(TypeError, match="Float types are not supported"):
        table.update_item(
            Key={"user_id": "u1", "window_min": 10},
            UpdateExpression="ADD total_events :amount",
            ExpressionAttributeValues={":amount": 0.5},
        )
    assert table.snapshot() == before
    assert schedule.snapshot()["calls"] == {"update_item": 1}

    with pytest.raises(TypeError, match="Float types are not supported"):
        table.update_item(
            Key={"user_id": "u1", "window_min": 10.5},
            UpdateExpression="ADD total_events :amount",
            ExpressionAttributeValues={":amount": 1},
        )
    assert table.snapshot() == before
    assert schedule.snapshot()["calls"] == {"update_item": 1}


def test_dynamo_snapshots_and_reads_cannot_mutate_stored_state() -> None:
    table = StrictDynamoTable()
    table.seed_item(
        {
            "user_id": "u1",
            "window_min": 10,
            "total_events": 1,
            "details": {"labels": ["original"]},
        }
    )

    snapshot = table.snapshot()
    snapshot[("u1", 10)]["details"]["labels"].append("snapshot-change")
    read = table.get_item(Key={"user_id": "u1", "window_min": 10})
    read["Item"]["details"]["labels"].append("read-change")

    stored = table.get_item(Key={"user_id": "u1", "window_min": 10})["Item"]
    assert stored["details"]["labels"] == ["original"]


def test_dynamo_uses_sdk_decimal_acceptance_for_expression_values() -> None:
    table = StrictDynamoTable()
    table.update_item(
        Key={"user_id": "u1", "window_min": Decimal(10)},
        UpdateExpression="SET ratio = :ratio ADD total_events :amount",
        ExpressionAttributeValues={
            ":ratio": Decimal("0.125"),
            ":amount": Decimal(2),
        },
    )
    item = table.get_item(Key={"user_id": "u1", "window_min": Decimal(10)})["Item"]
    assert item["ratio"] == Decimal("0.125")
    assert item["total_events"] == Decimal(2)


@pytest.mark.parametrize(
    "numeric_key",
    (
        Decimal("sNaN"),
        Decimal("-sNaN42"),
        Decimal("-NaN7"),
        Decimal("-Infinity"),
    ),
    ids=("signaling-nan", "signed-payload-snan", "signed-nan", "negative-infinity"),
)
def test_dynamo_accepts_every_sdk_serializable_nonfinite_key(
    numeric_key: Decimal,
) -> None:
    serializer = TypeSerializer()
    assert serializer.serialize(numeric_key)["N"] == str(numeric_key)

    table = StrictDynamoTable(key_fields=("numeric_key",))
    table.update_item(
        Key={"numeric_key": numeric_key},
        UpdateExpression="SET marker = :marker",
        ExpressionAttributeValues={":marker": "stored"},
    )

    item = table.get_item(Key={"numeric_key": numeric_key})["Item"]
    assert str(item["numeric_key"]) == str(numeric_key)
    assert item["marker"] == "stored"

    before = table.snapshot()
    assert before == table.snapshot()
    with pytest.raises(TypeError, match="Float types are not supported"):
        table.update_item(
            Key={"numeric_key": numeric_key},
            UpdateExpression="SET marker = :marker",
            ExpressionAttributeValues={":marker": 0.5},
        )
    assert table.snapshot() == before


def test_sqs_rejects_disallowed_or_oversized_bodies_before_capture() -> None:
    queue = StrictSQSQueue()
    queue.send_message(QueueUrl="", MessageBody="allowed\ttext\nemoji: \U0001F642")
    before = queue.snapshot()

    with pytest.raises(ValueError, match=r"U\+0000"):
        queue.send_message(QueueUrl="", MessageBody="bad\x00body")
    assert queue.snapshot() == before

    oversized = "\U0001F642" * (MAX_SQS_BODY_BYTES // 4 + 1)
    with pytest.raises(ValueError, match="maximum"):
        queue.send_message(QueueUrl="", MessageBody=oversized)
    assert queue.snapshot() == before


def test_sqs_snapshots_are_defensive_and_failures_do_not_capture() -> None:
    schedule = FailureSchedule({"send_message": ["ServiceUnavailable", None]})
    queue = StrictSQSQueue(failures=schedule)

    with pytest.raises(ClientError):
        queue.send_message(QueueUrl="", MessageBody="first")
    assert queue.messages == []

    queue.send_message(QueueUrl="", MessageBody="second", MessageAttributes={"k": {"v": "x"}})
    snapshot = queue.snapshot()
    snapshot[0]["MessageBody"] = "changed"
    snapshot[0]["MessageAttributes"]["k"]["v"] = "changed"
    assert queue.messages == ["second"]
    assert queue.calls[0]["MessageAttributes"]["k"]["v"] == "x"


def test_helpers_need_no_credentials_endpoints_clients_or_network(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("AWS_") or name.endswith("_ENDPOINT_URL"):
            monkeypatch.delenv(name, raising=False)

    def unexpected_sdk_client(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("strict fakes must not construct an AWS client or resource")

    monkeypatch.setattr(boto3, "client", unexpected_sdk_client)
    monkeypatch.setattr(boto3, "resource", unexpected_sdk_client)

    table = StrictDynamoTable()
    queue = StrictSQSQueue()
    _increment(table)
    queue.send_message(MessageBody="offline")

    assert table.snapshot()[("u1", 10)]["total_events"] == 1
    assert queue.messages == ["offline"]
