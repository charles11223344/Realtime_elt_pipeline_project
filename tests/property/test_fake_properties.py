"""Hypothesis properties for serializer-backed offline service fakes."""

from __future__ import annotations

from decimal import Decimal

import pytest
from boto3.dynamodb.types import TypeSerializer
from hypothesis import example, given, strategies as st

from tests.property_helpers import (
    MAX_SQS_BODY_BYTES,
    StrictDynamoTable,
    StrictSQSQueue,
)

_SERIALIZER = TypeSerializer()
_DYNAMO_NUMBERS = st.one_of(
    st.integers(min_value=-(10**180), max_value=10**180),
    st.floats(allow_nan=True, allow_infinity=True, width=64),
    st.decimals(
        min_value=Decimal("-1E+140"),
        max_value=Decimal("1E+140"),
        allow_nan=False,
        allow_infinity=False,
    ),
    st.sampled_from(
        (
            Decimal("NaN"),
            Decimal("sNaN"),
            Decimal("-sNaN42"),
            Decimal("-NaN7"),
            Decimal("Infinity"),
            Decimal("-Infinity"),
            Decimal("1E+126"),
            Decimal("1E+127"),
            Decimal("1E-128"),
            Decimal("1E-129"),
            Decimal("9" * 38),
            Decimal("9" * 39),
        )
    ),
)


def _sdk_serializer_accepts(value: object) -> bool:
    try:
        _SERIALIZER.serialize(value)
    except Exception:
        return False
    return True


def _attempt_update(
    table: StrictDynamoTable,
    *,
    key: object,
    expression_value: object,
    field: str,
) -> bool:
    try:
        table.update_item(
            Key={"numeric_key": key},
            UpdateExpression=f"SET {field} = :value",
            ExpressionAttributeValues={":value": expression_value},
        )
    except Exception:
        return False
    return True


@pytest.mark.property
@given(key_value=_DYNAMO_NUMBERS, expression_value=_DYNAMO_NUMBERS)
@example(key_value=Decimal("sNaN"), expression_value=0)
@example(key_value=Decimal("-sNaN42"), expression_value=Decimal("-NaN7"))
@example(key_value=Decimal("-Infinity"), expression_value=Decimal("sNaN"))
@example(key_value=Decimal("9" * 38), expression_value=Decimal("1E-128"))
@example(key_value=0.5, expression_value=Decimal("NaN"))
def test_property_29_strict_dynamodb_fake_matches_sdk_numeric_acceptance(
    key_value: object,
    expression_value: object,
) -> None:
    """Feature: pipeline-hardening, Property 29: The strict DynamoDB fake matches SDK numeric acceptance.

    **Validates: Requirements 10.2, 10.4, 10.9**
    """

    table = StrictDynamoTable(key_fields=("numeric_key",))

    before_key = table.snapshot()
    key_accepted = _attempt_update(
        table,
        key=key_value,
        expression_value="accepted-key",
        field="key_probe",
    )
    assert key_accepted is _sdk_serializer_accepts(key_value)
    if key_accepted:
        assert table.snapshot() != before_key
    else:
        assert table.snapshot() == before_key

    before_expression = table.snapshot()
    expression_accepted = _attempt_update(
        table,
        key=Decimal(-1),
        expression_value=expression_value,
        field="expression_probe",
    )
    assert expression_accepted is _sdk_serializer_accepts(expression_value)
    if expression_accepted:
        assert table.snapshot() != before_expression
    else:
        assert table.snapshot() == before_expression


_ALLOWED_BOUNDARY_CHARACTERS = (
    "\t",
    "\n",
    "\r",
    " ",
    "\uD7FF",
    "\uE000",
    "\uFFFD",
    "\U00010000",
    "\U0010FFFF",
)
_DISALLOWED_BOUNDARY_CHARACTERS = (
    "\x00",
    "\x01",
    "\x08",
    "\x0b",
    "\x0c",
    "\x0e",
    "\x1f",
    "\uD800",
    "\uDFFF",
)


@st.composite
def _sqs_bodies(draw: st.DrawFn) -> str:
    mode = draw(st.sampled_from(("small", "byte-boundary", "character-boundary")))
    if mode == "small":
        return draw(
            st.text(
                alphabet=st.characters(blacklist_categories=("Cs",)),
                max_size=96,
            )
        )
    if mode == "byte-boundary":
        target_size = MAX_SQS_BODY_BYTES + draw(
            st.integers(min_value=-4, max_value=4)
        )
        character = draw(st.sampled_from(("a", "é", "界", "🙂")))
        encoded_width = len(character.encode("utf-8"))
        repetitions, remainder = divmod(target_size, encoded_width)
        return character * repetitions + "a" * remainder

    boundary = draw(
        st.sampled_from(
            _ALLOWED_BOUNDARY_CHARACTERS + _DISALLOWED_BOUNDARY_CHARACTERS
        )
    )
    prefix = draw(st.text(alphabet="abc", max_size=8))
    suffix = draw(st.text(alphabet="xyz", max_size=8))
    return prefix + boundary + suffix


def _sqs_oracle_accepts(body: str) -> bool:
    def allowed(character: str) -> bool:
        codepoint = ord(character)
        return (
            codepoint in (0x09, 0x0A, 0x0D)
            or 0x20 <= codepoint <= 0xD7FF
            or 0xE000 <= codepoint <= 0xFFFD
            or 0x10000 <= codepoint <= 0x10FFFF
        )

    if not all(allowed(character) for character in body):
        return False
    return len(body.encode("utf-8")) <= MAX_SQS_BODY_BYTES


def _attempt_send(queue: StrictSQSQueue, body: str) -> bool:
    try:
        queue.send_message(QueueUrl="local://property-queue", MessageBody=body)
    except Exception:
        return False
    return True


@pytest.mark.property
@given(body=_sqs_bodies())
@example(body="a" * MAX_SQS_BODY_BYTES)
@example(body="a" * (MAX_SQS_BODY_BYTES + 1))
@example(body="allowed-prefix\x00allowed-suffix")
def test_property_30_strict_sqs_fake_enforces_declared_message_boundary(
    body: str,
) -> None:
    """Feature: pipeline-hardening, Property 30: The strict SQS fake enforces the declared message boundary.

    **Validates: Requirements 10.2, 10.5, 10.9**
    """

    queue = StrictSQSQueue()
    queue.send_message(QueueUrl="local://property-queue", MessageBody="baseline")
    before = queue.snapshot()

    accepted = _attempt_send(queue, body)
    assert accepted is _sqs_oracle_accepts(body)

    if accepted:
        assert len(queue.snapshot()) == len(before) + 1
        assert queue.messages[-1] == body
    else:
        assert queue.snapshot() == before
