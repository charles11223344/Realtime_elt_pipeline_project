"""Hypothesis properties for event validation and JSONL isolation."""

from __future__ import annotations

import json
import re
import string
from typing import Any

import pytest
from hypothesis import given, strategies as st

from scripts.train_model import _load_jsonl_lines
from shared.features import validate_event

_REQUIRED_EVENT_FIELDS = ("user_id", "event_type", "timestamp")
_VALID_EVENT_TYPES = frozenset({"view", "click", "purchase"})
_MAX_TIMESTAMP = 253_402_300_799
_USER_ID_ORACLE = re.compile(r"^[A-Za-z0-9_\-:.]+$")
_VALID_USER_ALPHABET = string.ascii_letters + string.digits + "_-:."
_JSON_TEXT = st.text(
    alphabet=st.characters(blacklist_categories=("Cs",)),
    max_size=140,
)
_JSON_SCALARS = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-(10**15), max_value=10**15),
    st.floats(
        allow_nan=False,
        allow_infinity=False,
        width=64,
    ),
    _JSON_TEXT,
)
_JSON_VALUES = st.recursive(
    _JSON_SCALARS,
    lambda children: st.one_of(
        st.lists(children, max_size=6),
        st.dictionaries(_JSON_TEXT, children, max_size=6),
    ),
    max_leaves=24,
)
_VALID_USER_IDS = st.text(
    alphabet=_VALID_USER_ALPHABET,
    min_size=1,
    max_size=128,
)
_VALID_TIMESTAMPS = st.integers(min_value=1, max_value=_MAX_TIMESTAMP)


def _event_oracle(value: object) -> dict[str, object] | None:
    """Independently classify JSON values using the specified event domain."""

    if not isinstance(value, dict):
        return None

    user_id = value.get("user_id")
    if (
        not isinstance(user_id, str)
        or not 1 <= len(user_id) <= 128
        or _USER_ID_ORACLE.fullmatch(user_id) is None
    ):
        return None

    event_type = value.get("event_type")
    if not isinstance(event_type, str) or event_type not in _VALID_EVENT_TYPES:
        return None

    timestamp = value.get("timestamp")
    if (
        isinstance(timestamp, bool)
        or not isinstance(timestamp, int)
        or not 1 <= timestamp <= _MAX_TIMESTAMP
    ):
        return None

    return {
        "user_id": user_id,
        "event_type": event_type,
        "timestamp": timestamp,
    }


@st.composite
def _event_shaped_json(draw: st.DrawFn) -> dict[str, Any]:
    value = draw(
        st.dictionaries(
            st.sampled_from(("extra", "nested", "ignored")),
            _JSON_VALUES,
            max_size=3,
        )
    )
    for field in _REQUIRED_EVENT_FIELDS:
        if draw(st.booleans()):
            value[field] = draw(_JSON_VALUES)
    return value


@st.composite
def _accepted_event_json(draw: st.DrawFn) -> dict[str, Any]:
    value = draw(
        st.dictionaries(
            st.sampled_from(("extra", "nested", "ignored")),
            _JSON_VALUES,
            max_size=3,
        )
    )
    value.update(
        {
            "user_id": draw(_VALID_USER_IDS),
            "event_type": draw(st.sampled_from(tuple(sorted(_VALID_EVENT_TYPES)))),
            "timestamp": draw(_VALID_TIMESTAMPS),
        }
    )
    return value


_EVENT_INPUTS = st.one_of(
    _JSON_VALUES,
    _event_shaped_json(),
    _accepted_event_json(),
)


@pytest.mark.property
@given(value=_EVENT_INPUTS)
def test_property_5_event_validation_is_total_exact_and_idempotent(
    value: object,
) -> None:
    """Feature: pipeline-hardening, Property 5: Event validation is total, exact, and idempotent.

    **Validates: Requirements 10.2, 10.9, 11.1, 11.2, 11.3, 11.4, 11.5, 11.6**
    """

    expected = _event_oracle(value)
    if expected is None:
        with pytest.raises(ValueError):
            validate_event(value)
        return

    normalized = validate_event(value)
    assert normalized == expected
    assert tuple(normalized) == _REQUIRED_EVENT_FIELDS
    assert validate_event(normalized) == normalized


@st.composite
def _valid_jsonl_case(draw: st.DrawFn) -> tuple[str, dict[str, object] | None]:
    expected = {
        "user_id": draw(_VALID_USER_IDS),
        "event_type": draw(st.sampled_from(tuple(sorted(_VALID_EVENT_TYPES)))),
        "timestamp": draw(_VALID_TIMESTAMPS),
    }
    source = {
        **expected,
        "ignored": draw(_JSON_VALUES),
    }
    return json.dumps(source, ensure_ascii=True), expected


_SCHEMA_INVALID_VALUES = st.one_of(
    st.none(),
    st.lists(_JSON_VALUES, max_size=4),
    st.fixed_dictionaries(
        {
            "user_id": st.just("invalid/slash"),
            "event_type": st.just("view"),
            "timestamp": _VALID_TIMESTAMPS,
        }
    ),
    st.fixed_dictionaries(
        {
            "user_id": _VALID_USER_IDS,
            "event_type": st.one_of(
                st.just("scroll"),
                st.lists(_JSON_VALUES, max_size=2),
                st.dictionaries(_JSON_TEXT, _JSON_VALUES, max_size=2),
            ),
            "timestamp": _VALID_TIMESTAMPS,
        }
    ),
    st.fixed_dictionaries(
        {
            "user_id": _VALID_USER_IDS,
            "event_type": st.sampled_from(tuple(sorted(_VALID_EVENT_TYPES))),
            "timestamp": st.one_of(
                st.none(),
                st.booleans(),
                st.integers(max_value=0),
                st.integers(min_value=_MAX_TIMESTAMP + 1, max_value=10**15),
                st.floats(
                    allow_nan=False,
                    allow_infinity=False,
                    exclude_min=True,
                    min_value=0.0,
                    max_value=1.0,
                ),
                _JSON_TEXT,
            ),
        }
    ),
)


@st.composite
def _schema_invalid_jsonl_case(
    draw: st.DrawFn,
) -> tuple[str, dict[str, object] | None]:
    value = draw(_SCHEMA_INVALID_VALUES)
    assert _event_oracle(value) is None
    return json.dumps(value, ensure_ascii=True), None


_BLANK_JSONL_CASES = st.sampled_from(("", " ", "\t", "\r", "  \t  ")).map(
    lambda line: (line, None)
)
_MALFORMED_JSONL_CASES = st.sampled_from(
    ("{", "[1,", "not-json", '"unterminated', "}")
).map(lambda line: (line, None))
_OVER_NESTED_JSONL_CASE = st.just(
    ("[" * 1_200 + "0" + "]" * 1_200, None)
)
_ANY_JSONL_CASE = st.one_of(
    _BLANK_JSONL_CASES,
    _MALFORMED_JSONL_CASES,
    _OVER_NESTED_JSONL_CASE,
    _schema_invalid_jsonl_case(),
    _valid_jsonl_case(),
)


@st.composite
def _jsonl_mixtures(
    draw: st.DrawFn,
) -> list[tuple[str, dict[str, object] | None]]:
    required = [
        draw(_BLANK_JSONL_CASES),
        draw(_MALFORMED_JSONL_CASES),
        draw(_OVER_NESTED_JSONL_CASE),
        draw(_schema_invalid_jsonl_case()),
        draw(_valid_jsonl_case()),
    ]
    cases = list(draw(st.permutations(required)))
    for extra in draw(st.lists(_ANY_JSONL_CASE, max_size=6)):
        insertion_index = draw(st.integers(min_value=0, max_value=len(cases)))
        cases.insert(insertion_index, extra)

    # Every invalid category precedes at least one valid line. This makes an
    # accidental stop-on-error observable regardless of the generated order.
    cases.append(draw(_valid_jsonl_case()))
    return cases


@pytest.mark.property
@given(cases=_jsonl_mixtures())
def test_property_7_invalid_training_lines_do_not_stop_later_lines(
    cases: list[tuple[str, dict[str, object] | None]],
) -> None:
    """Feature: pipeline-hardening, Property 7: Invalid training lines do not stop later lines.

    **Validates: Requirements 10.2, 10.9, 11.7**
    """

    lines = [line for line, _expected in cases]
    expected = [
        value
        for _line, value in cases
        if value is not None
    ]

    assert _load_jsonl_lines(lines) == expected
