"""Hypothesis properties for the shared Prediction API input domain."""

from __future__ import annotations

import string

import pytest
from fastapi.testclient import TestClient
from hypothesis import given, strategies as st

from api import app as api_module
from shared.features import MAX_USER_ID_LENGTH, validate_user_id
from shared.model import LogisticModel

_QUERY_TIME = 1_700_000_040
_VALID_USER_ALPHABET = string.ascii_letters + string.digits + "_-:."
_MODEL = LogisticModel.from_json(api_module.DEFAULT_MODEL_PATH.read_bytes())
_CLIENT = TestClient(api_module.app)


class _FixedClock:
    def __init__(self) -> None:
        self.calls = 0

    def time(self) -> float:
        self.calls += 1
        return float(_QUERY_TIME)


class _QuerySpy:
    def __init__(self) -> None:
        self.calls: list[dict[str, object]] = []

    def query(self, **kwargs: object) -> dict[str, list[object]]:
        self.calls.append(dict(kwargs))
        return {"Items": []}


def _condition_user_id(expression: object) -> object:
    operator = getattr(expression, "expression_operator", None)
    values = getattr(expression, "_values", ())
    if operator == "=" and getattr(values[0], "name", None) == "user_id":
        return values[1]
    if operator == "AND":
        for child in values:
            user_id = _condition_user_id(child)
            if user_id is not None:
                return user_id
    return None


def _encoded_path_segment(value: str) -> str:
    # Encode every byte, including dot segments and URL delimiters, so HTTPX
    # passes the exact generated Unicode string to the path parameter.
    return "".join(f"%{byte:02X}" for byte in value.encode("utf-8"))


_REQUEST_SEGMENT_STRINGS = st.one_of(
    st.text(
        alphabet=st.characters(
            blacklist_categories=("Cs",),
            blacklist_characters="/",
        ),
        min_size=1,
        max_size=140,
    ),
    st.text(
        alphabet=_VALID_USER_ALPHABET,
        min_size=1,
        max_size=MAX_USER_ID_LENGTH,
    ),
    st.text(
        alphabet=_VALID_USER_ALPHABET,
        min_size=MAX_USER_ID_LENGTH + 1,
        max_size=MAX_USER_ID_LENGTH + 12,
    ),
)


@pytest.mark.property
@given(user_id=_REQUEST_SEGMENT_STRINGS)
def test_property_6_api_and_ingestion_share_the_user_id_domain(
    user_id: str,
) -> None:
    """Feature: pipeline-hardening, Property 6: API and ingestion share the user-ID domain.

    **Validates: Requirements 10.2, 10.9, 11.4, 11.8, 11.9**
    """

    try:
        expected_user_id = validate_user_id(user_id)
    except ValueError:
        expected_user_id = None

    table = _QuerySpy()
    clock = _FixedClock()
    api_module.app.state.services = api_module.AppServices(
        mode="aws",
        model=_MODEL,
        table=table,
        pipeline=None,
        kinesis=None,
        stream_name=None,
        clock=clock,
        public_demo=False,
    )

    response = _CLIENT.get(f"/predict/{_encoded_path_segment(user_id)}")

    if expected_user_id is None:
        assert response.status_code == 422
        assert table.calls == []
        assert clock.calls == 0
        return

    assert response.status_code == 200
    assert response.json()["user_id"] == expected_user_id
    assert len(table.calls) == 1
    assert _condition_user_id(table.calls[0]["KeyConditionExpression"]) == user_id
    assert clock.calls == 1


_UNSUPPORTED_LOOKBACKS = st.one_of(
    st.integers(max_value=4),
    st.integers(min_value=6),
)


@pytest.mark.property
@given(lookback_minutes=_UNSUPPORTED_LOOKBACKS)
def test_property_23_unsupported_lookbacks_never_query_state(
    lookback_minutes: int,
) -> None:
    """Feature: pipeline-hardening, Property 23: Unsupported lookbacks never query state.

    **Validates: Requirements 10.2, 10.9, 18.3**
    """

    table = _QuerySpy()
    clock = _FixedClock()
    api_module.app.state.services = api_module.AppServices(
        mode="aws",
        model=_MODEL,
        table=table,
        pipeline=None,
        kinesis=None,
        stream_name=None,
        clock=clock,
        public_demo=False,
    )

    response = _CLIENT.get(
        f"/predict/valid-user?lookback_minutes={lookback_minutes}"
    )

    assert response.status_code == 422
    assert table.calls == []
    assert clock.calls == 0
