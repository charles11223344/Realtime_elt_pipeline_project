"""Hypothesis property for full-width Kinesis sequence-number padding."""

from __future__ import annotations

import string

import pytest
from hypothesis import example, given, strategies as st

from lambda_fn.lambda_function import SEQ_WIDTH, pad_seq

_ASCII_DECIMAL = st.text(
    alphabet=string.digits,
    min_size=1,
    max_size=129,
)
_INVALID_SEQUENCE = st.one_of(
    st.just(""),
    st.text(alphabet=string.digits, min_size=130, max_size=140),
    st.tuples(
        st.text(alphabet=string.digits, max_size=20),
        st.sampled_from(("+", "-", " ", "\t", "\n", ".", "a", "９", "١")),
        st.text(alphabet=string.digits, max_size=20),
    ).map("".join),
)


def _comparison(left: object, right: object) -> int:
    return (left > right) - (left < right)


@pytest.mark.property
@given(left=_ASCII_DECIMAL, right=_ASCII_DECIMAL, invalid=_INVALID_SEQUENCE)
@example(
    left="9" * 129,
    right="1" + "0" * 128,
    invalid="1" * 130,
)
def test_property_20_full_width_sequence_padding_preserves_numeric_order(
    left: str,
    right: str,
    invalid: str,
) -> None:
    """Feature: pipeline-hardening, Property 20: Full-width sequence padding preserves numeric order.

    **Validates: Requirements 10.2, 10.9, 16.1, 16.2, 16.3, 16.4, 16.5**
    """

    padded_left = pad_seq(left)
    padded_right = pad_seq(right)

    assert SEQ_WIDTH == 129
    assert len(padded_left) == SEQ_WIDTH
    assert len(padded_right) == SEQ_WIDTH
    assert padded_left.isascii() and padded_left.isdecimal()
    assert padded_right.isascii() and padded_right.isdecimal()
    assert int(padded_left) == int(left)
    assert int(padded_right) == int(right)
    assert _comparison(padded_left, padded_right) == _comparison(
        int(left), int(right)
    )

    with pytest.raises(ValueError):
        pad_seq(invalid)
