"""Hypothesis properties for pure infrastructure configuration helpers."""

from __future__ import annotations

import string

import pytest
from hypothesis import given, strategies as st

from infra.pipeline_stack import validate_alarm_email

_SAFE_ATOM = st.text(
    alphabet=string.ascii_letters + string.digits + "_-+",
    min_size=1,
    max_size=24,
)
_VALID_EMAILS = st.builds(
    lambda local, domain, suffix: f"{local}@{domain}.{suffix}",
    _SAFE_ATOM,
    _SAFE_ATOM,
    _SAFE_ATOM,
)
_EMAIL_CANDIDATES = st.one_of(
    st.text(
        alphabet=st.characters(blacklist_categories=("Cs",)),
        max_size=96,
    ),
    _VALID_EMAILS,
    st.builds(
        lambda local, whitespace, domain: (
            f"{local}{whitespace}@{domain}.example"
        ),
        _SAFE_ATOM,
        st.sampled_from((" ", "\t", "\n", "\r", "\u2003")),
        _SAFE_ATOM,
    ),
    st.builds(
        lambda local, domain: f"{local}{domain}.example",
        _SAFE_ATOM,
        _SAFE_ATOM,
    ),
    st.builds(
        lambda local, domain: f"{local}@@{domain}.example",
        _SAFE_ATOM,
        _SAFE_ATOM,
    ),
    st.builds(lambda domain: f"@{domain}.example", _SAFE_ATOM),
    st.builds(
        lambda local, domain: f"{local}@{domain}",
        _SAFE_ATOM,
        _SAFE_ATOM,
    ),
)


def _violates_alarm_email_predicates(value: str) -> bool:
    if any(character.isspace() for character in value):
        return True
    if value.count("@") != 1:
        return True
    local_part, domain = value.split("@")
    return not local_part or "." not in domain


@pytest.mark.property
@given(alarm_email=_EMAIL_CANDIDATES)
def test_property_4_alarm_email_validation_matches_declared_predicates(
    alarm_email: str,
) -> None:
    """Feature: pipeline-hardening, Property 4: Alarm-email validation matches the declared predicates.

    **Validates: Requirements 2.5, 10.2, 10.9**
    """

    if _violates_alarm_email_predicates(alarm_email):
        with pytest.raises(ValueError, match="alarm_email"):
            validate_alarm_email(alarm_email)
    else:
        assert validate_alarm_email(alarm_email) == alarm_email
