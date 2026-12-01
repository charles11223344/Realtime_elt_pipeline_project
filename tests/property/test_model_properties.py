"""Hypothesis properties for bounded scoring and JSON model artifacts."""

from __future__ import annotations

import copy
import json
import math
import string
from typing import Any

import pytest
from hypothesis import given, strategies as st

from api.app import validate_model_compatibility
from shared.features import MODEL_FEATURES
from shared.model import LogisticModel

_FEATURE_COUNT = len(MODEL_FEATURES)
_FINITE_FLOAT = st.floats(
    allow_nan=False,
    allow_infinity=False,
    width=64,
)
_FINITE_VECTOR = st.lists(
    _FINITE_FLOAT,
    min_size=_FEATURE_COUNT,
    max_size=_FEATURE_COUNT,
)
_NON_FINITE = st.sampled_from((float("nan"), float("inf"), float("-inf")))


def _metadata(
    *,
    training_seed: int = 7,
    train_fraction: float = 0.8,
    train_samples: int = 100,
    test_samples: int = 25,
    test_auc: float = 0.75,
    model_version: str = "sha256:property-model",
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "feature_lookback_minutes": 5,
        "label_horizon_seconds": 600,
        "synthetic_data": True,
        "training_seed": training_seed,
        "training_config": {
            "users": 3_000,
            "duration_seconds": 7_200,
            "lookback_minutes": 5,
            "label_horizon_seconds": 600,
            "sample_every_seconds": 120,
            "train_fraction": train_fraction,
            "class_weight": "balanced",
            "calibrated": False,
        },
        "model_version": model_version,
        "test_metrics": {
            "train_samples": train_samples,
            "test_samples": test_samples,
            "test_auc": test_auc,
        },
    }


def _artifact(
    *,
    coefficients: list[float] | None = None,
    intercept: float = 0.0,
    means: list[float] | None = None,
    scales: list[float] | None = None,
    metadata: dict[str, object] | None = None,
) -> dict[str, object]:
    return {
        "feature_names": list(MODEL_FEATURES),
        "coefficients": coefficients or [0.0] * _FEATURE_COUNT,
        "intercept": intercept,
        "means": means or [0.0] * _FEATURE_COUNT,
        "scales": scales or [1.0] * _FEATURE_COUNT,
        "metadata": metadata or _metadata(),
    }


@st.composite
def _accepted_artifacts(draw: st.DrawFn) -> dict[str, object]:
    coefficients = draw(_FINITE_VECTOR)
    intercept = draw(_FINITE_FLOAT)
    means = draw(_FINITE_VECTOR)
    scales = draw(_FINITE_VECTOR)
    training_seed = draw(st.integers(min_value=0, max_value=2**31 - 1))
    train_fraction = draw(
        st.floats(
            min_value=0.000_001,
            max_value=0.999_999,
            allow_nan=False,
            allow_infinity=False,
        )
    )
    train_samples = draw(st.integers(min_value=1, max_value=10_000_000))
    test_samples = draw(st.integers(min_value=1, max_value=10_000_000))
    test_auc = draw(
        st.floats(
            min_value=0.0,
            max_value=1.0,
            allow_nan=False,
            allow_infinity=False,
        )
    )
    model_version = draw(
        st.text(
            alphabet=string.ascii_letters + string.digits + ":._-",
            min_size=1,
            max_size=80,
        )
    )
    return _artifact(
        coefficients=coefficients,
        intercept=intercept,
        means=means,
        scales=scales,
        metadata=_metadata(
            training_seed=training_seed,
            train_fraction=train_fraction,
            train_samples=train_samples,
            test_samples=test_samples,
            test_auc=test_auc,
            model_version=model_version,
        ),
    )


def _linear_score_oracle(model: LogisticModel, vector: list[float]) -> float:
    score = model.intercept
    for value, coefficient, mean, scale in zip(
        vector,
        model.coefficients,
        model.means,
        model.scales,
        strict=True,
    ):
        score += coefficient * (value - mean) / scale
    return score


def _stable_sigmoid_oracle(linear_score: float) -> float:
    if linear_score == math.inf:
        return 1.0
    if linear_score == -math.inf:
        return 0.0
    if linear_score >= 0:
        return 1.0 / (1.0 + math.exp(-linear_score))
    exponent = math.exp(linear_score)
    return exponent / (1.0 + exponent)


_POSITIVE_OVERFLOW_MODEL = LogisticModel.from_dict(
    _artifact(coefficients=[1e308, 0.0, 0.0, 0.0, 0.0, 0.0])
)
_NEGATIVE_OVERFLOW_MODEL = LogisticModel.from_dict(
    _artifact(coefficients=[-1e308, 0.0, 0.0, 0.0, 0.0, 0.0])
)
_NAN_OVERFLOW_MODEL = LogisticModel.from_dict(
    _artifact(coefficients=[1e308, -1e308, 0.0, 0.0, 0.0, 0.0])
)
_OVERFLOW_VECTOR = [1e308, 0.0, 0.0, 0.0, 0.0, 0.0]
_NAN_OVERFLOW_VECTOR = [1e308, 1e308, 0.0, 0.0, 0.0, 0.0]


@pytest.mark.property
@given(
    artifact=_accepted_artifacts(),
    vector=_FINITE_VECTOR,
    invalid_index=st.integers(min_value=0, max_value=_FEATURE_COUNT - 1),
    invalid_value=_NON_FINITE,
)
def test_property_21_model_scoring_is_bounded_or_rejects_invalid_numerics(
    artifact: dict[str, object],
    vector: list[float],
    invalid_index: int,
    invalid_value: float,
) -> None:
    """Feature: pipeline-hardening, Property 21: Model scoring is bounded or rejects invalid numerics.

    **Validates: Requirements 10.2, 10.9, 17.1, 17.2, 17.3, 17.6**
    """

    model = LogisticModel.from_dict(artifact)
    expected_linear_score = _linear_score_oracle(model, vector)
    if math.isnan(expected_linear_score):
        with pytest.raises(ValueError, match="linear score is NaN"):
            model.predict_proba(vector)
    else:
        expected_score = _stable_sigmoid_oracle(expected_linear_score)
        actual_score = model.predict_proba(vector)
        assert 0.0 <= actual_score <= 1.0
        assert actual_score == pytest.approx(
            expected_score,
            rel=1e-12,
            abs=1e-15,
        )

    invalid_vector = list(vector)
    invalid_vector[invalid_index] = invalid_value
    with pytest.raises(ValueError, match="finite number"):
        model.predict_proba(invalid_vector)

    # These finite operands exercise both overflow saturation directions and
    # the opposing-overflow NaN boundary on every generated execution.
    assert all(math.isfinite(value) for value in _OVERFLOW_VECTOR)
    assert _POSITIVE_OVERFLOW_MODEL.predict_proba(_OVERFLOW_VECTOR) == 1.0
    assert _NEGATIVE_OVERFLOW_MODEL.predict_proba(_OVERFLOW_VECTOR) == 0.0
    with pytest.raises(ValueError, match="linear score is NaN"):
        _NAN_OVERFLOW_MODEL.predict_proba(_NAN_OVERFLOW_VECTOR)


_REMOVAL_TARGETS = (
    "feature_names",
    "coefficients",
    "intercept",
    "means",
    "scales",
    "metadata",
    "metadata.schema_version",
    "metadata.training_config.users",
    "metadata.test_metrics.test_auc",
)
_MALFORMED_TARGETS = (
    "feature_names_type",
    "coefficients_type",
    "coefficients_length",
    "metadata_type",
    "synthetic_data_type",
    "training_users_nonpositive",
    "model_version_blank",
    "train_samples_nonpositive",
)
_NONFINITE_TARGETS = (
    "intercept",
    "coefficients",
    "means",
    "scales",
    "train_fraction",
    "test_auc",
)
_SERVING_MISMATCH_TARGETS = (
    "feature_names",
    "schema_version",
    "feature_lookback_minutes",
    "label_horizon_seconds",
)
_MUTATIONS = st.one_of(
    st.tuples(st.just("remove"), st.sampled_from(_REMOVAL_TARGETS), st.none()),
    st.tuples(st.just("malformed"), st.sampled_from(_MALFORMED_TARGETS), st.none()),
    st.tuples(
        st.just("nonfinite"),
        st.sampled_from(_NONFINITE_TARGETS),
        _NON_FINITE,
    ),
    st.tuples(
        st.just("serving_mismatch"),
        st.sampled_from(_SERVING_MISMATCH_TARGETS),
        st.none(),
    ),
)


def _delete_path(value: dict[str, Any], dotted_path: str) -> None:
    parts = dotted_path.split(".")
    parent: dict[str, Any] = value
    for part in parts[:-1]:
        parent = parent[part]
    del parent[parts[-1]]


def _mutate_artifact(
    source: dict[str, object], mutation: tuple[str, str, float | None]
) -> object:
    artifact: dict[str, Any] = copy.deepcopy(source)
    category, target, replacement = mutation

    if category == "remove":
        _delete_path(artifact, target)
    elif category == "malformed":
        if target == "feature_names_type":
            artifact["feature_names"] = "not-an-array"
        elif target == "coefficients_type":
            artifact["coefficients"] = {"not": "an array"}
        elif target == "coefficients_length":
            artifact["coefficients"] = list(artifact["coefficients"])[:-1]
        elif target == "metadata_type":
            artifact["metadata"] = []
        elif target == "synthetic_data_type":
            artifact["metadata"]["synthetic_data"] = "true"
        elif target == "training_users_nonpositive":
            artifact["metadata"]["training_config"]["users"] = 0
        elif target == "model_version_blank":
            artifact["metadata"]["model_version"] = "   "
        elif target == "train_samples_nonpositive":
            artifact["metadata"]["test_metrics"]["train_samples"] = 0
        else:  # pragma: no cover - strategy values are closed above.
            raise AssertionError(f"unknown malformed target {target}")
    elif category == "nonfinite":
        assert replacement is not None
        if target in {"coefficients", "means", "scales"}:
            artifact[target][0] = replacement
        elif target == "intercept":
            artifact["intercept"] = replacement
        elif target == "train_fraction":
            artifact["metadata"]["training_config"]["train_fraction"] = replacement
        elif target == "test_auc":
            artifact["metadata"]["test_metrics"]["test_auc"] = replacement
        else:  # pragma: no cover - strategy values are closed above.
            raise AssertionError(f"unknown non-finite target {target}")
    elif category == "serving_mismatch":
        if target == "feature_names":
            artifact["feature_names"] = list(reversed(MODEL_FEATURES))
        elif target == "schema_version":
            artifact["metadata"]["schema_version"] = 2
        elif target == "feature_lookback_minutes":
            artifact["metadata"]["feature_lookback_minutes"] = 4
        elif target == "label_horizon_seconds":
            artifact["metadata"]["label_horizon_seconds"] = 601
        else:  # pragma: no cover - strategy values are closed above.
            raise AssertionError(f"unknown serving mismatch target {target}")
    else:  # pragma: no cover - strategy values are closed above.
        raise AssertionError(f"unknown mutation category {category}")
    return artifact


@pytest.mark.property
@given(artifact=_accepted_artifacts(), mutation=_MUTATIONS)
def test_property_22_accepted_model_artifacts_round_trip_with_metadata(
    artifact: dict[str, object],
    mutation: tuple[str, str, float | None],
) -> None:
    """Feature: pipeline-hardening, Property 22: Accepted model artifacts round trip with metadata.

    **Validates: Requirements 10.2, 10.9, 17.4, 17.5, 18.9**
    """

    accepted = LogisticModel.from_dict(artifact)
    validate_model_compatibility(accepted)
    serialized = json.dumps(accepted.to_dict(), allow_nan=False, sort_keys=True)
    restored = LogisticModel.from_json(serialized)

    assert restored == accepted
    assert restored.metadata == accepted.metadata
    assert restored.metadata.to_dict() == accepted.metadata.to_dict()
    validate_model_compatibility(restored)

    invalid_artifact = _mutate_artifact(artifact, mutation)
    with pytest.raises(ValueError):
        LogisticModel.from_dict(invalid_artifact)
