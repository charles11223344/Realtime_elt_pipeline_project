"""Unit tests for metadata-rich dependency-free model scoring."""

import copy
from dataclasses import FrozenInstanceError
import json
import math

import pytest

from shared.features import MODEL_FEATURES
from shared.model import ArtifactMetadata, LogisticModel


def _metadata(**overrides):
    metadata = {
        "schema_version": 1,
        "feature_lookback_minutes": 5,
        "label_horizon_seconds": 600,
        "synthetic_data": True,
        "training_seed": 7,
        "training_config": {
            "users": 3000,
            "duration_seconds": 7200,
            "lookback_minutes": 5,
            "label_horizon_seconds": 600,
            "sample_every_seconds": 120,
            "train_fraction": 0.8,
            "class_weight": "balanced",
            "calibrated": False,
        },
        "model_version": "sha256:test-version",
        "test_metrics": {
            "train_samples": 100,
            "test_samples": 25,
            "test_auc": 0.75,
        },
    }
    metadata.update(overrides)
    return metadata


def _valid_dict(**overrides):
    artifact = {
        "feature_names": list(MODEL_FEATURES),
        "coefficients": [0.2, 0.3, 0.1, 0.4, 0.1, -0.5],
        "intercept": -0.25,
        "means": [5.0, 2.0, 7.0, 0.3, 1.4, 60.0],
        "scales": [3.0, 1.5, 4.0, 0.4, 1.0, 50.0],
        "metadata": _metadata(),
    }
    artifact.update(overrides)
    return artifact


def test_complete_json_roundtrip_preserves_model_and_metadata():
    loaded = LogisticModel.from_dict(_valid_dict())
    serialized = json.dumps(loaded.to_dict(), allow_nan=False)
    roundtripped = LogisticModel.from_json(serialized)

    assert roundtripped == loaded
    assert roundtripped.feature_names == MODEL_FEATURES
    assert roundtripped.version == "sha256:test-version"
    assert roundtripped.metadata.training_config["sample_every_seconds"] == 120
    assert roundtripped.metadata.test_metrics == {
        "train_samples": 100,
        "test_samples": 25,
        "test_auc": 0.75,
    }


def test_metadata_is_immutable_and_defensively_copied():
    source = _metadata()
    metadata = ArtifactMetadata.from_dict(source)
    source["training_config"]["users"] = 1

    assert metadata.training_config["users"] == 3000
    with pytest.raises(TypeError):
        metadata.training_config["users"] = 1
    with pytest.raises(FrozenInstanceError):
        metadata.model_version = "changed"


@pytest.mark.parametrize(
    "mutation",
    [
        lambda artifact: artifact.pop("metadata"),
        lambda artifact: artifact["metadata"].pop("schema_version"),
        lambda artifact: artifact["metadata"].update(schema_version=2),
        lambda artifact: artifact["metadata"].update(feature_lookback_minutes=4),
        lambda artifact: artifact["metadata"].update(label_horizon_seconds=601),
        lambda artifact: artifact["metadata"].update(synthetic_data="true"),
        lambda artifact: artifact["metadata"].update(training_seed=True),
        lambda artifact: artifact["metadata"].update(model_version="   "),
        lambda artifact: artifact["metadata"]["training_config"].pop("users"),
        lambda artifact: artifact["metadata"]["training_config"].update(
            lookback_minutes=4
        ),
        lambda artifact: artifact["metadata"]["training_config"].update(
            class_weight="none"
        ),
        lambda artifact: artifact["metadata"]["training_config"].update(
            calibrated=True
        ),
        lambda artifact: artifact["metadata"]["test_metrics"].update(
            test_auc=float("nan")
        ),
        lambda artifact: artifact["metadata"]["test_metrics"].pop("test_samples"),
    ],
)
def test_missing_or_malformed_metadata_is_rejected(mutation):
    artifact = copy.deepcopy(_valid_dict())
    mutation(artifact)
    with pytest.raises(ValueError):
        LogisticModel.from_dict(artifact)


def test_rejects_feature_name_mismatch_and_inconsistent_dimensions():
    with pytest.raises(ValueError, match="do not match"):
        LogisticModel.from_dict(
            _valid_dict(feature_names=list(reversed(MODEL_FEATURES)))
        )
    with pytest.raises(ValueError, match="inconsistent lengths"):
        LogisticModel.from_dict(_valid_dict(coefficients=[0.1, 0.2]))


@pytest.mark.parametrize(
    "field, invalid",
    [
        ("intercept", float("nan")),
        ("intercept", float("inf")),
        ("intercept", "not-a-number"),
        ("intercept", []),
        ("coefficients", [float("inf"), 0, 0, 0, 0, 0]),
        ("means", [0, 0, 0, 0, 0, "bad"]),
    ],
)
def test_non_finite_and_unconvertible_parameters_raise_value_error(field, invalid):
    with pytest.raises(ValueError):
        LogisticModel.from_dict(_valid_dict(**{field: invalid}))


def test_missing_numeric_field_is_normalized_to_value_error():
    artifact = _valid_dict()
    artifact.pop("intercept")
    with pytest.raises(ValueError, match="missing required field intercept"):
        LogisticModel.from_dict(artifact)


def test_predict_proba_rejects_wrong_count_conversion_failures_and_non_finite_inputs():
    model = LogisticModel.from_dict(_valid_dict())
    with pytest.raises(ValueError, match="expected 6 features"):
        model.predict_proba([1.0, 2.0])
    with pytest.raises(ValueError, match="finite number"):
        model.predict_proba([1, 2, 3, 4, 5, "bad"])
    for invalid in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError, match="finite number"):
            model.predict_proba([invalid, 0, 0, 0, 0, 0])


def test_finite_arithmetic_overflow_saturates_to_exact_bounds():
    positive = LogisticModel.from_dict(
        _valid_dict(
            coefficients=[1e308, 0, 0, 0, 0, 0],
            intercept=0,
            means=[0, 0, 0, 0, 0, 0],
            scales=[1, 1, 1, 1, 1, 1],
        )
    )
    negative = LogisticModel.from_dict(
        _valid_dict(
            coefficients=[-1e308, 0, 0, 0, 0, 0],
            intercept=0,
            means=[0, 0, 0, 0, 0, 0],
            scales=[1, 1, 1, 1, 1, 1],
        )
    )

    assert positive.predict_proba([1e308, 0, 0, 0, 0, 0]) == 1.0
    assert negative.predict_proba([1e308, 0, 0, 0, 0, 0]) == 0.0


def test_nan_linear_score_from_opposing_overflows_is_rejected():
    model = LogisticModel.from_dict(
        _valid_dict(
            coefficients=[1e308, -1e308, 0, 0, 0, 0],
            intercept=0,
            means=[0, 0, 0, 0, 0, 0],
            scales=[1, 1, 1, 1, 1, 1],
        )
    )
    with pytest.raises(ValueError, match="linear score is NaN"):
        model.predict_proba([1e308, 1e308, 0, 0, 0, 0])


def test_stable_sigmoid_and_zero_scale_normalization():
    model = LogisticModel.from_dict(
        _valid_dict(scales=[0.0, 1.0, 1.0, 1.0, 1.0, 1.0])
    )
    assert model.scales[0] == 1.0
    high = model.predict_proba([1e6, 1e6, 1e6, 1e6, 1e6, 0.0])
    low = model.predict_proba([0.0, 0.0, 0.0, 0.0, 0.0, 1e9])
    assert math.isfinite(high) and high == pytest.approx(1.0)
    assert math.isfinite(low) and low == pytest.approx(0.0)


def test_from_json_rejects_malformed_input_with_value_error():
    with pytest.raises(ValueError, match="valid JSON"):
        LogisticModel.from_json("{")
