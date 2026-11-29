"""Unit tests for the dependency-free JSON logistic regression scorer."""

import json
import math
from pathlib import Path

import pytest

from shared.features import MODEL_FEATURES
from shared.model import LogisticModel


def _valid_dict(**overrides):
    base = {
        "version": "v1-test",
        "feature_names": list(MODEL_FEATURES),
        "coefficients": [0.2, 0.3, 0.1, 0.4, 0.1, -0.5],
        "intercept": -0.25,
        "means": [5.0, 2.0, 7.0, 0.3, 1.4, 60.0],
        "scales": [3.0, 1.5, 4.0, 0.4, 1.0, 50.0],
    }
    base.update(overrides)
    return base


def test_roundtrip_serialization_and_bundled_model():
    model_path = Path(__file__).resolve().parent.parent / "models" / "model.json"
    loaded = LogisticModel.from_json(model_path.read_bytes())
    assert loaded.feature_names == MODEL_FEATURES
    roundtripped = LogisticModel.from_json(json.dumps(loaded.to_dict()))
    assert roundtripped == loaded
    prob = loaded.predict_proba([5.0, 2.0, 7.0, 0.4, 1.4, 10.0])
    assert 0.0 < prob < 1.0


def test_sigmoid_stability_for_extreme_inputs():
    model = LogisticModel.from_dict(_valid_dict())
    high = model.predict_proba([1e6, 1e6, 1e6, 1e6, 1e6, 0.0])
    low = model.predict_proba([0.0, 0.0, 0.0, 0.0, 0.0, 1e9])
    assert math.isfinite(high) and high == pytest.approx(1.0)
    assert math.isfinite(low) and low == pytest.approx(0.0)


def test_rejects_feature_name_mismatch():
    with pytest.raises(ValueError, match="do not match"):
        LogisticModel.from_dict(_valid_dict(feature_names=list(reversed(MODEL_FEATURES))))


def test_rejects_mismatched_vector_lengths():
    with pytest.raises(ValueError, match="inconsistent lengths"):
        LogisticModel.from_dict(_valid_dict(coefficients=[0.1, 0.2]))


def test_rejects_non_finite_parameters():
    with pytest.raises(ValueError, match="non-finite"):
        LogisticModel.from_dict(_valid_dict(intercept=float("nan")))
    with pytest.raises(ValueError, match="non-finite"):
        LogisticModel.from_dict(_valid_dict(coefficients=[float("inf"), 0, 0, 0, 0, 0]))


def test_predict_proba_rejects_wrong_feature_count():
    model = LogisticModel.from_dict(_valid_dict())
    with pytest.raises(ValueError, match="expected 6 features"):
        model.predict_proba([1.0, 2.0])


def test_zero_scale_defaults_to_one():
    model = LogisticModel.from_dict(_valid_dict(scales=[0.0, 1.0, 1.0, 1.0, 1.0, 1.0]))
    assert model.scales[0] == 1.0
    assert 0.0 <= model.predict_proba([1.0, 1.0, 2.0, 0.5, 0.4, 30.0]) <= 1.0
