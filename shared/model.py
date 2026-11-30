"""Dependency-free scoring for metadata-rich JSON logistic-model artifacts."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from shared.features import FIXED_LOOKBACK_MINUTES, MODEL_FEATURES

ARTIFACT_SCHEMA_VERSION = 1
LABEL_HORIZON_SECONDS = 600
TRAINING_CONFIG_FIELDS = frozenset(
    {
        "users",
        "duration_seconds",
        "lookback_minutes",
        "label_horizon_seconds",
        "sample_every_seconds",
        "train_fraction",
        "class_weight",
        "calibrated",
    }
)
TEST_METRIC_FIELDS = frozenset({"train_samples", "test_samples", "test_auc"})
METADATA_FIELDS = frozenset(
    {
        "schema_version",
        "feature_lookback_minutes",
        "label_horizon_seconds",
        "synthetic_data",
        "training_seed",
        "training_config",
        "model_version",
        "test_metrics",
    }
)


def _mapping(value: object, name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{name} must be an object")
    return value


def _required(mapping: Mapping[str, Any], name: str, context: str) -> Any:
    try:
        return mapping[name]
    except KeyError as exc:
        raise ValueError(f"{context} is missing required field {name}") from exc


def _require_exact_fields(
    mapping: Mapping[str, Any], expected: frozenset[str], context: str
) -> None:
    actual = set(mapping)
    if actual != expected:
        missing = sorted(expected - actual)
        unexpected = sorted(actual - expected)
        details = []
        if missing:
            details.append(f"missing {missing}")
        if unexpected:
            details.append(f"unexpected {unexpected}")
        raise ValueError(f"{context} fields are invalid: {', '.join(details)}")


def _integer(value: object, name: str, *, positive: bool = False) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer")
    if positive and value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


def _finite_float(value: object, name: str) -> float:
    if isinstance(value, bool):
        raise ValueError(f"{name} must be a finite number")
    try:
        numeric = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{name} must be a finite number") from exc
    if not math.isfinite(numeric):
        raise ValueError(f"{name} must be a finite number")
    return numeric


def _boolean(value: object, name: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{name} must be a Boolean")
    return value


def _text(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value


@dataclass(frozen=True)
class ArtifactMetadata:
    """Immutable, validated metadata required by every accepted artifact."""

    schema_version: int
    feature_lookback_minutes: int
    label_horizon_seconds: int
    synthetic_data: bool
    training_seed: int
    training_config: Mapping[str, object]
    model_version: str
    test_metrics: Mapping[str, int | float]

    def __post_init__(self) -> None:
        # Copy before wrapping so caller-held dictionaries cannot mutate metadata.
        object.__setattr__(
            self, "training_config", MappingProxyType(dict(self.training_config))
        )
        object.__setattr__(self, "test_metrics", MappingProxyType(dict(self.test_metrics)))

    @classmethod
    def from_dict(cls, value: object) -> "ArtifactMetadata":
        metadata = _mapping(value, "metadata")
        _require_exact_fields(metadata, METADATA_FIELDS, "metadata")

        schema_version = _integer(
            _required(metadata, "schema_version", "metadata"),
            "metadata.schema_version",
        )
        if schema_version != ARTIFACT_SCHEMA_VERSION:
            raise ValueError(
                f"metadata.schema_version must be {ARTIFACT_SCHEMA_VERSION}"
            )

        feature_lookback = _integer(
            _required(metadata, "feature_lookback_minutes", "metadata"),
            "metadata.feature_lookback_minutes",
        )
        if feature_lookback != FIXED_LOOKBACK_MINUTES:
            raise ValueError(
                f"metadata.feature_lookback_minutes must be {FIXED_LOOKBACK_MINUTES}"
            )

        label_horizon = _integer(
            _required(metadata, "label_horizon_seconds", "metadata"),
            "metadata.label_horizon_seconds",
        )
        if label_horizon != LABEL_HORIZON_SECONDS:
            raise ValueError(
                f"metadata.label_horizon_seconds must be {LABEL_HORIZON_SECONDS}"
            )

        synthetic_data = _boolean(
            _required(metadata, "synthetic_data", "metadata"),
            "metadata.synthetic_data",
        )
        training_seed = _integer(
            _required(metadata, "training_seed", "metadata"),
            "metadata.training_seed",
        )
        model_version = _text(
            _required(metadata, "model_version", "metadata"),
            "metadata.model_version",
        )

        config = _mapping(
            _required(metadata, "training_config", "metadata"),
            "metadata.training_config",
        )
        _require_exact_fields(config, TRAINING_CONFIG_FIELDS, "metadata.training_config")
        normalized_config: dict[str, object] = {
            "users": _integer(
                _required(config, "users", "training_config"),
                "metadata.training_config.users",
                positive=True,
            ),
            "duration_seconds": _integer(
                _required(config, "duration_seconds", "training_config"),
                "metadata.training_config.duration_seconds",
                positive=True,
            ),
            "lookback_minutes": _integer(
                _required(config, "lookback_minutes", "training_config"),
                "metadata.training_config.lookback_minutes",
                positive=True,
            ),
            "label_horizon_seconds": _integer(
                _required(config, "label_horizon_seconds", "training_config"),
                "metadata.training_config.label_horizon_seconds",
                positive=True,
            ),
            "sample_every_seconds": _integer(
                _required(config, "sample_every_seconds", "training_config"),
                "metadata.training_config.sample_every_seconds",
                positive=True,
            ),
            "train_fraction": _finite_float(
                _required(config, "train_fraction", "training_config"),
                "metadata.training_config.train_fraction",
            ),
            "class_weight": _text(
                _required(config, "class_weight", "training_config"),
                "metadata.training_config.class_weight",
            ),
            "calibrated": _boolean(
                _required(config, "calibrated", "training_config"),
                "metadata.training_config.calibrated",
            ),
        }
        if normalized_config["lookback_minutes"] != feature_lookback:
            raise ValueError("training lookback does not match artifact metadata")
        if normalized_config["label_horizon_seconds"] != label_horizon:
            raise ValueError("training label horizon does not match artifact metadata")
        if not 0.0 < normalized_config["train_fraction"] < 1.0:
            raise ValueError("metadata.training_config.train_fraction must be between 0 and 1")
        if normalized_config["class_weight"] != "balanced":
            raise ValueError("metadata.training_config.class_weight must be balanced")
        if normalized_config["calibrated"] is not False:
            raise ValueError("metadata.training_config.calibrated must be false")

        metrics = _mapping(
            _required(metadata, "test_metrics", "metadata"),
            "metadata.test_metrics",
        )
        _require_exact_fields(metrics, TEST_METRIC_FIELDS, "metadata.test_metrics")
        normalized_metrics: dict[str, int | float] = {
            "train_samples": _integer(
                _required(metrics, "train_samples", "test_metrics"),
                "metadata.test_metrics.train_samples",
                positive=True,
            ),
            "test_samples": _integer(
                _required(metrics, "test_samples", "test_metrics"),
                "metadata.test_metrics.test_samples",
                positive=True,
            ),
            "test_auc": _finite_float(
                _required(metrics, "test_auc", "test_metrics"),
                "metadata.test_metrics.test_auc",
            ),
        }
        if not 0.0 <= normalized_metrics["test_auc"] <= 1.0:
            raise ValueError("metadata.test_metrics.test_auc must be between 0 and 1")

        return cls(
            schema_version=schema_version,
            feature_lookback_minutes=feature_lookback,
            label_horizon_seconds=label_horizon,
            synthetic_data=synthetic_data,
            training_seed=training_seed,
            training_config=normalized_config,
            model_version=model_version,
            test_metrics=normalized_metrics,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "feature_lookback_minutes": self.feature_lookback_minutes,
            "label_horizon_seconds": self.label_horizon_seconds,
            "synthetic_data": self.synthetic_data,
            "training_seed": self.training_seed,
            "training_config": dict(self.training_config),
            "model_version": self.model_version,
            "test_metrics": dict(self.test_metrics),
        }


def _numeric_vector(value: object, name: str) -> tuple[float, ...]:
    if isinstance(value, (str, bytes, bytearray, Mapping)) or not isinstance(
        value, Sequence
    ):
        raise ValueError(f"{name} must be an array")
    return tuple(_finite_float(item, f"{name}[{index}]") for index, item in enumerate(value))


@dataclass(frozen=True)
class LogisticModel:
    feature_names: tuple[str, ...]
    coefficients: tuple[float, ...]
    intercept: float
    means: tuple[float, ...]
    scales: tuple[float, ...]
    metadata: ArtifactMetadata

    @property
    def version(self) -> str:
        """Compatibility alias for callers that display the model version."""
        return self.metadata.model_version

    @classmethod
    def from_dict(cls, value: object) -> "LogisticModel":
        data = _mapping(value, "model artifact")

        raw_names = _required(data, "feature_names", "model artifact")
        if isinstance(raw_names, (str, bytes, bytearray, Mapping)) or not isinstance(
            raw_names, Sequence
        ):
            raise ValueError("feature_names must be an array")
        if not all(isinstance(name, str) for name in raw_names):
            raise ValueError("feature_names must contain only strings")
        names = tuple(raw_names)
        if names != MODEL_FEATURES:
            raise ValueError(
                f"model features {names} do not match serving features {MODEL_FEATURES}"
            )

        coefficients = _numeric_vector(
            _required(data, "coefficients", "model artifact"), "coefficients"
        )
        means = _numeric_vector(_required(data, "means", "model artifact"), "means")
        raw_scales = _numeric_vector(
            _required(data, "scales", "model artifact"), "scales"
        )
        scales = tuple(scale or 1.0 for scale in raw_scales)
        intercept = _finite_float(
            _required(data, "intercept", "model artifact"), "intercept"
        )
        metadata = ArtifactMetadata.from_dict(
            _required(data, "metadata", "model artifact")
        )

        if not (
            len(coefficients) == len(means) == len(scales) == len(MODEL_FEATURES)
        ):
            raise ValueError("model artifact vectors have inconsistent lengths")

        return cls(
            feature_names=names,
            coefficients=coefficients,
            intercept=intercept,
            means=means,
            scales=scales,
            metadata=metadata,
        )

    @classmethod
    def from_json(cls, raw: str | bytes | bytearray) -> "LogisticModel":
        try:
            value = json.loads(raw)
        except (TypeError, ValueError, UnicodeError) as exc:
            raise ValueError("model artifact must be valid JSON") from exc
        return cls.from_dict(value)

    def to_dict(self) -> dict[str, object]:
        return {
            "feature_names": list(self.feature_names),
            "coefficients": list(self.coefficients),
            "intercept": self.intercept,
            "means": list(self.means),
            "scales": list(self.scales),
            "metadata": self.metadata.to_dict(),
        }

    def predict_proba(self, vector: Sequence[float]) -> float:
        if len(vector) != len(self.coefficients):
            raise ValueError(
                f"expected {len(self.coefficients)} features, got {len(vector)}"
            )

        converted = tuple(
            _finite_float(value, f"model input[{index}]")
            for index, value in enumerate(vector)
        )
        linear_score = self.intercept
        for value, coefficient, mean, scale in zip(
            converted, self.coefficients, self.means, self.scales
        ):
            linear_score += coefficient * (value - mean) / scale

        if math.isnan(linear_score):
            raise ValueError("linear score is NaN")
        if linear_score == math.inf:
            return 1.0
        if linear_score == -math.inf:
            return 0.0

        # Numerically stable sigmoid for every finite score.
        if linear_score >= 0:
            return 1.0 / (1.0 + math.exp(-linear_score))
        exponent = math.exp(linear_score)
        return exponent / (1.0 + exponent)
