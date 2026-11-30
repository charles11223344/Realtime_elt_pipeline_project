"""Unit tests for deterministic offline model training."""

import json
import math

from scripts.train_model import (
    build_dataset,
    load_events_jsonl,
    main,
    synthesize_events,
)
from shared.features import MODEL_FEATURES
from shared.model import LogisticModel


def test_synthesize_and_build_dataset_produces_time_ordered_leak_free_rows():
    events = synthesize_events(n_users=40, duration_sec=1800, seed=42)
    assert events
    assert all(
        isinstance(event["timestamp"], int) and event["timestamp"] > 0
        for event in events
    )

    rows = build_dataset(events, lookback=5)
    assert rows
    timestamps = [row[0] for row in rows]
    assert timestamps == sorted(timestamps)

    for timestamp, vector, label in rows:
        assert isinstance(timestamp, int) and timestamp > 0
        assert len(vector) == len(MODEL_FEATURES)
        assert label in (0, 1)
        assert all(isinstance(value, float) and math.isfinite(value) for value in vector)


def test_jsonl_loader_skips_each_invalid_category_and_keeps_valid_source_order(
    tmp_path,
):
    first = {
        "user_id": "first-user",
        "event_type": "view",
        "timestamp": 1,
        "extra": "discarded",
    }
    second = {
        "user_id": "second-user",
        "event_type": "click",
        "timestamp": 2,
    }
    over_nested = "[" * 1200 + "0" + "]" * 1200
    source = tmp_path / "events.jsonl"
    source.write_text(
        "\n".join(
            [
                "",
                json.dumps(first),
                "{malformed",
                over_nested,
                json.dumps({"user_id": "bad", "event_type": [], "timestamp": 3}),
                json.dumps({"user_id": "bad/slash", "event_type": "view", "timestamp": 4}),
                json.dumps(second),
            ]
        ),
        encoding="utf-8",
    )

    assert load_events_jsonl(source) == [
        {"user_id": "first-user", "event_type": "view", "timestamp": 1},
        second,
    ]


def _decode_first_json_document(output: str) -> dict:
    value, _end = json.JSONDecoder().raw_decode(output)
    return value


def test_repeated_training_writes_identical_metadata_rich_accepted_artifacts(
    tmp_path, capsys
):
    first_path = tmp_path / "first.json"
    second_path = tmp_path / "second.json"
    common_args = [
        "--users",
        "160",
        "--duration-sec",
        "3600",
        "--seed",
        "7",
    ]

    main([*common_args, "--output", str(first_path)])
    first_stdout = capsys.readouterr().out
    main([*common_args, "--output", str(second_path)])
    second_stdout = capsys.readouterr().out

    assert first_path.read_bytes() == second_path.read_bytes()
    first_metrics = _decode_first_json_document(first_stdout)
    second_metrics = _decode_first_json_document(second_stdout)
    assert first_metrics == second_metrics

    artifact = json.loads(first_path.read_text(encoding="utf-8"))
    model_from_dict = LogisticModel.from_dict(artifact)
    model_from_json = LogisticModel.from_json(first_path.read_bytes())
    assert model_from_json == model_from_dict

    metadata = artifact["metadata"]
    assert metadata == model_from_dict.metadata.to_dict()
    assert metadata["schema_version"] == 1
    assert metadata["feature_lookback_minutes"] == 5
    assert metadata["label_horizon_seconds"] == 600
    assert metadata["synthetic_data"] is True
    assert metadata["training_seed"] == 7
    assert metadata["model_version"].startswith("sha256:")
    assert len(metadata["model_version"]) == len("sha256:") + 64
    assert metadata["training_config"] == {
        "users": 160,
        "duration_seconds": 3600,
        "lookback_minutes": 5,
        "label_horizon_seconds": 600,
        "sample_every_seconds": 120,
        "train_fraction": 0.8,
        "class_weight": "balanced",
        "calibrated": False,
    }
    assert metadata["test_metrics"] == {
        "train_samples": first_metrics["train_samples"],
        "test_samples": first_metrics["test_samples"],
        "test_auc": first_metrics["test_auc"],
    }
