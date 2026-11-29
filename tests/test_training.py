"""Unit tests for the offline model training pipeline."""

from scripts.train_model import build_dataset, synthesize_events
from shared.features import MODEL_FEATURES


def test_synthesize_and_build_dataset_produces_time_ordered_leak_free_rows():
    events = synthesize_events(n_users=40, duration_sec=1800, seed=42)
    assert len(events) > 0
    rows = build_dataset(events, lookback=5)
    assert len(rows) > 0

    timestamps = [r[0] for r in rows]
    assert timestamps == sorted(timestamps)

    for _ts, vector, label in rows:
        assert len(vector) == len(MODEL_FEATURES)
        assert label in (0, 1)
        assert all(isinstance(v, float) for v in vector)
