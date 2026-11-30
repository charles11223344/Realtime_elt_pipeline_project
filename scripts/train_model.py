"""Train a deterministic first-purchase conversion model with a time split.

Features are produced by the same ``shared.features`` code used by ingestion and
serving. Artifacts are plain metadata-rich JSON and contain no executable data.

Usage:
    python scripts/train_model.py                       # synthetic data -> models/model.json
    python scripts/train_model.py --events events.jsonl # events, one JSON object per line
    python scripts/train_model.py --s3-uri s3://bucket/models/model.json
"""

from __future__ import annotations

import argparse
from bisect import bisect_left, bisect_right
from collections import defaultdict
import hashlib
from collections.abc import Iterable, Sequence
import json
from pathlib import Path
import random
import sys
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import numpy as np  # noqa: E402
from sklearn.linear_model import LogisticRegression  # noqa: E402
from sklearn.metrics import roc_auc_score  # noqa: E402

from shared.features import (  # noqa: E402
    BUCKET_SECONDS,
    FIXED_LOOKBACK_MINUTES,
    MODEL_FEATURES,
    aggregate_batch_by_bucket,
    build_sliding_window_features,
    get_query_start_minute,
    to_model_input,
    validate_event,
)
from shared.model import (  # noqa: E402
    ARTIFACT_SCHEMA_VERSION,
    LABEL_HORIZON_SECONDS,
    LogisticModel,
)

DEFAULT_USERS = 3000
DEFAULT_DURATION_SECONDS = 7200
DEFAULT_SEED = 7
DEFAULT_TRAIN_FRACTION = 0.8
SAMPLE_EVERY_SECONDS = 120
# Compatibility names retained for existing imports and documentation.
LABEL_HORIZON_SEC = LABEL_HORIZON_SECONDS
SAMPLE_EVERY_SEC = SAMPLE_EVERY_SECONDS
CLASS_WEIGHT = "balanced"
CALIBRATED = False


def synthesize_events(n_users: int, duration_sec: int, seed: int) -> list[dict]:
    """Create deterministic synthetic events with positive epoch-second timestamps."""
    rng = random.Random(seed)
    start = 1_700_000_000
    events = []
    for user_index in range(n_users):
        intent = rng.betavariate(1.2, 6)
        rate = 0.005 + 0.15 * intent
        timestamp = start + rng.uniform(0, duration_sec * 0.3)
        while timestamp < start + duration_sec:
            timestamp += rng.expovariate(rate)
            draw = rng.random()
            if draw < 0.001 + 0.08 * intent * intent:
                event_type = "purchase"
            elif draw < 0.15 + 0.45 * intent:
                event_type = "click"
            else:
                event_type = "view"
            events.append(
                {
                    "user_id": f"user-{user_index}",
                    "event_type": event_type,
                    "timestamp": max(1, int(timestamp)),
                }
            )
    return events


def _load_jsonl_lines(lines: Iterable[str]) -> list[dict]:
    events: list[dict] = []
    for line in lines:
        if not line.strip():
            continue
        try:
            parsed = json.loads(line)
            events.append(validate_event(parsed))
        except (ValueError, RecursionError):
            # Parsing, parser over-nesting, and schema failures are isolated to
            # one source line so later valid lines retain source order.
            continue
    return events


def load_events_jsonl(path: str | Path) -> list[dict]:
    """Load normalized valid events from JSONL, skipping bad lines in place."""
    return _load_jsonl_lines(Path(path).read_text(encoding="utf-8").splitlines())


def build_dataset(
    events: list[dict],
    lookback: int,
    *,
    sample_every_seconds: int = SAMPLE_EVERY_SECONDS,
    label_horizon_seconds: int = LABEL_HORIZON_SECONDS,
):
    by_user: dict[str, list[dict]] = defaultdict(list)
    for event in events:
        by_user[event["user_id"]].append(event)

    rows = []
    for user_events in by_user.values():
        user_events.sort(key=lambda event: event["timestamp"])
        timestamps = [event["timestamp"] for event in user_events]
        first_purchase = next(
            (
                event["timestamp"]
                for event in user_events
                if event["event_type"] == "purchase"
            ),
            None,
        )
        first_timestamp, last_timestamp = timestamps[0], timestamps[-1]
        for now in range(
            first_timestamp + BUCKET_SECONDS,
            last_timestamp,
            sample_every_seconds,
        ):
            if first_purchase is not None and now >= first_purchase:
                break

            # Include the same complete minute buckets queried at serving time.
            first_bucket_second = get_query_start_minute(now, lookback) * BUCKET_SECONDS
            lower_index = bisect_left(timestamps, first_bucket_second)
            upper_index = bisect_right(timestamps, now)
            seen = [
                (str(index), user_events[index])
                for index in range(lower_index, upper_index)
            ]
            buckets = list(aggregate_batch_by_bucket(seen).values())
            for bucket in buckets:
                bucket["updated_at_ms"] = bucket["last_event_ts"] * 1000
            features = build_sliding_window_features(buckets, now, lookback)
            label = int(
                first_purchase is not None
                and now < first_purchase <= now + label_horizon_seconds
            )
            rows.append((now, to_model_input(features, lookback), label))

    rows.sort(key=lambda row: row[0])
    return rows


def _training_configuration(
    *,
    users: int,
    duration_seconds: int,
    lookback_minutes: int,
    train_fraction: float,
) -> dict[str, object]:
    return {
        "users": users,
        "duration_seconds": duration_seconds,
        "lookback_minutes": lookback_minutes,
        "label_horizon_seconds": LABEL_HORIZON_SECONDS,
        "sample_every_seconds": SAMPLE_EVERY_SECONDS,
        "train_fraction": train_fraction,
        "class_weight": CLASS_WEIGHT,
        "calibrated": CALIBRATED,
    }


def _metadata(
    *,
    synthetic_data: bool,
    training_seed: int,
    training_config: dict[str, object],
    model_version: str,
    test_metrics: dict[str, int | float],
) -> dict[str, object]:
    return {
        "schema_version": ARTIFACT_SCHEMA_VERSION,
        "feature_lookback_minutes": FIXED_LOOKBACK_MINUTES,
        "label_horizon_seconds": LABEL_HORIZON_SECONDS,
        "synthetic_data": synthetic_data,
        "training_seed": training_seed,
        "training_config": training_config,
        "model_version": model_version,
        "test_metrics": test_metrics,
    }


def _artifact_values(
    *,
    coefficients: Sequence[float],
    intercept: float,
    means: Sequence[float],
    scales: Sequence[float],
    metadata: dict[str, object],
) -> dict[str, object]:
    return {
        "feature_names": list(MODEL_FEATURES),
        "coefficients": [float(value) for value in coefficients],
        "intercept": float(intercept),
        "means": [float(value) for value in means],
        "scales": [float(value) for value in scales],
        "metadata": metadata,
    }


def _content_model_version(unsigned_artifact: dict[str, object]) -> str:
    canonical = json.dumps(
        unsigned_artifact,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")
    return f"sha256:{hashlib.sha256(canonical).hexdigest()}"


def _train_model(
    events: list[dict],
    *,
    synthetic_data: bool,
    training_seed: int,
    training_config: dict[str, object],
) -> tuple[LogisticModel, dict[str, int | float]]:
    lookback = int(training_config["lookback_minutes"])
    train_fraction = float(training_config["train_fraction"])
    rows = build_dataset(
        events,
        lookback,
        sample_every_seconds=int(training_config["sample_every_seconds"]),
        label_horizon_seconds=int(training_config["label_horizon_seconds"]),
    )
    split_index = int(len(rows) * train_fraction)
    if split_index == 0 or split_index == len(rows):
        raise SystemExit("Not enough samples for a time-based split")
    split_timestamp = rows[split_index][0]
    train = [row for row in rows if row[0] < split_timestamp]
    test = [row for row in rows if row[0] >= split_timestamp]
    if not train or not test:
        raise SystemExit("Time-based split produced an empty train or test set")

    x_train = np.array([row[1] for row in train])
    y_train = np.array([row[2] for row in train])
    x_test = np.array([row[1] for row in test])
    y_test = np.array([row[2] for row in test])
    if len(set(y_train.tolist())) < 2:
        raise SystemExit("Training split must contain both positive and negative labels")
    if len(set(y_test.tolist())) < 2:
        raise SystemExit("Test split must contain both positive and negative labels")

    means = x_train.mean(axis=0)
    scales = x_train.std(axis=0)
    scales[scales == 0] = 1.0
    classifier = LogisticRegression(
        max_iter=1000,
        class_weight=CLASS_WEIGHT,
        random_state=training_seed,
    )
    classifier.fit((x_train - means) / scales, y_train)

    provisional_metrics: dict[str, int | float] = {
        "train_samples": len(train),
        "test_samples": len(test),
        "test_auc": 0.0,
    }
    provisional = LogisticModel.from_dict(
        _artifact_values(
            coefficients=classifier.coef_[0].tolist(),
            intercept=float(classifier.intercept_[0]),
            means=means.tolist(),
            scales=scales.tolist(),
            metadata=_metadata(
                synthetic_data=synthetic_data,
                training_seed=training_seed,
                training_config=training_config,
                model_version="pending",
                test_metrics=provisional_metrics,
            ),
        )
    )
    probabilities = [provisional.predict_proba(vector) for vector in x_test.tolist()]
    test_auc = round(float(roc_auc_score(y_test, probabilities)), 4)
    test_metrics: dict[str, int | float] = {
        "train_samples": len(train),
        "test_samples": len(test),
        "test_auc": test_auc,
    }

    unsigned_metadata = _metadata(
        synthetic_data=synthetic_data,
        training_seed=training_seed,
        training_config=training_config,
        model_version="pending",
        test_metrics=test_metrics,
    )
    unsigned_metadata.pop("model_version")
    unsigned_artifact = _artifact_values(
        coefficients=classifier.coef_[0].tolist(),
        intercept=float(classifier.intercept_[0]),
        means=means.tolist(),
        scales=scales.tolist(),
        metadata=unsigned_metadata,
    )
    model_version = _content_model_version(unsigned_artifact)
    model = LogisticModel.from_dict(
        _artifact_values(
            coefficients=classifier.coef_[0].tolist(),
            intercept=float(classifier.intercept_[0]),
            means=means.tolist(),
            scales=scales.tolist(),
            metadata=_metadata(
                synthetic_data=synthetic_data,
                training_seed=training_seed,
                training_config=training_config,
                model_version=model_version,
                test_metrics=test_metrics,
            ),
        )
    )

    run_metrics: dict[str, int | float] = {
        **test_metrics,
        "train_positive_rate": round(float(y_train.mean()), 4),
        "test_positive_rate": round(float(y_test.mean()), 4),
    }
    return model, run_metrics


def _positive_integer(value: str) -> int:
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return parsed


def _fraction(value: str) -> float:
    parsed = float(value)
    if not 0.0 < parsed < 1.0:
        raise argparse.ArgumentTypeError("must be between 0 and 1")
    return parsed


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--events", type=Path, help="JSONL file of raw events")
    parser.add_argument("--users", type=_positive_integer, default=DEFAULT_USERS)
    parser.add_argument(
        "--duration-sec", type=_positive_integer, default=DEFAULT_DURATION_SECONDS
    )
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument(
        "--lookback-minutes",
        type=_positive_integer,
        default=FIXED_LOOKBACK_MINUTES,
    )
    parser.add_argument(
        "--train-fraction", type=_fraction, default=DEFAULT_TRAIN_FRACTION
    )
    parser.add_argument("--output", type=Path, default=ROOT / "models" / "model.json")
    parser.add_argument("--s3-uri", help="Optional s3://bucket/key to upload the artifact")
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    parser = _parser()
    args = parser.parse_args(argv)
    if args.lookback_minutes != FIXED_LOOKBACK_MINUTES:
        parser.error(f"--lookback-minutes must be {FIXED_LOOKBACK_MINUTES}")

    if args.events:
        events = load_events_jsonl(args.events)
        synthetic_data = False
    else:
        events = synthesize_events(args.users, args.duration_sec, args.seed)
        synthetic_data = True

    training_config = _training_configuration(
        users=args.users,
        duration_seconds=args.duration_sec,
        lookback_minutes=args.lookback_minutes,
        train_fraction=args.train_fraction,
    )
    model, run_metrics = _train_model(
        events,
        synthetic_data=synthetic_data,
        training_seed=args.seed,
        training_config=training_config,
    )
    print(json.dumps(run_metrics, indent=2, allow_nan=False))

    payload = json.dumps(model.to_dict(), indent=2, allow_nan=False)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(payload + "\n", encoding="utf-8")
    print(f"Wrote {args.output}")

    if args.s3_uri:
        import boto3
        from urllib.parse import urlparse

        parsed = urlparse(args.s3_uri)
        boto3.client("s3").put_object(
            Bucket=parsed.netloc,
            Key=parsed.path.lstrip("/"),
            Body=payload.encode(),
            ContentType="application/json",
        )
        print(f"Uploaded {args.s3_uri}")


if __name__ == "__main__":
    main()
