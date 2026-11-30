"""Pure feature transformations shared by training, ingestion, and serving.

This module stays free of boto3 and network calls so one validation and feature
contract is used in every runtime.
"""

from __future__ import annotations

import math
import re
from typing import Any, Iterable, Mapping

VALID_EVENT_TYPES = frozenset({"view", "click", "purchase"})
COUNTER_FIELDS = ("total_events", "view_count", "click_count", "purchase_count")
BUCKET_SECONDS = 60
BUCKET_TTL_SECONDS = 3600
FIXED_LOOKBACK_MINUTES = 5
# Retain the original public name while making the fixed serving contract clear.
DEFAULT_LOOKBACK_MINUTES = FIXED_LOOKBACK_MINUTES
MAX_USER_ID_LENGTH = 128
MAX_TIMESTAMP = 253_402_300_799
USER_ID_PATTERN = re.compile(r"^[A-Za-z0-9_\-:.]+$")

# purchase_count_5m is deliberately excluded: the model predicts first-purchase
# conversion, so including it would leak the label into the features.
MODEL_FEATURES = (
    "view_count_5m",
    "click_count_5m",
    "total_events_5m",
    "ctr_5m",
    "events_per_min_5m",
    "recency_sec",
)


def _require_fixed_lookback(lookback_minutes: object) -> int:
    if (
        isinstance(lookback_minutes, bool)
        or not isinstance(lookback_minutes, int)
        or lookback_minutes != FIXED_LOOKBACK_MINUTES
    ):
        raise ValueError(f"lookback_minutes must be {FIXED_LOOKBACK_MINUTES}")
    return lookback_minutes


def validate_user_id(value: object) -> str:
    """Return a user ID in the shared ingestion/serving domain."""
    if not isinstance(value, str):
        raise ValueError("user_id must be a string")
    if not 1 <= len(value) <= MAX_USER_ID_LENGTH:
        raise ValueError(
            f"user_id length must be between 1 and {MAX_USER_ID_LENGTH} characters"
        )
    if USER_ID_PATTERN.fullmatch(value) is None:
        raise ValueError("user_id contains unsupported characters")
    return value


def validate_event(event: Any) -> dict:
    """Return an exact normalized event or raise only ValueError for JSON values."""
    if not isinstance(event, Mapping):
        raise ValueError("event must be a JSON object")

    user_id = validate_user_id(event.get("user_id"))

    event_type = event.get("event_type")
    # Check the type before set membership so JSON arrays/objects cannot raise
    # an unhashable-type exception.
    if not isinstance(event_type, str) or event_type not in VALID_EVENT_TYPES:
        raise ValueError(f"event_type must be one of {sorted(VALID_EVENT_TYPES)}")

    timestamp = event.get("timestamp")
    # bool is a subclass of int, so reject it explicitly.
    if (
        isinstance(timestamp, bool)
        or not isinstance(timestamp, int)
        or not 1 <= timestamp <= MAX_TIMESTAMP
    ):
        raise ValueError(
            f"timestamp must be an integer Unix epoch second from 1 through {MAX_TIMESTAMP}"
        )

    return {"user_id": user_id, "event_type": event_type, "timestamp": timestamp}


def get_window_minute(timestamp: int | float) -> int:
    try:
        numeric_timestamp = float(timestamp)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("timestamp must be a finite number") from exc
    if not math.isfinite(numeric_timestamp):
        raise ValueError("timestamp must be a finite number")
    return int(math.floor(numeric_timestamp)) // BUCKET_SECONDS


def get_query_boundary(query_time: int | float) -> tuple[int, int]:
    """Return the inclusive fixed-window minute boundary for one query time."""
    query_second = int(math.floor(float(query_time)))
    return (
        (query_second - FIXED_LOOKBACK_MINUTES * BUCKET_SECONDS) // BUCKET_SECONDS,
        query_second // BUCKET_SECONDS,
    )


def get_query_start_minute(
    now_ts: int | float,
    lookback_minutes: int = FIXED_LOOKBACK_MINUTES,
) -> int:
    """Compatibility helper returning the fixed query boundary's lower minute."""
    _require_fixed_lookback(lookback_minutes)
    return get_query_boundary(now_ts)[0]


def bucket_expires_at(window_min: int) -> int:
    return window_min * BUCKET_SECONDS + BUCKET_TTL_SECONDS


def _empty_bucket(user_id: str, window_min: int) -> dict:
    return {
        "user_id": user_id,
        "window_min": window_min,
        "total_events": 0,
        "view_count": 0,
        "click_count": 0,
        "purchase_count": 0,
        "last_event_type": None,
        "last_event_ts": 0,
        "sequence_numbers": [],
    }


def aggregate_batch_by_bucket(
    records: Iterable[tuple[str, Mapping[str, Any]]],
) -> dict[tuple[str, int], dict]:
    """Group ordered validated events by ``(user_id, window_min)``.

    Sequence numbers remain in input order. A uniquely latest event wins for
    every ordering, while the last input event wins a maximum-timestamp tie.
    """
    buckets: dict[tuple[str, int], dict] = {}
    for sequence_number, event in records:
        user_id = event["user_id"]
        timestamp = int(event["timestamp"])
        key = (user_id, get_window_minute(timestamp))
        aggregate = buckets.get(key)
        if aggregate is None:
            aggregate = buckets[key] = _empty_bucket(*key)

        aggregate["total_events"] += 1
        aggregate[f"{event['event_type']}_count"] += 1
        aggregate["sequence_numbers"].append(sequence_number)

        if timestamp >= aggregate["last_event_ts"]:
            aggregate["last_event_ts"] = timestamp
            aggregate["last_event_type"] = event["event_type"]
    return buckets


def build_sliding_window_features(
    buckets: Iterable[Mapping[str, Any]],
    now_ts: int | float,
    lookback_minutes: int = FIXED_LOOKBACK_MINUTES,
) -> dict:
    """Merge only the six inclusive active minute keys into fixed features.

    The complete oldest minute is intentionally retained. This is the documented
    approximate five-minute window and can include up to 59 older seconds.
    """
    _require_fixed_lookback(lookback_minutes)
    query_time = int(math.floor(float(now_ts)))
    lower_minute, upper_minute = get_query_boundary(query_time)

    totals = dict.fromkeys(COUNTER_FIELDS, 0)
    selected_last: tuple[int, int, int, str] | None = None
    last_event_ts: int | None = None
    last_event_type: object = None
    last_event_updated_ms = 0
    active = 0

    for bucket in buckets:
        window_minute = int(bucket["window_min"])
        if not lower_minute <= window_minute <= upper_minute:
            continue

        active += 1
        for field in COUNTER_FIELDS:
            totals[field] += int(bucket.get(field) or 0)

        bucket_last_ts = int(bucket.get("last_event_ts") or 0)
        bucket_updated_ms = int(bucket.get("updated_at_ms") or 0)
        bucket_last_type = bucket.get("last_event_type")
        # Distinct minute keys imply distinct valid event timestamps. The
        # additional fields make selection deterministic even for defensive
        # malformed/duplicate inputs.
        candidate = (
            bucket_last_ts,
            window_minute,
            bucket_updated_ms,
            "" if bucket_last_type is None else str(bucket_last_type),
        )
        if selected_last is None or candidate > selected_last:
            selected_last = candidate
            last_event_ts = bucket_last_ts
            last_event_type = bucket_last_type
            last_event_updated_ms = bucket_updated_ms

    if active == 0:
        recency: float | None = None
        feature_freshness_ms: int | None = None
        public_last_event_ts: int | None = None
        last_event_type = None
    else:
        assert last_event_ts is not None
        # Valid active buckets naturally produce 0..359 seconds. Clamp only as
        # defense in depth for externally supplied malformed bucket values.
        recency = min(
            max(0.0, float(query_time - last_event_ts)),
            float(FIXED_LOOKBACK_MINUTES * BUCKET_SECONDS + BUCKET_SECONDS - 1),
        )
        feature_freshness_ms = (
            max(0, last_event_updated_ms - last_event_ts * 1000)
            if last_event_updated_ms
            else None
        )
        public_last_event_ts = last_event_ts

    return {
        "view_count_5m": totals["view_count"],
        "click_count_5m": totals["click_count"],
        "purchase_count_5m": totals["purchase_count"],
        "total_events_5m": totals["total_events"],
        "ctr_5m": totals["click_count"] / max(totals["view_count"], 1),
        "events_per_min_5m": totals["total_events"] / FIXED_LOOKBACK_MINUTES,
        "recency_sec": recency,
        "last_event_type": last_event_type,
        "last_event_ts": public_last_event_ts,
        "feature_freshness_ms": feature_freshness_ms,
        "active_buckets": active,
        "lookback_minutes": FIXED_LOOKBACK_MINUTES,
    }


def to_model_input(
    features: Mapping[str, Any],
    lookback_minutes: int = FIXED_LOOKBACK_MINUTES,
) -> list[float]:
    """Build the ordered finite, leakage-free vector consumed by the model."""
    _require_fixed_lookback(lookback_minutes)
    window_seconds = float(FIXED_LOOKBACK_MINUTES * BUCKET_SECONDS)
    vector: list[float] = []

    for name in MODEL_FEATURES:
        raw_value = features.get(name)
        if name == "recency_sec":
            raw_value = window_seconds if raw_value is None else raw_value
        elif raw_value is None:
            raw_value = 0.0

        try:
            value = float(raw_value)
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError(f"feature {name} must be a finite number") from exc
        if not math.isfinite(value):
            raise ValueError(f"feature {name} must be a finite number")
        if name == "recency_sec":
            value = min(max(value, 0.0), window_seconds)
        vector.append(value)

    return vector
