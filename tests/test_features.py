import math
from decimal import Decimal
from itertools import permutations

import pytest

from shared.features import (
    FIXED_LOOKBACK_MINUTES,
    MAX_TIMESTAMP,
    MAX_USER_ID_LENGTH,
    MODEL_FEATURES,
    USER_ID_PATTERN,
    aggregate_batch_by_bucket,
    bucket_expires_at,
    build_sliding_window_features,
    get_query_boundary,
    get_query_start_minute,
    get_window_minute,
    to_model_input,
    validate_event,
    validate_user_id,
)

BASE = 1_700_000_040  # exactly on a minute boundary (28333334 * 60)


def ev(user="u1", etype="view", ts=BASE):
    return {"user_id": user, "event_type": etype, "timestamp": ts}


class TestValidateEvent:
    def test_valid_event_is_exact_normalized_and_idempotent(self):
        normalized = validate_event({**ev(), "extra": {"ignored": True}})
        assert normalized == ev()
        assert tuple(normalized) == ("user_id", "event_type", "timestamp")
        assert validate_event(normalized) == normalized

    @pytest.mark.parametrize(
        "user_id",
        ["a", "A9_-:.", "x" * MAX_USER_ID_LENGTH],
    )
    def test_shared_user_id_domain_accepts_boundaries(self, user_id):
        assert validate_user_id(user_id) == user_id
        assert USER_ID_PATTERN.fullmatch(user_id)
        assert validate_event(ev(user=user_id))["user_id"] == user_id

    @pytest.mark.parametrize(
        "user_id",
        [None, 123, "", " ", "has/slash", "snowman-☃", "x" * 129],
    )
    def test_shared_user_id_domain_rejects_invalid_values(self, user_id):
        with pytest.raises(ValueError):
            validate_user_id(user_id)
        with pytest.raises(ValueError):
            validate_event(ev(user=user_id))

    @pytest.mark.parametrize("timestamp", [1, MAX_TIMESTAMP])
    def test_timestamp_boundaries_are_inclusive(self, timestamp):
        assert validate_event(ev(ts=timestamp))["timestamp"] == timestamp

    @pytest.mark.parametrize(
        "payload",
        [
            None,
            [],
            "str",
            1,
            True,
            {"event_type": "view", "timestamp": BASE},
            ev(etype="scroll"),
            ev(etype=None),
            ev(etype=[]),
            ev(etype={}),
            ev(ts=0),
            ev(ts=-5),
            ev(ts=MAX_TIMESTAMP + 1),
            ev(ts=1.5),
            ev(ts="1700000000"),
            ev(ts=True),
            {"user_id": "u1", "event_type": "view"},
        ],
    )
    def test_every_json_rejection_uses_value_error(self, payload):
        with pytest.raises(ValueError):
            validate_event(payload)


class TestBuckets:
    def test_minute_boundaries(self):
        assert get_window_minute(BASE) == BASE // 60
        assert get_window_minute(BASE + 59) == BASE // 60
        assert get_window_minute(BASE + 60) == BASE // 60 + 1
        assert get_window_minute(BASE - 1) == BASE // 60 - 1

    @pytest.mark.parametrize("second_offset", range(60))
    def test_fixed_query_boundary_is_exact(self, second_offset):
        query_time = BASE + 300 + second_offset
        expected = ((query_time - 300) // 60, query_time // 60)
        assert get_query_boundary(query_time) == expected
        assert get_query_start_minute(query_time) == expected[0]

    def test_query_start_rejects_non_fixed_lookback(self):
        with pytest.raises(ValueError, match="must be 5"):
            get_query_start_minute(BASE, 4)

    def test_expires_at_is_one_hour_after_bucket_start(self):
        assert bucket_expires_at(100) == 100 * 60 + 3600

    def test_aggregation_conserves_records_per_bucket_and_sequence_order(self):
        records = [
            ("1", ev("u1", "view", BASE)),
            ("2", ev("u1", "click", BASE + 30)),
            ("3", ev("u1", "view", BASE + 60)),
            ("4", ev("u2", "purchase", BASE + 10)),
        ]
        buckets = aggregate_batch_by_bucket(records)

        assert sum(bucket["total_events"] for bucket in buckets.values()) == len(records)
        for bucket in buckets.values():
            assert (
                bucket["view_count"]
                + bucket["click_count"]
                + bucket["purchase_count"]
                == bucket["total_events"]
            )
        first = buckets[("u1", BASE // 60)]
        assert first["sequence_numbers"] == ["1", "2"]
        assert first["last_event_ts"] == BASE + 30
        assert first["last_event_type"] == "click"

    def test_out_of_order_unique_maximum_wins(self):
        records = [
            ("1", ev(etype="click", ts=BASE + 40)),
            ("2", ev(etype="view", ts=BASE + 5)),
        ]
        bucket = aggregate_batch_by_bucket(records)[("u1", BASE // 60)]
        assert bucket["last_event_ts"] == BASE + 40
        assert bucket["last_event_type"] == "click"

    def test_last_input_wins_equal_timestamp_tie(self):
        records = [
            ("1", ev(etype="view", ts=BASE + 40)),
            ("2", ev(etype="purchase", ts=BASE + 40)),
            ("3", ev(etype="click", ts=BASE + 20)),
        ]
        bucket = aggregate_batch_by_bucket(records)[("u1", BASE // 60)]
        assert bucket["last_event_ts"] == BASE + 40
        assert bucket["last_event_type"] == "purchase"


class TestSlidingWindow:
    @staticmethod
    def _bucket(
        minute_offset,
        last_ts,
        *,
        last_type="click",
        views=0,
        clicks=0,
        purchases=0,
        updated_ms=None,
    ):
        total = views + clicks + purchases
        return {
            "window_min": Decimal(BASE // 60 + minute_offset),
            "total_events": Decimal(total),
            "view_count": Decimal(views),
            "click_count": Decimal(clicks),
            "purchase_count": Decimal(purchases),
            "last_event_type": last_type,
            "last_event_ts": Decimal(last_ts),
            "updated_at_ms": Decimal(
                updated_ms if updated_ms is not None else last_ts * 1000 + 250
            ),
        }

    def test_merges_inclusive_active_minutes_and_ignores_old_and_future_keys(self):
        now = BASE + 300
        buckets = [
            self._bucket(-1, BASE + 299, views=100),
            self._bucket(0, BASE, views=4, clicks=2),
            self._bucket(
                4,
                BASE + 290,
                views=4,
                clicks=2,
                purchases=1,
                updated_ms=(BASE + 290) * 1000 + 800,
            ),
            self._bucket(6, BASE + 290, views=100),
        ]
        features = build_sliding_window_features(buckets, now)

        assert features["active_buckets"] == 2
        assert features["view_count_5m"] == 8
        assert features["click_count_5m"] == 4
        assert features["purchase_count_5m"] == 1
        assert features["total_events_5m"] == 13
        assert features["ctr_5m"] == pytest.approx(0.5)
        assert features["events_per_min_5m"] == pytest.approx(13 / 5)
        assert features["recency_sec"] == 10
        assert features["feature_freshness_ms"] == 800

    @pytest.mark.parametrize("cutoff_second_offset", range(60))
    def test_whole_oldest_minute_is_included_for_every_cutoff_offset(
        self, cutoff_second_offset
    ):
        now = BASE + 300 + cutoff_second_offset
        oldest = self._bucket(0, BASE, views=1)
        features = build_sliding_window_features([oldest], now)

        assert features["total_events_5m"] == 1
        assert features["recency_sec"] == 300 + cutoff_second_offset
        assert 0 <= features["recency_sec"] < 360

    def test_empty_active_window_has_null_state_and_zero_counters(self):
        old = self._bucket(-1, BASE - 1, views=3)
        future = self._bucket(6, BASE + 360, clicks=2)
        features = build_sliding_window_features([old, future], BASE + 300)

        assert features["active_buckets"] == 0
        assert features["view_count_5m"] == 0
        assert features["click_count_5m"] == 0
        assert features["purchase_count_5m"] == 0
        assert features["total_events_5m"] == 0
        assert features["recency_sec"] is None
        assert features["last_event_ts"] is None
        assert features["last_event_type"] is None
        assert features["feature_freshness_ms"] is None

    def test_distinct_minute_permutations_have_deterministic_last_event_fields(self):
        now = BASE + 300
        buckets = [
            self._bucket(0, BASE + 10, views=2, last_type="view"),
            self._bucket(2, BASE + 150, clicks=1, last_type="click"),
            self._bucket(
                4,
                BASE + 280,
                purchases=1,
                last_type="purchase",
                updated_ms=(BASE + 280) * 1000 + 900,
            ),
        ]
        outputs = [build_sliding_window_features(order, now) for order in permutations(buckets)]
        relevant = {
            (
                output["view_count_5m"],
                output["click_count_5m"],
                output["purchase_count_5m"],
                output["total_events_5m"],
                output["last_event_ts"],
                output["last_event_type"],
                output["feature_freshness_ms"],
                tuple(to_model_input(output)),
            )
            for output in outputs
        }
        assert relevant == {
            (2, 1, 1, 4, BASE + 280, "purchase", 900, tuple(to_model_input(outputs[0])))
        }

    def test_ctr_without_views_and_non_negative_freshness(self):
        bucket = self._bucket(
            0,
            BASE,
            clicks=3,
            updated_ms=BASE * 1000 - 500,
        )
        features = build_sliding_window_features([bucket], BASE + 1)
        assert features["ctr_5m"] == 3.0
        assert features["feature_freshness_ms"] == 0

    def test_non_fixed_lookback_is_rejected(self):
        with pytest.raises(ValueError, match="must be 5"):
            build_sliding_window_features([], BASE, 6)


class TestModelInput:
    def test_excludes_purchase_count(self):
        assert "purchase_count_5m" not in MODEL_FEATURES
        assert FIXED_LOOKBACK_MINUTES == 5

    def test_vector_is_fixed_length_finite_and_empty_recency_uses_window(self):
        features = build_sliding_window_features([], BASE)
        vector = to_model_input(features)
        assert len(vector) == len(MODEL_FEATURES)
        assert vector[MODEL_FEATURES.index("recency_sec")] == 300.0
        assert all(isinstance(value, float) and math.isfinite(value) for value in vector)

    @pytest.mark.parametrize("recency, expected", [(-1, 0.0), (0, 0.0), (300, 300.0), (999, 300.0)])
    def test_recency_is_clamped_for_model_input(self, recency, expected):
        features = build_sliding_window_features([], BASE)
        features["recency_sec"] = recency
        assert to_model_input(features)[MODEL_FEATURES.index("recency_sec")] == expected

    @pytest.mark.parametrize("invalid", [float("nan"), float("inf"), "not-a-number"])
    def test_non_finite_or_unconvertible_feature_is_rejected(self, invalid):
        features = build_sliding_window_features([], BASE)
        features["ctr_5m"] = invalid
        with pytest.raises(ValueError, match="finite number"):
            to_model_input(features)
