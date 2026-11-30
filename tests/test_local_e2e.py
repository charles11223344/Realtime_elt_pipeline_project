"""End-to-end tests running the full pipeline in LOCAL_MODE (no AWS required).

Exercises FastAPI -> LocalKinesisPipeline -> real lambda_handler -> LocalDynamoTable / LocalSqsDlq.
"""

import json
import time

import pytest
from fastapi.testclient import TestClient

from api import app as api_module


@pytest.fixture
def local_client(monkeypatch, valid_model):
    monkeypatch.setenv("LOCAL_MODE", "true")
    monkeypatch.setenv("PUBLIC_DEMO", "true")
    monkeypatch.delenv("LOCAL_SEED_DEMO", raising=False)
    monkeypatch.delenv("TABLE_NAME", raising=False)
    monkeypatch.setattr(api_module, "load_model", lambda: valid_model)
    with TestClient(api_module.app) as client:
        yield client


def test_local_health_and_dashboard(local_client):
    health = local_client.get("/health")
    assert health.status_code == 200
    body = health.json()
    assert body["status"] == "ready"
    assert body["mode"] == "local"
    assert body["public_demo"] is True

    dash = local_client.get("/dashboard")
    assert dash.status_code == 200
    assert "Realtime Feature Pipeline" in dash.text


def test_local_single_events_and_conversion_score_response(local_client):
    idle = local_client.get("/predict/alice").json()
    assert idle["features"]["total_events_5m"] == 0
    assert idle["feature_freshness_ms"] is None

    for etype in ("view", "view", "click", "click", "click"):
        resp = local_client.post(f"/demo/event/alice?event_type={etype}")
        assert resp.status_code == 200
        assert resp.json()["sent"] == 1

    active = local_client.get("/predict/alice").json()
    assert active["features"]["view_count_5m"] == 2
    assert active["features"]["click_count_5m"] == 3
    assert active["features"]["total_events_5m"] == 5
    assert active["features"]["ctr_5m"] == pytest.approx(1.5)
    assert active["feature_freshness_ms"] is not None
    assert active["conversion_score"] > idle["conversion_score"]


def test_local_burst_and_poison_pill_isolation(local_client):
    burst = local_client.post("/demo/burst/bob?count=40")
    assert burst.status_code == 200
    assert burst.json() == {"sent": 40, "failed": 0}

    poison = local_client.post("/demo/poison/bob")
    assert poison.status_code == 200
    assert poison.json()["sent"] == 1

    pred = local_client.get("/predict/bob").json()
    assert pred["features"]["total_events_5m"] == 40

    stats = local_client.get("/demo/stats").json()
    assert stats["dlq"]["total_messages"] == 1
    assert "BROKEN-" in stats["dlq"]["recent_messages"][0]["payload_preview"]
    assert stats["pipeline"]["records_ingested"] == 41


def test_local_throttle_and_idempotent_replay(local_client):
    res = local_client.post("/demo/replay-test/carol")
    assert res.status_code == 200
    body = res.json()
    assert body["double_count_prevented"] is True
    assert body["events_added_for_user"] == 3
    assert body["expected_events_added"] == 3
    assert len(body["attempt1_failures"]) == 1
    assert body["attempt2_failures"] == []

    pred = local_client.get("/predict/carol").json()
    assert pred["features"]["total_events_5m"] == 3


def test_local_sliding_window_includes_boundary_minute_bucket(local_client):
    """Regression test: events 4m30s ago in bucket (M-5) must NOT be dropped."""
    pipeline = local_client.app.state.services.pipeline
    ts_4m30s_ago = int(time.time()) - 270
    pipeline.put_record(
        StreamName=pipeline.stream_name,
        Data=json.dumps({"user_id": "boundary-user", "event_type": "click", "timestamp": ts_4m30s_ago}).encode(),
        PartitionKey="boundary-user",
    )
    pred = local_client.get("/predict/boundary-user?lookback_minutes=5").json()
    assert pred["features"]["click_count_5m"] == 1
    assert pred["features"]["total_events_5m"] == 1


def test_local_ttl_hides_expired_buckets(local_client):
    pipeline = local_client.app.state.services.pipeline
    two_hours_ago = int(time.time()) - 7200
    pipeline.put_record(
        StreamName=pipeline.stream_name,
        Data=json.dumps({"user_id": "expired-user", "event_type": "view", "timestamp": two_hours_ago}).encode(),
        PartitionKey="expired-user",
    )
    # Bucket TTL is bucket_start + 3600s, which is already in the past.
    pred = local_client.get("/predict/expired-user?lookback_minutes=5").json()
    assert pred["features"]["total_events_5m"] == 0
