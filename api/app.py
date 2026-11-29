"""Low-latency online inference service.

Run locally with zero AWS setup:
    LOCAL_MODE=true uvicorn api.app:app --port 8000

Run against AWS DynamoDB:
    TABLE_NAME=... AWS_REGION=... uvicorn api.app:app --port 8000
"""

from __future__ import annotations

import json
import logging
import os
import random
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal
from urllib.parse import urlparse

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import FastAPI, HTTPException, Path as PathParam, Query, Request
from fastapi.responses import HTMLResponse

from shared.features import (
    DEFAULT_LOOKBACK_MINUTES,
    MAX_USER_ID_LENGTH,
    build_sliding_window_features,
    get_query_start_minute,
    to_model_input,
)
from shared.model import LogisticModel

logger = logging.getLogger("inference")
logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))

ROOT = Path(__file__).resolve().parent.parent
DASHBOARD_HTML = (Path(__file__).parent / "dashboard.html").read_text(encoding="utf-8")
DEFAULT_MODEL_PATH = ROOT / "models" / "model.json"


def load_model() -> LogisticModel:
    s3_uri = os.environ.get("MODEL_S3_URI")
    if s3_uri:
        parsed = urlparse(s3_uri)
        key = parsed.path.lstrip("/")
        if parsed.scheme != "s3" or not parsed.netloc or not key:
            raise ValueError(f"Invalid MODEL_S3_URI: {s3_uri!r} (expected s3://bucket/key)")
        body = boto3.client("s3").get_object(Bucket=parsed.netloc, Key=key)
        return LogisticModel.from_json(body["Body"].read())
    return LogisticModel.from_json(Path(os.environ.get("MODEL_PATH", DEFAULT_MODEL_PATH)).read_bytes())


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.model = load_model()
    local_mode = os.environ.get("LOCAL_MODE", "false").lower() == "true"

    if local_mode:
        from api.local_backend import LocalKinesisPipeline

        stream_name = os.environ.get("STREAM_NAME", "local-clickstream")
        pipeline = LocalKinesisPipeline(stream_name=stream_name)
        app.state.mode = "local"
        app.state.local_pipeline = pipeline
        app.state.table = pipeline.table
        app.state.stream_name = stream_name
        app.state.kinesis = pipeline
        if os.environ.get("LOCAL_SEED_DEMO", "false").lower() == "true":
            now = int(time.time())
            seed_events = ["view"] * 6 + ["click"] * 2
            pipeline.put_records(
                StreamName=stream_name,
                Records=[
                    {
                        "Data": json.dumps(
                            {"user_id": "demo-user-1", "event_type": etype, "timestamp": now}
                        ).encode("utf-8"),
                        "PartitionKey": "demo-user-1",
                    }
                    for etype in seed_events
                ],
            )
        logger.info("Started in LOCAL_MODE model_version=%s stream=%s", app.state.model.version, stream_name)
    else:
        table_name = os.environ.get("TABLE_NAME")
        if not table_name:
            raise RuntimeError("TABLE_NAME environment variable is required (or set LOCAL_MODE=true)")
        # Long-lived clients: connection pools are reused across requests.
        app.state.mode = "aws"
        app.state.local_pipeline = None
        app.state.table = boto3.resource("dynamodb").Table(table_name)
        stream_name = os.environ.get("STREAM_NAME")
        demo_enabled = os.environ.get("ENABLE_DEMO_ENDPOINTS", "false").lower() == "true"
        app.state.stream_name = stream_name if demo_enabled else None
        app.state.kinesis = boto3.client("kinesis") if app.state.stream_name else None
        logger.info("Loaded model version=%s table=%s", app.state.model.version, table_name)
    yield


app = FastAPI(title="Realtime Feature Inference", lifespan=lifespan)

UserId = PathParam(..., min_length=1, max_length=MAX_USER_ID_LENGTH, pattern=r"^[A-Za-z0-9_\-:.]+$")


def query_buckets(table, user_id: str, now_ts: float, lookback_minutes: int) -> list[dict]:
    start_min = get_query_start_minute(now_ts, lookback_minutes)
    items: list[dict] = []
    kwargs = {
        "KeyConditionExpression": Key("user_id").eq(user_id) & Key("window_min").gte(start_min)
    }
    while True:
        page = table.query(**kwargs)
        items.extend(page.get("Items", []))
        if "LastEvaluatedKey" not in page:
            return items
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def _emit_emf_metrics(now_ts: float, latency_ms: float, freshness_ms: int | None) -> None:
    """Emit CloudWatch Embedded Metric Format without fabricating 0ms freshness on idle users."""
    metric_defs = [{"Name": "inference_latency_ms", "Unit": "Milliseconds"}]
    payload = {
        "_aws": {
            "Timestamp": int(now_ts * 1000),
            "CloudWatchMetrics": [
                {
                    "Namespace": "RealtimeFeaturePipeline",
                    "Dimensions": [[]],
                    "Metrics": metric_defs,
                }
            ],
        },
        "inference_latency_ms": round(latency_ms, 3),
    }
    if freshness_ms is not None:
        metric_defs.append({"Name": "feature_freshness_ms", "Unit": "Milliseconds"})
        payload["feature_freshness_ms"] = freshness_ms
    print(json.dumps(payload), flush=True)


@app.get("/health")
def health(request: Request):
    return {
        "status": "ok",
        "mode": request.app.state.mode,
        "model_version": request.app.state.model.version,
        "demo_enabled": request.app.state.kinesis is not None,
    }


@app.get("/predict/{user_id}")
def predict(
    request: Request,
    user_id: str = UserId,
    lookback_minutes: int = Query(DEFAULT_LOOKBACK_MINUTES, ge=1, le=60),
):
    started = time.perf_counter()
    now_ts = time.time()
    try:
        buckets = query_buckets(request.app.state.table, user_id, now_ts, lookback_minutes)
    except (ClientError, BotoCoreError) as err:
        logger.exception("DynamoDB query failed for user_id=%s", user_id)
        raise HTTPException(status_code=503, detail=f"Feature store unavailable: {err}") from err

    features = build_sliding_window_features(buckets, now_ts, lookback_minutes)
    probability = request.app.state.model.predict_proba(to_model_input(features, lookback_minutes))
    latency_ms = (time.perf_counter() - started) * 1000

    _emit_emf_metrics(now_ts, latency_ms, features["feature_freshness_ms"])

    return {
        "user_id": user_id,
        "purchase_probability": round(probability, 6),
        "model_version": request.app.state.model.version,
        "features": features,
        "inference_latency_ms": round(latency_ms, 3),
        "feature_freshness_ms": features["feature_freshness_ms"],
    }


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard():
    return DASHBOARD_HTML


def _require_demo(request: Request):
    if not request.app.state.kinesis:
        raise HTTPException(
            status_code=404,
            detail="Demo endpoints are disabled. Set ENABLE_DEMO_ENDPOINTS=true and STREAM_NAME (or LOCAL_MODE=true).",
        )
    return request.app.state.kinesis, request.app.state.stream_name


@app.post("/demo/event/{user_id}")
def demo_event(
    request: Request,
    user_id: str = UserId,
    event_type: Literal["view", "click", "purchase"] = Query("view"),
):
    kinesis, stream = _require_demo(request)
    payload = {"user_id": user_id, "event_type": event_type, "timestamp": int(time.time())}
    try:
        resp = kinesis.put_record(
            StreamName=stream,
            Data=json.dumps(payload).encode("utf-8"),
            PartitionKey=user_id,
        )
    except (ClientError, BotoCoreError) as err:
        logger.exception("Kinesis put_record failed")
        raise HTTPException(status_code=503, detail=f"Stream unavailable: {err}") from err
    return {"sent": 1, "event": payload, "sequence_number": resp.get("SequenceNumber")}


@app.post("/demo/burst/{user_id}")
def demo_burst(request: Request, user_id: str = UserId, count: int = Query(50, ge=1, le=500)):
    kinesis, stream = _require_demo(request)
    now = int(time.time())
    types = random.choices(["view", "click", "purchase"], weights=[70, 27, 3], k=count)
    records = [
        {
            "Data": json.dumps({"user_id": user_id, "event_type": t, "timestamp": now}).encode("utf-8"),
            "PartitionKey": user_id,
        }
        for t in types
    ]
    try:
        resp = kinesis.put_records(StreamName=stream, Records=records)
    except (ClientError, BotoCoreError) as err:
        logger.exception("Kinesis put_records failed")
        raise HTTPException(status_code=503, detail=f"Stream unavailable: {err}") from err
    return {"sent": count, "failed": resp.get("FailedRecordCount", 0)}


@app.post("/demo/poison/{user_id}")
def demo_poison(request: Request, user_id: str = UserId):
    kinesis, stream = _require_demo(request)
    payload = f'{{"user_id": "{user_id}", "event_type": "click", "timestamp": BROKEN-{uuid.uuid4().hex[:6]}'
    try:
        kinesis.put_record(StreamName=stream, Data=payload.encode("utf-8"), PartitionKey=user_id)
    except (ClientError, BotoCoreError) as err:
        logger.exception("Kinesis put_record failed")
        raise HTTPException(status_code=503, detail=f"Stream unavailable: {err}") from err
    return {"sent": 1, "payload": payload}


@app.post("/demo/replay-test/{user_id}")
def demo_replay_test(request: Request, user_id: str = UserId):
    pipeline = request.app.state.local_pipeline
    if pipeline is None:
        raise HTTPException(
            status_code=404,
            detail="Replay simulator is only available when LOCAL_MODE=true.",
        )
    return pipeline.run_replay_demo(user_id)


@app.get("/demo/stats")
def demo_stats(request: Request):
    pipeline = request.app.state.local_pipeline
    if pipeline is None:
        raise HTTPException(
            status_code=404,
            detail="Local pipeline stats are only available when LOCAL_MODE=true.",
        )
    return pipeline.snapshot()
