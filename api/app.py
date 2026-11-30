"""Low-latency online inference service with explicit runtime dependencies.

Run locally (in-memory backend):
    LOCAL_MODE=true uvicorn api.app:app --port 8000

Run against AWS DynamoDB:
    TABLE_NAME=... AWS_REGION=... uvicorn api.app:app --port 8000
"""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
import json
import logging
import math
import os
from pathlib import Path
import random
import threading
import time
from typing import Any, Literal
from urllib.parse import urlparse
import uuid

import boto3
from boto3.dynamodb.conditions import Key
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import FastAPI, HTTPException, Path as PathParam, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse

from lambda_fn.lambda_function import ProcessClock, SystemClock
from shared.features import (
    FIXED_LOOKBACK_MINUTES,
    MAX_USER_ID_LENGTH,
    MODEL_FEATURES,
    USER_ID_PATTERN,
    build_sliding_window_features,
    get_query_boundary,
    to_model_input,
    validate_user_id,
)
from shared.model import (
    ARTIFACT_SCHEMA_VERSION,
    LABEL_HORIZON_SECONDS,
    LogisticModel,
)

logger = logging.getLogger("inference")
logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))

ROOT = Path(__file__).resolve().parent.parent
DASHBOARD_HTML = (Path(__file__).parent / "dashboard.html").read_text(encoding="utf-8")
DEFAULT_MODEL_PATH = ROOT / "models" / "model.json"
AWS_HEALTHCHECK_USER_ID = "healthcheck"
AWS_TIMEOUT_SECONDS = 2
DEMO_BURST_LIMIT = 500

WINDOW_METADATA = {
    "lookback_minutes": FIXED_LOOKBACK_MINUTES,
    "description": "minute-bucketed approximate 5-minute window",
    "maximum_oldest_minute_overcount_seconds": 59,
}

SERVICE_NOT_READY = {
    "code": "service_not_ready",
    "message": "Service is not ready.",
}
FEATURE_STORE_UNAVAILABLE = {
    "code": "feature_store_unavailable",
    "message": "Feature store is temporarily unavailable.",
}
STREAM_UNAVAILABLE = {
    "code": "stream_unavailable",
    "message": "Event stream is temporarily unavailable.",
}


class FeatureStoreInvariantError(RuntimeError):
    """Raised when a bounded DynamoDB query violates its response contract."""


@dataclass
class AppServices:
    """The single application-owned value containing all runtime dependencies."""

    mode: Literal["local", "aws"]
    model: LogisticModel
    table: object
    pipeline: Any | None
    kinesis: Any | None
    stream_name: str | None
    clock: ProcessClock
    public_demo: bool
    mutation_limiter: Any | None = None


def load_model() -> LogisticModel:
    """Load and fully validate the configured JSON model artifact."""

    s3_uri = os.environ.get("MODEL_S3_URI")
    if s3_uri:
        parsed = urlparse(s3_uri)
        key = parsed.path.lstrip("/")
        if parsed.scheme != "s3" or not parsed.netloc or not key:
            raise ValueError(
                f"Invalid MODEL_S3_URI: {s3_uri!r} (expected s3://bucket/key)"
            )
        body = boto3.client("s3").get_object(Bucket=parsed.netloc, Key=key)
        return LogisticModel.from_json(body["Body"].read())
    model_path = Path(os.environ.get("MODEL_PATH", DEFAULT_MODEL_PATH))
    return LogisticModel.from_json(model_path.read_bytes())


def validate_model_compatibility(model: LogisticModel) -> None:
    """Fail closed when artifact assumptions differ from serving constants."""

    try:
        metadata = model.metadata
        compatible = all(
            (
                model.feature_names == MODEL_FEATURES,
                metadata.schema_version == ARTIFACT_SCHEMA_VERSION,
                metadata.feature_lookback_minutes == FIXED_LOOKBACK_MINUTES,
                metadata.label_horizon_seconds == LABEL_HORIZON_SECONDS,
            )
        )
    except (AttributeError, TypeError) as exc:
        raise ValueError("model artifact is incompatible with serving constants") from exc
    if not compatible:
        raise ValueError("model artifact is incompatible with serving constants")


def _env_flag(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    return default if raw is None else raw.casefold() == "true"


def _aws_client_config() -> Config:
    return Config(
        connect_timeout=AWS_TIMEOUT_SECONDS,
        read_timeout=AWS_TIMEOUT_SECONDS,
        retries={"mode": "standard", "total_max_attempts": 1},
    )


def build_services() -> AppServices:
    """Construct one isolated dependency graph for the process lifespan."""

    model = load_model()
    validate_model_compatibility(model)
    clock: ProcessClock = SystemClock()
    public_demo = _env_flag("PUBLIC_DEMO")

    if _env_flag("LOCAL_MODE"):
        from api.local_backend import LocalKinesisPipeline

        stream_name = os.environ.get("STREAM_NAME", "local-clickstream")
        pipeline = LocalKinesisPipeline(stream_name=stream_name, clock=clock)
        if _env_flag("LOCAL_SEED_DEMO"):
            pipeline.seed_once()
        return AppServices(
            mode="local",
            model=model,
            table=pipeline.table,
            pipeline=pipeline,
            kinesis=pipeline,
            stream_name=stream_name,
            clock=clock,
            public_demo=public_demo,
        )

    table_name = os.environ.get("TABLE_NAME")
    if not table_name:
        raise RuntimeError(
            "TABLE_NAME environment variable is required (or set LOCAL_MODE=true)"
        )

    client_config = _aws_client_config()
    table = boto3.resource("dynamodb", config=client_config).Table(table_name)
    stream_name = os.environ.get("STREAM_NAME")
    demo_enabled = _env_flag("ENABLE_DEMO_ENDPOINTS") and bool(stream_name)
    kinesis = boto3.client("kinesis", config=client_config) if demo_enabled else None
    mutation_limiter = None
    if demo_enabled:
        from api.local_backend import (
            DEFAULT_DEMO_RATE_LIMIT_REQUESTS,
            DEFAULT_DEMO_RATE_LIMIT_WINDOW_SECONDS,
            LocalMutationRateLimiter,
        )

        mutation_limiter = LocalMutationRateLimiter(
            clock=clock,
            lock=threading.RLock(),
            capacity=os.environ.get(
                "DEMO_RATE_LIMIT_REQUESTS",
                str(DEFAULT_DEMO_RATE_LIMIT_REQUESTS),
            ),
            window_seconds=os.environ.get(
                "DEMO_RATE_LIMIT_WINDOW_SECONDS",
                str(DEFAULT_DEMO_RATE_LIMIT_WINDOW_SECONDS),
            ),
        )

    return AppServices(
        mode="aws",
        model=model,
        table=table,
        pipeline=None,
        kinesis=kinesis,
        stream_name=stream_name if demo_enabled else None,
        clock=clock,
        public_demo=public_demo,
        mutation_limiter=mutation_limiter,
    )


@asynccontextmanager
async def lifespan(application: FastAPI):
    try:
        services = build_services()
        # Validate again at the ownership boundary so injected/test services and
        # future loaders cannot bypass the serving contract.
        validate_model_compatibility(services.model)
    except Exception as exc:
        logger.error(
            "application_configuration_invalid",
            extra={
                "operation": "startup",
                "exception_type": type(exc).__name__,
            },
        )
        raise RuntimeError("Application configuration is invalid") from None

    application.state.services = services
    logger.info(
        "application_started",
        extra={
            "operation": "startup",
            "mode": services.mode,
            "model_version": services.model.version,
        },
    )
    yield


app = FastAPI(title="Realtime Feature Inference", lifespan=lifespan)

UserId = PathParam(
    ...,
    min_length=1,
    max_length=MAX_USER_ID_LENGTH,
    pattern=USER_ID_PATTERN.pattern,
)


def _services(request: Request) -> AppServices:
    return request.app.state.services


def _validated_user_id(value: str) -> str:
    try:
        return validate_user_id(value)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Invalid user_id.") from exc


def _capture_epoch_second(clock: ProcessClock) -> int:
    try:
        current = float(clock.time())
    except (AttributeError, TypeError, ValueError, OverflowError) as exc:
        raise ValueError("process clock must return a positive finite number") from exc
    if not math.isfinite(current) or current < 1:
        raise ValueError("process clock must return a positive finite number")
    return math.floor(current)


def _validated_query_items(page: object, *, limit: int) -> list[dict[str, Any]]:
    if not isinstance(page, Mapping):
        raise FeatureStoreInvariantError("feature-store query returned an invalid page")
    if page.get("LastEvaluatedKey"):
        raise FeatureStoreInvariantError("bounded feature-store query was paginated")
    raw_items = page.get("Items", [])
    if not isinstance(raw_items, list) or len(raw_items) > limit:
        raise FeatureStoreInvariantError("feature-store query exceeded its item bound")
    if not all(isinstance(item, Mapping) for item in raw_items):
        raise FeatureStoreInvariantError("feature-store query returned invalid items")
    return [dict(item) for item in raw_items]


def query_buckets(table: object, user_id: str, query_time: int) -> list[dict[str, Any]]:
    """Read at most the six active minute keys with one non-paginated query."""

    lower_minute, upper_minute = get_query_boundary(query_time)
    page = table.query(
        KeyConditionExpression=(
            Key("user_id").eq(user_id)
            & Key("window_min").between(lower_minute, upper_minute)
        ),
        Limit=6,
    )
    return _validated_query_items(page, limit=6)


def _emit_emf_metrics(
    query_time: int, latency_ms: float, freshness_ms: int | None
) -> None:
    """Emit metrics without fabricating zero freshness for an idle user."""

    metric_defs = [{"Name": "inference_latency_ms", "Unit": "Milliseconds"}]
    payload: dict[str, Any] = {
        "_aws": {
            "Timestamp": query_time * 1_000,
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


def _public_error(error: Mapping[str, str]) -> JSONResponse:
    return JSONResponse(status_code=503, content={"error": dict(error)})


def _log_server_exception(
    event: str,
    *,
    operation: str,
    mode: str,
    exc: Exception,
) -> None:
    logger.exception(
        event,
        extra={
            "operation": operation,
            "mode": mode,
            "exception_type": type(exc).__name__,
            "request_id": uuid.uuid4().hex,
        },
    )


def _aws_readiness_probe(table: object) -> None:
    page = table.query(
        KeyConditionExpression=Key("user_id").eq(AWS_HEALTHCHECK_USER_ID),
        Limit=1,
        ConsistentRead=False,
        ProjectionExpression="#user_id",
        ExpressionAttributeNames={"#user_id": "user_id"},
    )
    _validated_query_items(page, limit=1)


def _readiness_response(request: Request) -> dict[str, object] | JSONResponse:
    services: AppServices | None = None
    try:
        services = _services(request)
        validate_model_compatibility(services.model)
        if services.mode == "local":
            if services.pipeline is None or services.pipeline.check_ready() is not True:
                raise RuntimeError("local backend is not ready")
        else:
            _aws_readiness_probe(services.table)
        return {
            "status": "ready",
            "mode": services.mode,
            "model_version": services.model.version,
            "public_demo": services.public_demo,
        }
    except Exception as exc:
        mode = services.mode if services is not None else "unknown"
        _log_server_exception(
            "service_readiness_failed",
            operation="readiness",
            mode=mode,
            exc=exc,
        )
        return _public_error(SERVICE_NOT_READY)


@app.get("/", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse(url="/dashboard", status_code=307)


@app.get("/health/live")
def health_live() -> dict[str, str]:
    # Deliberately does not accept Request or dereference application state.
    return {"status": "live"}


@app.get("/health/ready", response_model=None)
def health_ready(request: Request) -> dict[str, object] | JSONResponse:
    return _readiness_response(request)


@app.get("/health", response_model=None)
def health(request: Request) -> dict[str, object] | JSONResponse:
    return _readiness_response(request)


@app.get("/predict/{user_id}", response_model=None)
def predict(
    request: Request,
    user_id: str = UserId,
    lookback_minutes: int = Query(FIXED_LOOKBACK_MINUTES),
) -> dict[str, object] | JSONResponse:
    user_id = _validated_user_id(user_id)
    if lookback_minutes != FIXED_LOOKBACK_MINUTES:
        raise HTTPException(
            status_code=422,
            detail=f"lookback_minutes must be {FIXED_LOOKBACK_MINUTES}",
        )

    services = _services(request)
    query_time = _capture_epoch_second(services.clock)
    started = time.perf_counter()
    try:
        buckets = query_buckets(services.table, user_id, query_time)
        features = build_sliding_window_features(
            buckets,
            query_time,
            FIXED_LOOKBACK_MINUTES,
        )
    except Exception as exc:
        expected_local_failure = isinstance(
            exc,
            (BotoCoreError, ClientError, FeatureStoreInvariantError),
        )
        if services.mode != "aws" and not expected_local_failure:
            raise
        _log_server_exception(
            "feature_store_query_failed",
            operation="prediction_query",
            mode=services.mode,
            exc=exc,
        )
        return _public_error(FEATURE_STORE_UNAVAILABLE)

    conversion_score = services.model.predict_proba(
        to_model_input(features, FIXED_LOOKBACK_MINUTES)
    )
    latency_ms = (time.perf_counter() - started) * 1_000
    _emit_emf_metrics(
        query_time,
        latency_ms,
        features["feature_freshness_ms"],
    )

    return {
        "user_id": user_id,
        "conversion_score": round(conversion_score, 6),
        "model_version": services.model.version,
        "features": features,
        "window": dict(WINDOW_METADATA),
        "inference_latency_ms": round(latency_ms, 3),
        "feature_freshness_ms": features["feature_freshness_ms"],
    }


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard() -> str:
    return DASHBOARD_HTML


def _demo_not_found() -> None:
    raise HTTPException(status_code=404, detail="Demo endpoint is unavailable.")


def _require_stream_demo(request: Request) -> AppServices:
    services = _services(request)
    if (
        services.kinesis is None
        or not services.stream_name
        or (services.mode == "aws" and services.mutation_limiter is None)
    ):
        _demo_not_found()
    return services


def _require_local_demo(request: Request) -> AppServices:
    services = _services(request)
    if services.mode != "local" or services.pipeline is None:
        _demo_not_found()
    return services


def _reserve_demo_mutation(services: AppServices, route: str) -> None:
    if services.pipeline is not None:
        retry_after = services.pipeline.reserve_mutation(route)
    elif services.mutation_limiter is not None:
        retry_after = services.mutation_limiter.reserve()
    else:
        _demo_not_found()
        return
    if retry_after is not None:
        raise HTTPException(
            status_code=429,
            detail="Mutation rate limit exceeded.",
            headers={"Retry-After": str(int(retry_after))},
        )


def _stream_failure(services: AppServices, exc: Exception) -> JSONResponse:
    _log_server_exception(
        "event_stream_write_failed",
        operation="demo_mutation",
        mode=services.mode,
        exc=exc,
    )
    return _public_error(STREAM_UNAVAILABLE)


def _public_demo_stats(services: AppServices) -> dict[str, object]:
    if services.pipeline is None:
        _demo_not_found()
    snapshot = services.pipeline.snapshot()
    safe_dlq_fields = {
        "reason",
        "payload_preview",
        "payload_digest",
        "payload_truncated",
        "sequence_number",
        "received_at_epoch_ms",
    }
    recent_messages = [
        {key: value for key, value in message.items() if key in safe_dlq_fields}
        for message in snapshot["dlq"]["recent_messages"]
    ]
    return {
        "mode": "local",
        "ephemeral": True,
        "public_demo": services.public_demo,
        "process_started_at_epoch": snapshot["process_started_at_epoch"],
        "state_generation": snapshot["state_generation"],
        "state_seeded_at_epoch": snapshot["state_seeded_at_epoch"],
        "seed_applied": snapshot["seed_applied"],
        "limits": snapshot["limits"],
        "pipeline": snapshot["pipeline"],
        "dynamodb": snapshot["dynamodb"],
        "archive": {"retained_records": snapshot["archive"]["retained_records"]},
        "dlq": {
            "total_messages": snapshot["dlq"]["total_messages"],
            "retained_messages": snapshot["dlq"]["retained_messages"],
            "recent_messages": recent_messages,
        },
    }


@app.post("/demo/event/{user_id}", response_model=None)
def demo_event(
    request: Request,
    user_id: str = UserId,
    event_type: Literal["view", "click", "purchase"] = Query("view"),
) -> dict[str, object] | JSONResponse:
    user_id = _validated_user_id(user_id)
    services = _require_stream_demo(request)
    _reserve_demo_mutation(services, "event")
    payload = {
        "user_id": user_id,
        "event_type": event_type,
        "timestamp": _capture_epoch_second(services.clock),
    }
    try:
        response = services.kinesis.put_record(
            StreamName=services.stream_name,
            Data=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            PartitionKey=user_id,
        )
    except (BotoCoreError, ClientError) as exc:
        return _stream_failure(services, exc)
    return {
        "sent": 1,
        "event": payload,
        "sequence_number": response.get("SequenceNumber"),
    }


@app.post("/demo/burst/{user_id}", response_model=None)
def demo_burst(
    request: Request,
    user_id: str = UserId,
    count: int = Query(50, ge=1, le=DEMO_BURST_LIMIT),
) -> dict[str, int] | JSONResponse:
    user_id = _validated_user_id(user_id)
    services = _require_stream_demo(request)
    # FastAPI validates count before this function runs, so no rejected request
    # can consume a limiter token or alter RNG/state.
    _reserve_demo_mutation(services, "burst")
    timestamp = _capture_epoch_second(services.clock)
    if services.pipeline is not None:
        event_types = services.pipeline.generate_event_types(count)
    else:
        event_types = random.choices(
            ["view", "click", "purchase"],
            weights=[70, 27, 3],
            k=count,
        )
    records = [
        {
            "Data": json.dumps(
                {
                    "user_id": user_id,
                    "event_type": event_type,
                    "timestamp": timestamp,
                },
                separators=(",", ":"),
            ).encode("utf-8"),
            "PartitionKey": user_id,
        }
        for event_type in event_types
    ]
    try:
        response = services.kinesis.put_records(
            StreamName=services.stream_name,
            Records=records,
        )
    except (BotoCoreError, ClientError) as exc:
        return _stream_failure(services, exc)
    return {
        "sent": count,
        "failed": int(response.get("FailedRecordCount", 0)),
    }


@app.post("/demo/poison/{user_id}", response_model=None)
def demo_poison(
    request: Request,
    user_id: str = UserId,
) -> dict[str, int] | JSONResponse:
    user_id = _validated_user_id(user_id)
    services = _require_stream_demo(request)
    _reserve_demo_mutation(services, "poison")
    payload = (
        f'{{"user_id":"{user_id}","event_type":"click",'
        f'"timestamp":BROKEN-{uuid.uuid4().hex[:6]}'
    )
    try:
        services.kinesis.put_record(
            StreamName=services.stream_name,
            Data=payload.encode("utf-8"),
            PartitionKey=user_id,
        )
    except (BotoCoreError, ClientError) as exc:
        return _stream_failure(services, exc)
    return {"sent": 1}


@app.post("/demo/replay-test/{user_id}")
def demo_replay_test(request: Request, user_id: str = UserId) -> dict[str, object]:
    user_id = _validated_user_id(user_id)
    services = _require_local_demo(request)
    _reserve_demo_mutation(services, "replay")
    return services.pipeline.run_replay_demo(user_id)


@app.post("/demo/reset")
def demo_reset(request: Request) -> dict[str, object]:
    services = _require_local_demo(request)
    _reserve_demo_mutation(services, "reset")
    services.pipeline.reset()
    return _public_demo_stats(services)


@app.get("/demo/stats")
def demo_stats(request: Request) -> dict[str, object]:
    services = _require_local_demo(request)
    return _public_demo_stats(services)
