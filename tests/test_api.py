"""Focused offline tests for API routing, readiness, scoring, and demo bounds."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import replace
from decimal import Decimal
import json

import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient

from api import app as api_module
from api.local_backend import LocalKinesisPipeline, SEED_USER_ID
from shared.features import get_query_boundary

BASE_TIME = 1_700_000_040


class CountingClock:
    def __init__(self, current: float = BASE_TIME) -> None:
        self.current = current
        self.calls = 0

    def time(self) -> float:
        self.calls += 1
        return self.current

    def advance(self, seconds: float) -> None:
        self.current += seconds


class QuerySpy:
    def __init__(
        self,
        items: list[dict] | None = None,
        *,
        extra: dict | None = None,
        error: Exception | None = None,
    ) -> None:
        self.items = [] if items is None else items
        self.extra = {} if extra is None else extra
        self.error = error
        self.calls: list[dict] = []

    def query(self, **kwargs):
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        return {"Items": list(self.items), **self.extra}


class StaticLimiter:
    def __init__(self, *results: int | None) -> None:
        self.results = list(results)
        self.calls = 0

    def reserve(self) -> int | None:
        self.calls += 1
        return self.results.pop(0) if self.results else None


class RecordingKinesis:
    def __init__(self) -> None:
        self.single_records: list[dict] = []
        self.batches: list[list[dict]] = []

    def put_record(self, **kwargs):
        self.single_records.append(kwargs)
        return {"SequenceNumber": str(len(self.single_records))}

    def put_records(self, **kwargs):
        records = list(kwargs["Records"])
        self.batches.append(records)
        return {"FailedRecordCount": 0, "Records": [{} for _ in records]}


class ExplodingServices:
    def __getattribute__(self, name: str):
        raise AssertionError(f"liveness accessed dependency {name}")


def _bucket(
    query_time: int,
    *,
    user_id: str = "u1",
    minute_offset: int = 0,
    views: int = 4,
    clicks: int = 2,
    purchases: int = 0,
) -> dict:
    minute = query_time // 60 + minute_offset
    total = views + clicks + purchases
    return {
        "user_id": user_id,
        "window_min": Decimal(minute),
        "total_events": Decimal(total),
        "view_count": Decimal(views),
        "click_count": Decimal(clicks),
        "purchase_count": Decimal(purchases),
        "last_event_type": "click" if clicks else "view",
        "last_event_ts": Decimal(minute * 60),
        "updated_at_ms": Decimal(minute * 60 * 1_000 + 250),
    }


def _aws_services(
    valid_model,
    table: object,
    *,
    clock: CountingClock | None = None,
    kinesis: object | None = None,
    stream_name: str | None = None,
    limiter: object | None = None,
) -> api_module.AppServices:
    return api_module.AppServices(
        mode="aws",
        model=valid_model,
        table=table,
        pipeline=None,
        kinesis=kinesis,
        stream_name=stream_name,
        clock=clock or CountingClock(),
        public_demo=False,
        mutation_limiter=limiter,
    )


def _local_services(
    valid_model,
    pipeline: LocalKinesisPipeline,
    *,
    public_demo: bool = True,
) -> api_module.AppServices:
    return api_module.AppServices(
        mode="local",
        model=valid_model,
        table=pipeline.table,
        pipeline=pipeline,
        kinesis=pipeline,
        stream_name=pipeline.stream_name,
        clock=pipeline.clock,
        public_demo=public_demo,
    )


def _condition_bounds(expression) -> tuple[str | None, int | None, int | None]:
    user_id = None
    lower = None
    upper = None

    def walk(node) -> None:
        nonlocal user_id, lower, upper
        operator = getattr(node, "expression_operator", None)
        values = getattr(node, "_values", ())
        if operator == "AND":
            for child in values:
                walk(child)
        elif operator == "=" and getattr(values[0], "name", None) == "user_id":
            user_id = values[1]
        elif (
            operator == "BETWEEN"
            and getattr(values[0], "name", None) == "window_min"
        ):
            lower = values[1]
            upper = values[2]

    walk(expression)
    return user_id, lower, upper


@pytest.fixture
def client_for(monkeypatch: pytest.MonkeyPatch):
    @contextmanager
    def start(services: api_module.AppServices):
        monkeypatch.setattr(api_module, "build_services", lambda: services)
        with TestClient(api_module.app) as client:
            yield client

    return start


@pytest.mark.parametrize("suffix", ["", "?lookback_minutes=5"])
def test_prediction_uses_one_bounded_query_and_fixed_response_schema(
    client_for,
    valid_model,
    suffix: str,
) -> None:
    clock = CountingClock()
    table = QuerySpy([_bucket(BASE_TIME)])
    services = _aws_services(valid_model, table, clock=clock)

    with client_for(services) as client:
        response = client.get(f"/predict/u1{suffix}")

    assert response.status_code == 200
    assert clock.calls == 1
    assert len(table.calls) == 1
    query = table.calls[0]
    assert set(query) == {"KeyConditionExpression", "Limit"}
    assert query["Limit"] == 6
    assert _condition_bounds(query["KeyConditionExpression"]) == (
        "u1",
        *get_query_boundary(BASE_TIME),
    )

    body = response.json()
    assert set(body) == {
        "user_id",
        "conversion_score",
        "model_version",
        "features",
        "window",
        "inference_latency_ms",
        "feature_freshness_ms",
    }
    assert "purchase_probability" not in body
    assert 0.0 <= body["conversion_score"] <= 1.0
    assert body["features"]["total_events_5m"] == 6
    assert body["features"]["ctr_5m"] == pytest.approx(0.5)
    assert body["window"] == api_module.WINDOW_METADATA


def test_prediction_filters_future_buckets_defensively(client_for, valid_model) -> None:
    table = QuerySpy(
        [
            _bucket(BASE_TIME, views=2, clicks=1),
            _bucket(BASE_TIME, minute_offset=1, views=100, clicks=100),
        ]
    )
    services = _aws_services(valid_model, table)

    with client_for(services) as client:
        response = client.get("/predict/u1")

    assert response.status_code == 200
    features = response.json()["features"]
    assert features["total_events_5m"] == 3
    assert features["active_buckets"] == 1


@pytest.mark.parametrize(
    "path",
    [
        "/predict/has%20space",
        "/predict/semi;colon",
        f"/predict/{'x' * 129}",
        "/predict/%E9%9B%AA",
        "/predict/u1?lookback_minutes=4",
        "/predict/u1?lookback_minutes=0",
        "/predict/u1?lookback_minutes=60",
        "/predict/u1?lookback_minutes=five",
        "/predict/u1?lookback_minutes=5.5",
    ],
)
def test_invalid_user_ids_and_lookbacks_never_query(
    client_for,
    valid_model,
    path: str,
) -> None:
    clock = CountingClock()
    table = QuerySpy()
    services = _aws_services(valid_model, table, clock=clock)

    with client_for(services) as client:
        response = client.get(path)

    assert response.status_code == 422
    assert table.calls == []
    assert clock.calls == 0


@pytest.mark.parametrize(
    "failure",
    [
        ClientError(
            {
                "Error": {
                    "Code": "InternalServerError",
                    "Message": (
                        "secret=do-not-return arn:aws:dynamodb:us-east-1:123:table/private "
                        "https://private.example Traceback hidden"
                    ),
                }
            },
            "Query",
        ),
        RuntimeError("SDK endpoint https://private.example includes secret-token"),
    ],
)
def test_aws_prediction_failures_are_generic_and_structurally_logged(
    client_for,
    valid_model,
    caplog: pytest.LogCaptureFixture,
    failure: Exception,
) -> None:
    caplog.set_level("ERROR", logger="inference")
    services = _aws_services(valid_model, QuerySpy(error=failure))

    with client_for(services) as client:
        response = client.get("/predict/u1")

    assert response.status_code == 503
    assert response.json() == {"error": api_module.FEATURE_STORE_UNAVAILABLE}
    public_text = response.text.casefold()
    for forbidden in ("secret", "arn:", "https://", "traceback", "private"):
        assert forbidden not in public_text
    record = next(
        item for item in caplog.records if item.getMessage() == "feature_store_query_failed"
    )
    assert record.operation == "prediction_query"
    assert record.mode == "aws"
    assert record.exception_type == type(failure).__name__
    assert record.request_id


def test_unexpected_prediction_pagination_is_a_safe_503(
    client_for,
    valid_model,
) -> None:
    table = QuerySpy(extra={"LastEvaluatedKey": {"user_id": "u1"}})
    services = _aws_services(valid_model, table)

    with client_for(services) as client:
        response = client.get("/predict/u1")

    assert response.status_code == 503
    assert response.json() == {"error": api_module.FEATURE_STORE_UNAVAILABLE}
    assert len(table.calls) == 1
    assert "ExclusiveStartKey" not in table.calls[0]


def test_incompatible_model_fails_startup_with_sanitized_log(
    monkeypatch: pytest.MonkeyPatch,
    valid_model,
    caplog: pytest.LogCaptureFixture,
) -> None:
    bad_metadata = replace(valid_model.metadata, feature_lookback_minutes=4)
    bad_model = replace(valid_model, metadata=bad_metadata)
    services = _aws_services(bad_model, QuerySpy())
    monkeypatch.setattr(api_module, "build_services", lambda: services)
    caplog.set_level("ERROR", logger="inference")

    with pytest.raises(RuntimeError, match="^Application configuration is invalid$"):
        with TestClient(api_module.app):
            pass

    record = next(
        item
        for item in caplog.records
        if item.getMessage() == "application_configuration_invalid"
    )
    assert record.operation == "startup"
    assert record.exception_type == "ValueError"
    assert "feature_lookback_minutes" not in record.getMessage()


def test_root_redirect_liveness_and_local_readiness_are_exact_and_non_mutating(
    client_for,
    valid_model,
) -> None:
    clock = CountingClock()
    pipeline = LocalKinesisPipeline(clock=clock)
    pipeline.seed_once()
    services = _local_services(valid_model, pipeline)
    before = pipeline.state_snapshot()

    with client_for(services) as client:
        redirect = client.get("/", follow_redirects=False)
        assert redirect.status_code == 307
        assert redirect.headers["location"] == "/dashboard"
        assert client.get("/dashboard").status_code == 200
        assert client.get("/health/live").json() == {"status": "live"}
        ready = client.get("/health/ready")
        compatibility = client.get("/health")

        original = client.app.state.services
        client.app.state.services = ExplodingServices()
        try:
            assert client.get("/health/live").json() == {"status": "live"}
        finally:
            client.app.state.services = original

    expected = {
        "status": "ready",
        "mode": "local",
        "model_version": valid_model.version,
        "public_demo": True,
    }
    assert ready.status_code == 200
    assert ready.json() == expected
    assert compatibility.status_code == ready.status_code
    assert compatibility.json() == ready.json()
    assert pipeline.state_snapshot() == before


def test_local_readiness_failure_is_generic_and_logged(
    client_for,
    valid_model,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    pipeline = LocalKinesisPipeline(clock=CountingClock())

    def fail_readiness() -> bool:
        raise RuntimeError("secret https://private.example Traceback")

    monkeypatch.setattr(pipeline, "check_ready", fail_readiness)
    services = _local_services(valid_model, pipeline)
    caplog.set_level("ERROR", logger="inference")

    with client_for(services) as client:
        response = client.get("/health/ready")

    assert response.status_code == 503
    assert response.json() == {"error": api_module.SERVICE_NOT_READY}
    assert "secret" not in response.text.casefold()
    record = next(
        item for item in caplog.records if item.getMessage() == "service_readiness_failed"
    )
    assert record.operation == "readiness"
    assert record.mode == "local"
    assert record.exception_type == "RuntimeError"


def test_aws_readiness_uses_one_fixed_bounded_query_and_health_is_exact_alias(
    client_for,
    valid_model,
) -> None:
    table = QuerySpy()
    services = _aws_services(valid_model, table)

    with client_for(services) as client:
        ready = client.get("/health/ready")
        compatibility = client.get("/health")

    assert ready.status_code == 200
    assert compatibility.status_code == ready.status_code
    assert compatibility.json() == ready.json()
    assert ready.json() == {
        "status": "ready",
        "mode": "aws",
        "model_version": valid_model.version,
        "public_demo": False,
    }
    assert len(table.calls) == 2
    for call in table.calls:
        assert set(call) == {
            "KeyConditionExpression",
            "Limit",
            "ConsistentRead",
            "ProjectionExpression",
            "ExpressionAttributeNames",
        }
        assert call["Limit"] == 1
        assert call["ConsistentRead"] is False
        assert _condition_bounds(call["KeyConditionExpression"]) == (
            api_module.AWS_HEALTHCHECK_USER_ID,
            None,
            None,
        )
        assert "ExclusiveStartKey" not in call


def test_aws_readiness_failure_rejects_sensitive_details(
    client_for,
    valid_model,
    caplog: pytest.LogCaptureFixture,
) -> None:
    hostile = ClientError(
        {
            "Error": {
                "Code": "AccessDeniedException",
                "Message": (
                    "AKIAEXAMPLE arn:aws:dynamodb:us-east-1:123:table/secret "
                    "https://private.example Traceback"
                ),
            }
        },
        "Query",
    )
    services = _aws_services(valid_model, QuerySpy(error=hostile))
    caplog.set_level("ERROR", logger="inference")

    with client_for(services) as client:
        ready = client.get("/health/ready")
        compatibility = client.get("/health")

    for response in (ready, compatibility):
        assert response.status_code == 503
        assert response.json() == {"error": api_module.SERVICE_NOT_READY}
        public_text = response.text.casefold()
        for forbidden in ("akia", "arn:", "https://", "traceback", "secret"):
            assert forbidden not in public_text
    records = [
        item for item in caplog.records if item.getMessage() == "service_readiness_failed"
    ]
    assert len(records) == 2
    assert all(item.mode == "aws" for item in records)


def test_aws_services_apply_short_single_attempt_timeouts(
    monkeypatch: pytest.MonkeyPatch,
    valid_model,
) -> None:
    captured: dict[str, object] = {}
    table = QuerySpy()

    class DynamoResource:
        def Table(self, name: str):
            captured["table_name"] = name
            return table

    def resource(service_name: str, **kwargs):
        captured["service_name"] = service_name
        captured["config"] = kwargs["config"]
        return DynamoResource()

    monkeypatch.setenv("LOCAL_MODE", "false")
    monkeypatch.setenv("TABLE_NAME", "private-table-name")
    monkeypatch.delenv("ENABLE_DEMO_ENDPOINTS", raising=False)
    monkeypatch.delenv("STREAM_NAME", raising=False)
    monkeypatch.setattr(api_module, "load_model", lambda: valid_model)
    monkeypatch.setattr(api_module.boto3, "resource", resource)

    services = api_module.build_services()

    config = captured["config"]
    assert captured["service_name"] == "dynamodb"
    assert captured["table_name"] == "private-table-name"
    assert config.connect_timeout == api_module.AWS_TIMEOUT_SECONDS
    assert config.read_timeout == api_module.AWS_TIMEOUT_SECONDS
    assert config.retries["total_max_attempts"] == 1
    assert services.table is table


def test_local_startup_seeding_uses_owned_clock_and_is_idempotent(
    monkeypatch: pytest.MonkeyPatch,
    valid_model,
) -> None:
    clock = CountingClock(BASE_TIME + 0.75)
    monkeypatch.setenv("LOCAL_MODE", "true")
    monkeypatch.setenv("LOCAL_SEED_DEMO", "true")
    monkeypatch.setenv("PUBLIC_DEMO", "true")
    monkeypatch.delenv("TABLE_NAME", raising=False)
    monkeypatch.setattr(api_module, "load_model", lambda: valid_model)
    monkeypatch.setattr(api_module, "SystemClock", lambda: clock)

    services = api_module.build_services()

    assert services.pipeline.seed_once() is False
    items = services.pipeline.table.snapshot()
    assert set(items) == {(SEED_USER_ID, BASE_TIME // 60)}
    item = next(iter(items.values()))
    assert (
        int(item["total_events"]),
        int(item["view_count"]),
        int(item["click_count"]),
        int(item["purchase_count"]),
        int(item["last_event_ts"]),
    ) == (8, 6, 2, 0, BASE_TIME)


def test_demo_routes_are_hidden_in_aws_mode_without_stream_configuration(
    client_for,
    valid_model,
) -> None:
    services = _aws_services(valid_model, QuerySpy())

    with client_for(services) as client:
        responses = [
            client.post("/demo/event/u1"),
            client.post("/demo/burst/u1?count=1"),
            client.post("/demo/poison/u1"),
            client.post("/demo/replay-test/u1"),
            client.post("/demo/reset"),
            client.get("/demo/stats"),
        ]

    assert all(response.status_code == 404 for response in responses)


def test_aws_stream_configuration_enables_only_supported_mutations(
    client_for,
    valid_model,
) -> None:
    kinesis = RecordingKinesis()
    limiter = StaticLimiter()
    services = _aws_services(
        valid_model,
        QuerySpy(),
        kinesis=kinesis,
        stream_name="configured-stream",
        limiter=limiter,
    )

    with client_for(services) as client:
        assert client.post("/demo/event/u1").status_code == 200
        assert client.post("/demo/burst/u1?count=2").status_code == 200
        assert client.post("/demo/poison/u1").status_code == 200
        assert client.post("/demo/replay-test/u1").status_code == 404
        assert client.post("/demo/reset").status_code == 404

    assert limiter.calls == 3
    assert len(kinesis.single_records) == 2
    assert len(kinesis.batches) == 1


def test_local_routes_reset_to_one_deterministic_seed_state(
    client_for,
    valid_model,
) -> None:
    clock = CountingClock()
    pipeline = LocalKinesisPipeline(
        clock=clock,
        archive_limit=30,
        rate_limit_requests=10,
        rate_limit_window_seconds=60,
    )
    pipeline.seed_once()
    pipeline.put_record(
        StreamName=pipeline.stream_name,
        Data=json.dumps(
            {"user_id": "other-user", "event_type": "purchase", "timestamp": BASE_TIME}
        ).encode("utf-8"),
        PartitionKey="other-user",
    )
    clock.advance(60)
    services = _local_services(valid_model, pipeline)

    with client_for(services) as client:
        response = client.post("/demo/reset")

    assert response.status_code == 200
    assert response.json()["state_generation"] == 1
    assert response.json()["state_seeded_at_epoch"] == BASE_TIME + 60
    items = pipeline.table.snapshot()
    assert set(items) == {(SEED_USER_ID, (BASE_TIME + 60) // 60)}
    item = next(iter(items.values()))
    assert (
        int(item["total_events"]),
        int(item["view_count"]),
        int(item["click_count"]),
        int(item["purchase_count"]),
        int(item["last_event_ts"]),
    ) == (8, 6, 2, 0, BASE_TIME + 60)


@pytest.mark.parametrize("count", ["0", "501", "not-an-integer"])
def test_invalid_burst_is_rejected_before_limiter_or_state_mutation(
    client_for,
    valid_model,
    count: str,
) -> None:
    pipeline = LocalKinesisPipeline(
        clock=CountingClock(),
        rate_limit_requests=2,
        rate_limit_window_seconds=60,
    )
    services = _local_services(valid_model, pipeline)
    before = pipeline.state_snapshot()

    with client_for(services) as client:
        response = client.post(f"/demo/burst/u1?count={count}")

    assert response.status_code == 422
    assert pipeline.state_snapshot() == before


def test_all_local_mutations_share_one_budget_and_denial_precedes_reset(
    client_for,
    valid_model,
) -> None:
    pipeline = LocalKinesisPipeline(
        clock=CountingClock(),
        archive_limit=30,
        rate_limit_requests=4,
        rate_limit_window_seconds=60,
    )
    services = _local_services(valid_model, pipeline)

    with client_for(services) as client:
        assert client.post("/demo/event/shared").status_code == 200
        assert client.post("/demo/burst/shared?count=1").status_code == 200
        assert client.post("/demo/poison/shared").status_code == 200
        assert client.post("/demo/replay-test/shared").status_code == 200
        before_reset = pipeline.state_snapshot()
        denied = client.post("/demo/reset")

    assert denied.status_code == 429
    assert denied.headers["retry-after"].isdigit()
    assert int(denied.headers["retry-after"]) == 15
    assert pipeline.state_snapshot() == before_reset


def test_read_routes_remain_available_while_mutations_are_throttled(
    client_for,
    valid_model,
) -> None:
    pipeline = LocalKinesisPipeline(
        clock=CountingClock(),
        rate_limit_requests=1,
        rate_limit_window_seconds=60,
    )
    services = _local_services(valid_model, pipeline)

    with client_for(services) as client:
        assert client.post("/demo/event/readable").status_code == 200
        before_denial = pipeline.state_snapshot()
        denied = client.post("/demo/poison/readable")
        assert denied.status_code == 429
        assert pipeline.state_snapshot() == before_denial

        assert client.get("/", follow_redirects=False).status_code == 307
        assert client.get("/dashboard").status_code == 200
        assert client.get("/health/live").status_code == 200
        assert client.get("/health/ready").status_code == 200
        assert client.get("/health").status_code == 200
        assert client.get("/predict/readable").status_code == 200
        assert client.get("/demo/stats").status_code == 200


def test_demo_producers_use_positive_injected_epoch_seconds(
    client_for,
    valid_model,
) -> None:
    clock = CountingClock(BASE_TIME + 0.875)
    kinesis = RecordingKinesis()
    services = _aws_services(
        valid_model,
        QuerySpy(),
        clock=clock,
        kinesis=kinesis,
        stream_name="configured-stream",
        limiter=StaticLimiter(),
    )

    with client_for(services) as client:
        event_response = client.post("/demo/event/clock-user?event_type=click")
        burst_response = client.post("/demo/burst/clock-user?count=3")

    assert event_response.status_code == 200
    assert burst_response.status_code == 200
    single_payload = json.loads(kinesis.single_records[0]["Data"])
    batch_payloads = [json.loads(record["Data"]) for record in kinesis.batches[0]]
    assert single_payload["timestamp"] == BASE_TIME
    assert all(payload["timestamp"] == BASE_TIME for payload in batch_payloads)
    assert all(
        isinstance(payload["timestamp"], int) and payload["timestamp"] > 0
        for payload in [single_payload, *batch_payloads]
    )
    assert clock.calls == 2


def test_demo_stats_expose_only_safe_metadata_aggregates_and_dlq_diagnostics(
    client_for,
    valid_model,
) -> None:
    pipeline = LocalKinesisPipeline(clock=CountingClock())
    services = _local_services(valid_model, pipeline)

    with client_for(services) as client:
        assert client.post("/demo/poison/stats-user").status_code == 200
        response = client.get("/demo/stats")

    assert response.status_code == 200
    body = response.json()
    assert set(body) == {
        "mode",
        "ephemeral",
        "public_demo",
        "process_started_at_epoch",
        "state_generation",
        "state_seeded_at_epoch",
        "seed_applied",
        "limits",
        "pipeline",
        "dynamodb",
        "archive",
        "dlq",
    }
    assert body["ephemeral"] is True
    assert body["public_demo"] is True
    assert set(body["archive"]) == {"retained_records"}
    message = body["dlq"]["recent_messages"][0]
    assert set(message) <= {
        "reason",
        "payload_preview",
        "payload_digest",
        "payload_truncated",
        "sequence_number",
        "received_at_epoch_ms",
    }
    serialized = json.dumps(body).casefold()
    for forbidden in ("raw_payload", "source_arn", "partition_key", "stream_name"):
        assert forbidden not in serialized


def test_emf_omits_freshness_for_idle_user(
    client_for,
    valid_model,
    capsys: pytest.CaptureFixture[str],
) -> None:
    services = _aws_services(valid_model, QuerySpy())

    with client_for(services) as client:
        capsys.readouterr()
        response = client.get("/predict/idle-user")

    assert response.status_code == 200
    assert response.json()["feature_freshness_ms"] is None
    lines = [line for line in capsys.readouterr().out.splitlines() if '"_aws"' in line]
    assert len(lines) == 1
    assert "feature_freshness_ms" not in json.loads(lines[0])


def test_load_model_rejects_invalid_s3_uri(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MODEL_S3_URI", "http://not-s3/model.json")
    with pytest.raises(ValueError, match="Invalid MODEL_S3_URI"):
        api_module.load_model()
