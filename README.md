# Realtime_elt_pipeline_project

Real-time clickstream feature engineering and online ML inference pipeline on AWS (Kinesis Data Streams, Lambda, DynamoDB, SQS, S3, FastAPI, CDK). Uses 1-minute time-bucketed sliding windows with atomic counters, sequence-watermarked idempotent replays, SQS DLQ poison-pill isolation, and sub-50ms inference, plus an in-process local runner for offline testing.

```mermaid
sequenceDiagram
    autonumber
    actor User as Client / Load Test
    participant Kin as Kinesis Data Streams
    participant Lam as Lambda (Stream Consumer)
    participant DDB as DynamoDB (1-Min Time Buckets)
    participant SQS as SQS Dead-Letter Queue (DLQ)
    participant API as FastAPI Inference Service

    Note over User, DDB: Phase 1: Real-Time Event Ingestion and Sliding-Window Updates
    User->>Kin: PutRecords (Batch clickstream events, PartitionKey=user_id)
    Kin->>Lam: Trigger batch (BatchSize=100, MaxWindow=1s)

    alt Valid event format (Normal Path)
        Lam->>Lam: Validate and pre-aggregate in memory by (user_id, window_min)
        Lam->>DDB: UpdateItem (Atomic ADD counters + max_seq guard + 1h TTL)
        DDB-->>Lam: Write successful (or conditional dedup on replay)
    else Malformed payload (Poison Pill)
        Lam->>SQS: SendMessage (Isolate bad record without blocking the shard)
    else Transient DynamoDB throttling
        Lam-->>Kin: Return batchItemFailures (Retry only failed sequence numbers)
    end

    Note over User, API: Phase 2: Low-Latency Online Inference
    User->>API: GET /predict/{user_id}?lookback_minutes=5
    API->>DDB: Query covering minute buckets (window_min >= floor((now - 5m) / 60))
    DDB-->>API: Return active 1-minute buckets
    API->>API: Merge sliding-window features, compute freshness, score JSON model
    API-->>User: Return purchase_probability, feature_freshness_ms, inference_latency_ms
```

## Layout

| Path | Purpose |
| --- | --- |
| `shared/features.py` | Single source of truth for validation, minute bucketing, query boundaries, sliding-window merge, and model vectorization. Used by Lambda, API, and training. |
| `shared/model.py` | Dependency-free logistic regression scorer backed by a JSON artifact so serving needs no numpy/sklearn or pickle. |
| `lambda_fn/lambda_function.py` | Kinesis consumer: validates records, aggregates per `(user_id, window_min)`, writes atomic `UpdateItem` updates with `max_seq` guards, routes poison pills to SQS DLQ, returns ordered `batchItemFailures`. |
| `api/app.py` | FastAPI inference service (`/health`, `/predict/{user_id}`, `/dashboard`, CloudWatch EMF logging) supporting AWS and `LOCAL_MODE=true`. |
| `api/local_backend.py` | In-process Kinesis, DynamoDB (conditional updates + TTL), and SQS fakes wired directly to `lambda_handler`. |
| `api/dashboard.html` | Live dashboard polling `/predict/{user_id}` with pipeline stats and DLQ inspection in local mode. |
| `infra/` | AWS CDK (Python) stack: Kinesis, DynamoDB, SQS DLQ, S3 model bucket, ARM64 Python 3.12 Lambda, least-privilege IAM, and CloudWatch alarms. |
| `scripts/run_local_demo.py` | Local server launcher using `LOCAL_MODE=true`. |
| `scripts/train_model.py` | Time-split training of a first-purchase conversion model using `shared/features.py`. |
| `scripts/load_test.py` | Throughput ramp, API latency/freshness probe, and live DLQ verification. |
| `tests/` | Offline unit, local end-to-end, training, and CDK template tests (no AWS account required). |
| `Dockerfile`, `docker-compose.yml` | Container image for the API and local Docker setup. |

## Data model

DynamoDB table: PK `user_id` (S), SK `window_min` (N = `floor(epoch_seconds / 60)`), on-demand billing (`PAY_PER_REQUEST`), TTL on `expires_at` (`window_min * 60 + 3600`, 1 hour after bucket start). Each item holds `total_events`, `view_count`, `click_count`, `purchase_count`, `last_event_type`, `last_event_ts`, `updated_at_ms`, and `max_seq`.

Sliding-window features (default 5 minutes, configurable 1-60 via `lookback_minutes`): `view_count_5m`, `click_count_5m`, `purchase_count_5m`, `total_events_5m`, `ctr_5m`, `events_per_min_5m`, `recency_sec`, plus `feature_freshness_ms` (`updated_at_ms - last_event_ts * 1000` on the latest-event bucket, measuring event-to-store ingestion lag). `purchase_count_5m` is returned in the response but **excluded from `MODEL_FEATURES`** to avoid label leakage in a first-purchase model.

## Correctness guarantees

- **Atomic counters**: `ADD` updates rather than read-modify-write, so concurrent updates cannot lose increments.
- **Idempotent replays**: each bucket stores the highest zero-padded Kinesis sequence number applied (`max_seq`). Fast-path writes require `max_seq < min(batch seqs)`. On conflict (a replay after partial failure), the handler reads the item with `ConsistentRead=True`, keeps only records with sequence numbers greater than `max_seq`, and retries with an optimistic `max_seq = :expected_seq` condition. Duplicates are never double-counted. This relies on Kinesis ordering within a shard, enforced by partitioning on `user_id`.
- **Out-of-order events**: counters always accumulate, while `last_event_*` only moves forward in event time.
- **Poison pills**: bad base64, invalid UTF-8, invalid JSON, and schema violations are sent to SQS with the raw payload (or base64 fallback), sequence number, and error reason, then treated as processed so they never block the shard. If the DLQ send fails, that record is returned in `batchItemFailures` for retry.
- **Partial batch failure**: a throttled or failed bucket reports only its own sequence numbers in batch order. The event source mapping also configures bisect-on-error, 5 retries, a 1 hour max record age, and an on-failure destination to the same DLQ.
- **Training-serving parity**: `scripts/train_model.py`, `lambda_fn/lambda_function.py`, and `api/app.py` share `shared/features.py` and the same query start-minute boundary (`get_query_start_minute`).

## Quick start

```bash
python -m venv .venv
source .venv/bin/activate          # Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
pytest -q                          # 65 offline tests (unit, local E2E, training, CDK)
```

### Run locally (in-memory backend)

Run the full `Kinesis -> Lambda -> DynamoDB / SQS DLQ -> FastAPI` flow locally without AWS credentials:

```bash
python scripts/run_local_demo.py --seed
```

Open `http://127.0.0.1:8000/dashboard` (or run via Docker with `docker compose up --build`).

### Train the model

```bash
python scripts/train_model.py                              # synthetic data -> models/model.json
python scripts/train_model.py --events events.jsonl        # real JSONL clickstream
python scripts/train_model.py --s3-uri s3://<ModelBucketName>/models/model.json
```

The bundled `models/model.json` is a baseline trained on synthetic data with a time-based split (test AUC ~0.78-0.83).

### Deploy to AWS

```bash
npm install -g aws-cdk
cdk bootstrap        # once per account/region
cdk deploy           # outputs StreamName, TableName, DlqUrl, ModelBucketName, ConsumerFunctionName
```

On Windows, if `python3` is not mapped, pass `--app "python infra/app.py"` to `cdk synth` / `cdk deploy`.

The Lambda asset packages only `lambda_fn/` and `shared/` (dotfiles, tests, and caches excluded) and runs Python 3.12 on `arm64`.

### Run the API against AWS

```bash
export AWS_REGION=us-east-1 TABLE_NAME=<TableName>
# optional: MODEL_S3_URI=s3://<ModelBucketName>/models/model.json (defaults to models/model.json)
# optional demo buttons: ENABLE_DEMO_ENDPOINTS=true STREAM_NAME=<StreamName>
uvicorn api.app:app --host 0.0.0.0 --port 8000
```

Endpoints:
- `GET /health`: status, runtime mode (`aws` or `local`), and loaded model version.
- `GET /predict/{user_id}?lookback_minutes=5`: returns probability, features, `inference_latency_ms`, and `feature_freshness_ms`. Logs a CloudWatch Embedded Metric Format line (`RealtimeFeaturePipeline` namespace) per call.
- `GET /dashboard`: polls predictions every second.
- `POST /demo/event/{user_id}`, `POST /demo/burst/{user_id}`, and `POST /demo/poison/{user_id}` are **off by default** (`404`) in AWS mode and should never be enabled on a public endpoint.

The API requires `dynamodb:Query` on the table (plus `s3:GetObject` for `MODEL_S3_URI` and `kinesis:PutRecord(s)` if demo endpoints are enabled).

### Load test and DLQ check

```bash
python scripts/load_test.py --stream <StreamName> --rates 100,500,1200 --duration 30 --api-url http://localhost:8000
python scripts/load_test.py --stream <StreamName> --verify-dlq --table <TableName> --dlq-url <DlqUrl>
```

The DLQ check sends 99 valid events and 1 malformed record for a fresh user, then verifies DynamoDB counts exactly 99 and the poison pill landed in SQS.

A single provisioned shard accepts about 1,000 records/s, so the 1,200 eps stage intentionally demonstrates shard throttling. Increase `shard_count` in `RealtimePipelineStack` or switch to on-demand mode for higher throughput. Sub-50ms server-side inference depends on running the API in the same region as DynamoDB.

## Alarms

Three CloudWatch alarms: Lambda errors >= 1 in 5 minutes, Kinesis iterator age >= 60 s, and DLQ visible messages >= 1 in 5 minutes. Attach an SNS action to receive notifications.

## IAM (least privilege)

- Lambda: `dynamodb:UpdateItem` and `dynamodb:GetItem` (conflict path only) on the feature table ARN, `sqs:SendMessage` on the DLQ ARN, and Kinesis read actions on this stream (granted by the event source mapping).
- S3 model bucket: SSE-S3 encryption, versioning enabled, SSL enforced, all public access blocked.
- No wildcard (`*`) IAM resources (verified in `tests/test_infra.py`).
