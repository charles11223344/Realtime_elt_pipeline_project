# Realtime_elt_pipeline_project

> **English** | [简体中文](README_CN.md) | [13-Year-Old Friendly Guide (English & 中文)](docs/GUIDE_ELI13_EN_CN.md)

End-to-end real-time clickstream ELT, feature engineering, and online ML inference pipeline on AWS (**Kinesis Data Streams -> Lambda -> DynamoDB -> FastAPI**, with **SQS DLQ**, **S3 Model Registry**, **CloudWatch Alarms**, and **AWS CDK**), plus a **zero-AWS local simulator** so you can run, test, and visualize the exact same pipeline on your laptop in seconds.

```mermaid
sequenceDiagram
    autonumber
    actor User as User / Dashboard / Load Test
    participant Kin as Kinesis Data Streams
    participant Lam as Lambda (Feature Aggregation Worker)
    participant DDB as DynamoDB (1-Min Time Buckets)
    participant SQS as SQS Dead-Letter Queue (DLQ)
    participant API as FastAPI Inference Service

    Note over User, DDB: Phase 1: Real-Time Event Ingestion and Sliding-Window Feature Updates
    User->>Kin: PutRecords (Batch clickstream events, PartitionKey=user_id)
    Kin->>Lam: Trigger batch retrieval (BatchSize=100, MaxWindow=1s)

    alt Valid event format (Normal Path)
        Lam->>Lam: Validate & pre-aggregate in memory by (user_id, window_min)
        Lam->>DDB: UpdateItem (Atomic ADD counters + max_seq guard + 1h TTL)
        DDB-->>Lam: Write successful (or slow-path dedup on replay)
    else Malformed poison-pill data (Poison Pill)
        Lam->>SQS: SendMessage (Quarantine bad payload without blocking the shard)
    else Transient DynamoDB throttling (Throttling)
        Lam-->>Kin: Return batchItemFailures (Retry only failed sequence numbers)
    end

    Note over User, API: Phase 2: Low-Latency Online Inference
    User->>API: GET /predict/{user_id}?lookback_minutes=5
    API->>DDB: Query covering minute buckets (window_min >= floor((now - 5m) / 60))
    DDB-->>API: Return active 1-minute bucket items
    API->>API: Merge sliding-window features + compute freshness + score JSON model
    API-->>User: Return purchase_probability, feature_freshness_ms, inference_latency_ms
```

## Project Layout

| Path | Purpose |
| --- | --- |
| `shared/features.py` | Single source of truth for schema validation, minute bucketing, sliding-window merge, query start-minute calculation, and model vectorization. Shared across Lambda, API, and offline training (zero training-serving skew). |
| `shared/model.py` | Dependency-free JSON logistic regression scorer (safe against pickle code execution; zero numpy/sklearn needed at serving time). |
| `lambda_fn/lambda_function.py` | Kinesis consumer: validates records, pre-aggregates per `(user_id, window_min)`, writes atomic `UpdateItem` with `max_seq` idempotency, quarantines poison pills to SQS DLQ, and reports ordered `batchItemFailures`. |
| `api/app.py` | FastAPI online inference service (`/health`, `/predict/{user_id}`, `/dashboard`, optional demo endpoints, CloudWatch EMF metrics) supporting both AWS and `LOCAL_MODE=true`. |
| `api/local_backend.py` | Zero-AWS in-process emulator of Kinesis, DynamoDB (with conditional `UpdateItem` & TTL), and SQS DLQ wired directly to the **real** `lambda_handler`. |
| `api/dashboard.html` | Interactive bilingual (EN / 中文) live dashboard with pipeline flow visualizer, probability sparkline, DLQ poison-pill inspector, and throttle+replay simulator. |
| `infra/` | AWS CDK (Python) stack: Kinesis Stream, DynamoDB Table, SQS DLQ, S3 Model Bucket, Lambda (ARM64 Python 3.12), least-privilege IAM, and 3 CloudWatch Alarms. |
| `scripts/run_local_demo.py` | One-command local launcher (`LOCAL_MODE=true`) for instant browser demo. |
| `scripts/train_model.py` | Time-split training of a first-purchase conversion model using `shared/features.py` (supports synthetic data or `--events events.jsonl` + optional `--s3-uri` upload). |
| `scripts/load_test.py` | AWS throughput ramp benchmark, API latency/freshness probe, and live DLQ verification. |
| `tests/` | Comprehensive offline test suite covering features, model, Lambda consumer, FastAPI, local E2E pipeline, training, and CDK infrastructure assertions. |
| `docs/GUIDE_ELI13_EN_CN.md` | Bilingual (English + Chinese) guide explaining every architectural concept with 13-year-old-friendly analogies. |
| `Dockerfile` & `docker-compose.yml` | Containerized API deployment and one-command local Docker demo. |

## Data Model

DynamoDB table schema:
- **Partition Key (PK)**: `user_id` (`String`)
- **Sort Key (SK)**: `window_min` (`Number` = `floor(epoch_seconds / 60)`)
- **Billing**: On-demand (`PAY_PER_REQUEST`)
- **TTL**: `expires_at` (`window_min * 60 + 3600`, auto-expires 1 hour after bucket start)
- **Attributes**: `total_events`, `view_count`, `click_count`, `purchase_count`, `last_event_type`, `last_event_ts`, `updated_at_ms`, `max_seq`

Sliding-window features (default 5 minutes, configurable 1–60 via `lookback_minutes`):
- `view_count_5m`, `click_count_5m`, `purchase_count_5m`, `total_events_5m`
- `ctr_5m` (`click_count / max(view_count, 1)`)
- `events_per_min_5m` (`total_events / lookback_minutes`)
- `recency_sec` (`now_ts - last_event_ts`, capped to window length when inactive)
- `feature_freshness_ms` (`updated_at_ms - last_event_ts * 1000` on the newest-event bucket — measures event-to-feature-store ingestion lag in milliseconds)
- **`purchase_count_5m` is intentionally excluded from `MODEL_FEATURES`** to prevent label leakage in a first-purchase conversion model.

## Correctness Guarantees

1. **Atomic Counters**: Uses DynamoDB `ADD` updates instead of read-modify-write, so concurrent updates never lose increments.
2. **Idempotent Replays (`max_seq`)**: Each bucket tracks the highest zero-padded Kinesis sequence number applied (`max_seq`). Fast-path writes require `max_seq < min(batch_seqs)`. On replay after partial failure, the slow path reads `max_seq` with `ConsistentRead=True`, filters out already-applied records, and updates with optimistic concurrency (`max_seq = :expected_seq`). Because records partition on `user_id`, sequence numbers for a user are totally ordered within their shard.
3. **Out-of-Order Events**: Counters always accumulate, while `last_event_ts` / `last_event_type` only advance forward in event time.
4. **Poison-Pill Isolation**: Bad base64, invalid UTF-8, broken JSON, or schema violations are quarantined to SQS DLQ (preserving raw payload or base64 fallback + sequence number + reason) and marked processed so they never block the shard. If SQS send itself fails, that sequence number is returned in `batchItemFailures` for retry.
5. **Partial Batch Failure**: A throttled or failed bucket returns only its own sequence numbers in batch order. The Kinesis Event Source Mapping also enables `BisectBatchOnFunctionError`, 5 retries, 1-hour max record age, and an on-failure SQS DLQ destination.
6. **Zero Training-Serving Skew**: Offline training (`scripts/train_model.py`), Lambda aggregation, and online inference (`api/app.py`) share `shared/features.py` and the exact same bucket query boundary (`get_query_start_minute`).

## Quick Start (Zero AWS Required!)

### 1. Setup & Run Tests

```bash
# Linux / macOS
python -m venv .venv && source .venv/bin/activate

# Windows (PowerShell)
python -m venv .venv
.\.venv\Scripts\Activate.ps1

pip install -r requirements-dev.txt
pytest -v
```

### 2. Launch Instant Local Demo & Live Dashboard

Run the full real-time pipeline (`Kinesis -> real Lambda handler -> DynamoDB -> SQS DLQ -> FastAPI`) completely locally:

```bash
python scripts/run_local_demo.py --seed
```

Open **http://127.0.0.1:8000/dashboard** in your browser! You can:
- Switch UI language between **English** and **中文**
- Click **+1 View / +1 Click / +1 Purchase** or **Send 50-event burst** and watch the purchase probability & sparkline update live
- Click **Inject poison pill** and see it quarantined in the **SQS DLQ Inspector** without slowing down valid events
- Click **Test Throttle + Replay** to see partial-batch throttling and `max_seq` deduplication prove **zero double-counting** in real time

Or run with Docker:

```bash
docker compose up --build
```

### 3. Retrain the ML Model

```bash
python scripts/train_model.py                              # synthetic data -> models/model.json
python scripts/train_model.py --events events.jsonl        # train on real clickstream JSONL
python scripts/train_model.py --s3-uri s3://<ModelBucketName>/models/model.json
```

## Deploy to AWS (CDK)

```bash
npm install -g aws-cdk
cdk bootstrap        # once per AWS account/region
cdk deploy           # outputs StreamName, TableName, DlqUrl, ModelBucketName, ConsumerFunctionName
```

> **Windows tip**: If `python3` is not mapped on Windows, run `cdk synth --app "python infra/app.py"` and `cdk deploy --app "python infra/app.py"`.

### Run the Inference API Against AWS

```bash
export AWS_REGION=us-east-1 TABLE_NAME=<TableName>
# Optional: load model from S3 instead of local models/model.json
# export MODEL_S3_URI=s3://<ModelBucketName>/models/model.json
# Optional: enable interactive demo buttons (keep OFF on public endpoints!)
# export ENABLE_DEMO_ENDPOINTS=true STREAM_NAME=<StreamName>
uvicorn api.app:app --host 0.0.0.0 --port 8000
```

Endpoints:
- `GET /health` — liveness, mode (`aws` or `local`), and loaded model version
- `GET /predict/{user_id}?lookback_minutes=5` — purchase probability, features, `inference_latency_ms`, `feature_freshness_ms` (also emits CloudWatch Embedded Metric Format)
- `GET /dashboard` — live bilingual monitoring & demo UI
- `POST /demo/event/{user_id}`, `POST /demo/burst/{user_id}`, `POST /demo/poison/{user_id}` — disabled (`404`) by default in AWS mode

### Load Test & Live DLQ Verification (AWS)

```bash
python scripts/load_test.py --stream <StreamName> --rates 100,500,1200 --duration 30 --api-url http://localhost:8000
python scripts/load_test.py --stream <StreamName> --verify-dlq --table <TableName> --dlq-url <DlqUrl>
```

A single provisioned Kinesis shard accepts ~1,000 records/s, so the 1,200 eps stage intentionally demonstrates shard throttling. Increase `shard_count` in `RealtimePipelineStack` or switch to On-Demand mode for higher throughput.

## Observability & Security

- **CloudWatch Alarms**: Lambda errors `>= 1` (5m), Kinesis iterator age `>= 60s`, and DLQ visible messages `>= 1` (5m).
- **Least-Privilege IAM**: Lambda is granted only `dynamodb:UpdateItem` + `dynamodb:GetItem` on the feature table ARN, `sqs:SendMessage` on the DLQ ARN, and Kinesis stream read permissions on the single stream ARN. Zero wildcard (`*`) resources.
- **Encryption & Safety**: KMS-managed Kinesis encryption, SQS-managed encryption + enforced SSL, S3 SSE-S3 + versioning + Block Public Access + enforced SSL, and safe pure-JSON model loading (no `pickle`).
